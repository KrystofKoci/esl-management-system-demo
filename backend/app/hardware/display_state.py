"""
8A-2B-5: PRAVDA O DISPLEJI — jediné místo, které mění desired/confirmed stav zařízení a odvozuje
`display_sync_state`. Worker, poll, API ani simulátor stavové řetězce samy nezapisují.

    desired_fingerprint   co má displej zobrazovat (otisk kanonického renderu, viz content_fingerprint.py)
    desired_version       monotónní čítač ZMĚN desired obsahu na zařízení (0 = nikdy nenastaveno)
    confirmed_fingerprint poslední obsah, pro který máme KLADNÝ důkaz od hardware/providera
    confirmation_level    síla důkazu u confirmed_fingerprint (ConfirmationLevel)
    confirmed_at          kdy jsme ten důkaz získali (čas našeho pozorování)

Stavy:
    UNKNOWN      nevíme dost (žádný desired obsah / nic k porovnání)
    PENDING      desired obsah existuje, doručení/potvrzení teprve proběhne
    UNCONFIRMED  obsah mohl být přijat/aplikován, ale důkaz nestačí nebo je výsledek nejistý
    DRIFT        čerstvý srovnatelný důkaz říká, že displej zobrazuje JINÝ obsah
    FAILED       definitivní selhání pro aktuální desired (odmítnutí, nedosažitelnost, nevyřešitelný obsah)
    IN_SYNC      desired == confirmed A ZÁROVEŇ confirmation_level >= požadovaná úroveň. Nic slabšího.

Cena tu nevystupuje vůbec: je jen jedním ze vstupů renderu. Stejná cena s jinou šablonou/názvem je
jiný otisk; shodná cena nikdy nic nepotvrdí.

POŽADOVANÁ ÚROVEŇ (`ESLProviderConnection.required_confirmation_level`): NULL = DISPLAY_CONFIRMED
(fail-safe). Nižší úroveň je vědomé rozhodnutí provozovatele pro výrobce bez readbacku — systém pak
hlásí IN_SYNC na základě přijetí příkazu, tedy BEZ důkazu, že displej obsah opravdu zobrazuje.
`confirmation_level` u zařízení vždy říká, na čem IN_SYNC stojí.

Hranice s 2B-6: tady je jen pravda o OBSAHU. Stav provedení (fronty, pokusy, leases, retry) sem
nepatří — ESLUpdateJobItem SUCCESS dál znamená "tok příkazu doběhl" a je platný i při UNCONFIRMED.
Dosažitelnost je taky jiná věc: nedosažitelné zařízení při pasivním dotazu o obsahu nic neříká,
takže se tu nevolá nic a stav zůstává.

Všechny funkce mění jen předaný objekt (ESLDevice pod řádkovým zámkem volajícího); nic nečtou z DB,
necommitují a nevolají hardware.
"""
import enum
from datetime import datetime

from app.hardware.contracts import ConfirmationLevel, OutcomeClass, SubmitOutcome


class DisplaySyncState(str, enum.Enum):
    IN_SYNC = "IN_SYNC"
    PENDING = "PENDING"
    UNCONFIRMED = "UNCONFIRMED"
    DRIFT = "DRIFT"
    FAILED = "FAILED"
    UNKNOWN = "UNKNOWN"


DISPLAY_SYNC_STATES = tuple(state.value for state in DisplaySyncState)
CONFIRMATION_LEVELS = tuple(level.value for level in ConfirmationLevel)
DEFAULT_REQUIRED_CONFIRMATION_LEVEL = ConfirmationLevel.DISPLAY_CONFIRMED
# NONE není požadavek: "stačí cokoliv" by z pouhého odeslání udělalo IN_SYNC.
REQUIRABLE_CONFIRMATION_LEVELS = tuple(level.value for level in ConfirmationLevel if level is not ConfirmationLevel.NONE)


def parse_required_confirmation_level(value: str) -> ConfirmationLevel:
    """Hodnota z konfigurace -> úroveň. Neznámý řetězec nebo NONE = ValueError."""
    if value not in REQUIRABLE_CONFIRMATION_LEVELS:
        raise ValueError(f"Neplatná požadovaná úroveň potvrzení: {value!r}")
    return ConfirmationLevel(value)


def effective_required_level(configured: str | None) -> ConfirmationLevel:
    """Nenastaveno nebo nečitelné = DISPLAY_CONFIRMED. Chyba v konfiguraci nikdy požadavek nesníží."""
    try:
        return parse_required_confirmation_level(configured)
    except (ValueError, TypeError):
        return DEFAULT_REQUIRED_CONFIRMATION_LEVEL


def level_satisfies(level: ConfirmationLevel | str | None, required: ConfirmationLevel) -> bool:
    try:
        return ConfirmationLevel(level).rank >= required.rank
    except ValueError:
        return False


def _set(device, state: DisplaySyncState) -> None:
    device.display_sync_state = state.value


def _matched_state(device, required: ConfirmationLevel) -> DisplaySyncState:
    return DisplaySyncState.IN_SYNC if level_satisfies(device.confirmation_level, required) else DisplaySyncState.UNCONFIRMED


def set_desired_content(device, fingerprint: str, *, required: ConfirmationLevel, now: datetime) -> bool:
    """
    Zapíše desired obsah PŘED odesláním. Stejný otisk = vůbec nic (žádná verze, čas ani stav — retry,
    requeue a opakovaný render tedy nic nemění). Jiný otisk = verze +1 právě jednou.

    Když potvrzený obsah už odpovídá novému desired (A -> B -> A a displej A nikdy neopustil), je
    zařízení rovnou IN_SYNC. Výjimka: z UNCONFIRMED (mezitím mohl být přijat jiný obsah a starý důkaz
    už nemusí platit) zůstává UNCONFIRMED, dokud nepřijde čerstvý readback.
    """
    if device.desired_fingerprint == fingerprint:
        return False
    in_flight = device.display_sync_state == DisplaySyncState.UNCONFIRMED.value
    device.desired_fingerprint = fingerprint
    device.desired_version = (device.desired_version or 0) + 1
    device.desired_changed_at = now
    if device.confirmed_fingerprint != fingerprint:
        _set(device, DisplaySyncState.PENDING)
    elif in_flight:
        _set(device, DisplaySyncState.UNCONFIRMED)
    else:
        _set(device, _matched_state(device, required))
    return True


def mark_desired_unresolvable(device, *, now: datetime) -> bool:
    """
    Desired obsah nejde určit (chybí šablona, neplatná cenová data): dosavadní otisk už NEPLATÍ jako
    záměr, takže se zahodí (je to změna desired -> verze +1, jen při prvním výskytu) a stav je FAILED,
    dokud render zase neprojde. Bez toho by zařízení zůstalo IN_SYNC vůči obsahu, který už nechceme.
    """
    changed = device.desired_fingerprint is not None
    if changed:
        device.desired_fingerprint = None
        device.desired_version = (device.desired_version or 0) + 1
        device.desired_changed_at = now
    _set(device, DisplaySyncState.FAILED)
    return changed


def _confirm(device, fingerprint: str, level: ConfirmationLevel, observed_at: datetime) -> None:
    device.confirmed_fingerprint = fingerprint
    device.confirmation_level = level.value
    device.confirmed_at = observed_at


def apply_submit_outcome(
    device, outcome: SubmitOutcome, *, submitted_fingerprint: str, required: ConfirmationLevel, now: datetime,
) -> None:
    """
    Výsledek odeslání `submitted_fingerprint`. Výsledek pro obsah, který už není aktuální desired,
    se ignoruje.

    Přijetí (ACCEPTED/CONFIRMED) je důkaz o ODESLANÉM obsahu na úrovni `outcome.confirmation_level`.
    Jako potvrzení se zapíše jen tehdy, když ta úroveň splňuje požadavek connection; jinak zůstává
    confirmed_* beze změny (přijetí není potvrzení) a stav je UNCONFIRMED. UNKNOWN_OUTCOME je taky
    UNCONFIRMED — pravdu řekne až dotaz. Vše ostatní je FAILED (přechodná sémantika do 2B-6; retry
    politiku to nemění).
    """
    if submitted_fingerprint != device.desired_fingerprint:
        return
    if outcome.accepted:
        if level_satisfies(outcome.confirmation_level, required):
            _confirm(device, submitted_fingerprint, outcome.confirmation_level, now)
            _set(device, DisplaySyncState.IN_SYNC)
        else:
            _set(device, DisplaySyncState.UNCONFIRMED)
    elif outcome.outcome_class is OutcomeClass.UNKNOWN_OUTCOME:
        _set(device, DisplaySyncState.UNCONFIRMED)
    else:
        _set(device, DisplaySyncState.FAILED)


def mark_submit_interrupted(device) -> None:
    """Odeslání začalo, ale výsledek neznáme (výjimka uprostřed pokusu): nejistý stav, ne FAILED."""
    if device.desired_fingerprint is not None:
        _set(device, DisplaySyncState.UNCONFIRMED)


def apply_confirmation_evidence(
    device, *, fingerprint: str, level: ConfirmationLevel, required: ConfirmationLevel, observed_at: datetime,
    pending: bool = False,
) -> None:
    """
    Čerstvý SROVNATELNÝ důkaz o zobrazeném obsahu (readback). Vždy se porovnává s AKTUÁLNÍM desired,
    takže opožděné potvrzení starého obsahu nikdy nedá IN_SYNC.

    Neshoda: DRIFT. Dvě výjimky — `pending` (zařízení samo hlásí, že přijatý obsah ještě nevykreslilo)
    je UNCONFIRMED, a FAILED zůstává FAILED (starý obsah na displeji selhání doručení jen potvrzuje).
    Bez desired obsahu se důkaz zapíše, ale není s čím porovnat.
    """
    _confirm(device, fingerprint, level, observed_at)
    failed = device.display_sync_state == DisplaySyncState.FAILED.value
    if device.desired_fingerprint is None:
        _set(device, DisplaySyncState.FAILED if failed else DisplaySyncState.UNKNOWN)
    elif fingerprint == device.desired_fingerprint:
        _set(device, _matched_state(device, required))
    elif not failed:
        _set(device, DisplaySyncState.UNCONFIRMED if pending else DisplaySyncState.DRIFT)


def apply_missing_evidence(device) -> None:
    """
    Čerstvý dotaz na DOSAŽITELNÉ zařízení nevrátil žádný srovnatelný otisk. confirmed_* se nemění
    (nic se nevymýšlí) a stav taky ne — kromě IN_SYNC postaveného na readbacku (DISPLAY_CONFIRMED):
    ten musí jít readbackem zopakovat, jinak je to jen UNCONFIRMED. IN_SYNC na nižší, výslovně
    povolené úrovni (výrobce bez readbacku) zůstává.
    """
    if (device.display_sync_state == DisplaySyncState.IN_SYNC.value
            and device.confirmation_level == ConfirmationLevel.DISPLAY_CONFIRMED.value):
        _set(device, DisplaySyncState.UNCONFIRMED)


def legacy_sync_status(display_sync_state: str) -> str:
    """
    Projekce do starého `sync_status` (kompatibilita API/UI). Jednosměrná: sync_status nikdy neřídí
    display_sync_state. Jen IN_SYNC dává IN_SYNC; UNKNOWN dává UNKNOWN; vše ostatní OUT_OF_SYNC.
    """
    if display_sync_state == DisplaySyncState.IN_SYNC.value:
        return "IN_SYNC"
    if display_sync_state == DisplaySyncState.UNKNOWN.value:
        return "UNKNOWN"
    return "OUT_OF_SYNC"
