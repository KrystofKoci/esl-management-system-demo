"""
8A-2B-11: REŽIM PRODEJNY — slovník a politika. Čisté funkce: žádná DB, žádné I/O.

    LIVE     beze změny proti stavu před 8A-2B-11.
    SHADOW   ingest, ceny, desired stav zařízení i render běží; žádná HardwareOperation nevznikne a na hardware
             nejde nic (ani příkaz operátora, ani čtení stavu zařízení). Běží porovnání cen s pokladnou.
    PAUSED   pro hardware totéž co SHADOW, ale BEZ porovnání — provozní stop (rekonstrukce, inventura).
             Health gateway běží dál v obou režimech.

JEDINÉ rozhodnutí "smí tento krok na hardware" je `allows_step`. Vynucují ho dvě místa:
    vznik operace   app/services/hardware_operation_service.py (`create_operation`) a příprava obsahu
                    (`esl_update_service._prepare_display_update_locked`) — mimo LIVE operace nevznikne,
    admission       app/hardware/dispatch.py (`admit`) — tick dispatcheru i přímé provedení.
Periodický poll zařízení mimo LIVE prodejny přeskakuje (čtení je také I/O na hardware).

Mimo LIVE smí doběhnout jen OVĚŘENÍ operace, která už překročila hranici odeslání (příkaz mohl dorazit
k providerovi — pravdu je třeba zjistit); nové odeslání nikdy.
"""
import enum


class DispatchMode(str, enum.Enum):
    LIVE = "LIVE"
    SHADOW = "SHADOW"
    PAUSED = "PAUSED"


DISPATCH_MODES = tuple(mode.value for mode in DispatchMode)
LIVE = DispatchMode.LIVE.value
SHADOW = DispatchMode.SHADOW.value
PAUSED = DispatchMode.PAUSED.value

# Stavy operace, jejichž dalším krokem je DOTAZ na příkaz, který už hranici odeslání překročil.
_VERIFYING = frozenset({"ACCEPTED", "VERIFY_REQUIRED"})
# Stavy PŘED hranicí odeslání: příkaz u providera není, operaci lze pravdivě zrušit.
PRE_BOUNDARY_STATUSES = ("QUEUED", "DISPATCHING", "RETRY_WAIT", "WAITING_CONNECTIVITY")

MESSAGES = {
    SHADOW: "Prodejna je ve stínovém režimu (SHADOW) — obsah se připravuje, na hardware se nic neodesílá",
    PAUSED: "Provoz prodejny je pozastaven (PAUSED) — na hardware se nic neodesílá",
}


def is_live(mode: str | None) -> bool:
    """Chybějící režim (zařízení bez prodejny) = LIVE."""
    return mode is None or mode == LIVE


def allows_step(mode: str | None, *, status: str, kind: str) -> bool:
    """Smí operace ve stavu `status` udělat svůj další fyzický krok? LIVE vždy; mimo LIVE jen ověření
    (dotaz) příkazu za hranicí odeslání. Ruční VERIFY je nový příkaz operátora — mimo LIVE se neprovádí."""
    if is_live(mode):
        return True
    return status in _VERIFYING and kind != "VERIFY"


def compares_with_pos(mode: str | None) -> bool:
    """Porovnání cen s pokladnou běží v LIVE a SHADOW, v PAUSED ne."""
    return mode != PAUSED


def block_code(mode: str) -> str:
    """Strojový důvod (API 409, failure_code zrušené operace): STORE_MODE_SHADOW / STORE_MODE_PAUSED."""
    return f"STORE_MODE_{mode}"


def message(mode: str) -> str:
    return MESSAGES.get(mode, f"Prodejna je v režimu {mode} — na hardware se nic neodesílá")


class StoreModeBlocked(Exception):
    """Krok směrem k hardware byl odmítnut režimem prodejny. API ho vrací jako 409 s `code`."""

    def __init__(self, mode: str):
        super().__init__(message(mode))
        self.mode = mode
        self.code = block_code(mode)
        self.message = message(mode)


def item_reason(mode: str) -> str:
    """Text pro položku update jobu, která skončila bez operace: začíná strojovým kódem STORE_MODE_*."""
    return f"{block_code(mode)}: {message(mode)}"
