# PERF-3 nástroje — původ a identita (8A-0)

Tyto soubory dřív existovaly jen ve scratchpadu Claude session `fe02e4d3-7b74-49b3-8ef9-25975a83543c`
(`%LOCALAPPDATA%\Temp\claude\…\fe02e4d3-…\scratchpad\`). V 8A-0 byly zkopírovány **beze změny**
(byte-identické, `cp -p` zachoval mtime) — chování je stejné jako při PERF-3 / PERF-3-FINAL.

Běží VÝHRADNĚ proti izolovanému benchmark stacku `esl-bench` (`docker-compose.bench.yml`); nikdy proti
dev ani production. Pravidla bench stacku: `backend/perf/README.md`.

| soubor | SHA-256 | mtime originálu | ověření identity |
|---|---|---|---|
| `perf3.sh` | `21b4f27681da9ae3fc34fc4e20397697dc4d60ee093e12a790a179379a22b733` | 2026-10-01 06:41 | **HASH OVĚŘEN** — shoduje se se záznamem v `perf-results/perf3final/code-identity.txt` |
| `sample.sh` | `fc3fd894f6a56934bf2ba7993a43953d8e368c2b803f61d548e66a3cba4b269f` | 2026-09-30 06:55 | původ: volán z `perf3.sh` jako `$SP/sample.sh`; jediná kopie, od 2026-09-30 neměněna; formát výstupu odpovídá `perf3final/res-docker.csv` / `res-pg.csv`. Hash dříve nezaznamenán. |
| `g3_oracle.py` | `88a4403c8f8d01ba244dee1279393d50d24329474b020f18063d8cf0d8fba18f` | 2026-10-01 14:39 | původ: jediná kopie, neměněna od 2026-10-01 14:39 (před PERF-3-FINAL 2026-10-02 05:18 UTC); výstupní řádky přesně odpovídají `perf3/g3-oracle-recheck.log` a `perf3final/g3-oracle.txt`. Hash dříve nezaznamenán. |
| `sanity_final.py` | `44109be0022c6bb3a38eee4529c0e252163fc23960528dd83f5aeb5e5812c125` | 2026-10-02 07:13 (lokální čas) | původ: jediná kopie; výstup `[sanity] …` odpovídá `perf3final/sanity.txt`. Hash dříve nezaznamenán. |
| `post_g4_final.py` | `78425c1491927ff330845b64848aecb5c9d9ac287832d6c73347fe367d267f0b` | 2026-10-02 07:15 (lokální čas) | původ: jediná kopie; výstup `[post-g4] …` odpovídá `perf3final/post-g4.txt`. Hash dříve nezaznamenán. |

## Použití (jak bylo použito v PERF-3-FINAL)

- `perf3.sh <label> <duration_s> <drain_s> <outage:yes|no> [noseed]` — host orchestrace (Git Bash). PERF-3-FINAL:
  `perf3.sh perf3final 1200 900 yes`. Skript obsahuje **pevnou absolutní cestu** k projektu
  (`cd "/path/to/esl-management-system"`) a hledá `sample.sh` ve stejném adresáři
  (`SP="$(dirname "$0")"`) — proto jsou oba soubory zde vedle sebe. Na jiném stroji je nutné cestu upravit
  (záměrně NEupraveno, aby zůstala identita).
- `g3_oracle.py`, `sanity_final.py`, `post_g4_final.py` — Python skripty pro `bench-runner` kontejner
  (importují `perf.run` a `app.*`; `open_db()` vynucuje bench guard). Přesný příkaz, kterým byly spuštěny,
  nebyl zaznamenán.

## Známá omezení

- **G3 oracle v `backend/perf/perf3.py`** (vestavěná kontrola) nezná ERP promotions vytvořené seedem a hlásí
  falešná porušení (PERF-3-FINAL: 66). Rozhodující je `g3_oracle.py` (0/3570). Oprava = backlog, ne 8A-0.
- **Power monitoring** (`perf3final/power-monitor.csv`): skript, který CSV vytvořil, se nepodařilo dohledat
  (pravděpodobně inline PowerShell příkaz) — **není součástí repozitáře**. `power.ps1` ze stejného scratchpadu
  má jiný výstupní formát, proto zde není.
