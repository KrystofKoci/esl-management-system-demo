# Baseline: PERF-3-FINAL (poslední rozhodovací runtime baseline FÁZE 7)

> **Simulator-only baseline.** Veškerá měření i testy proběhly se `SimulatorAdapter` (virtuální ESL v Redis).
> Žádný reálný ESL hardware ani gateway nebyly testovány — konkrétní výrobce není vybrán (viz `docs/ROADMAP.md`).
> Production deployment ani production migrace nebyly provedeny ani autorizovány.

## Identita

| položka | hodnota |
|---|---|
| Datum běhu | 2026-10-02, okno zátěže 05:18–05:39 UTC (`t0 = 1790918282.20`, `perf-results/perf3final/t0.txt`) |
| Alembic head (kód) | `f3a4b5c6d7e8` |
| Alembic dev DB / bench DB | `f3a4b5c6d7e8` / `f3a4b5c6d7e8` (ověřeno read-only SELECT, PROJECT-CHECKPOINT-07) |
| Production DB | NOT VERIFIED / NOT AUTHORIZED |
| Kritéria | `perf-results/perf3-criteria.md` (stanovena před během; SHA-256 `0e23487c709d823892c864bfef2b0da2be2d24e1cbbd696344c12c1213f81a72`) |
| Prostředí | Windows host, Docker Desktop, izolovaný stack `esl-bench`; napájení AC 114/114 vzorků v okně, CPU 3301/3301 MHz (`power-monitor.csv`; sloupec `epoch` v tomto CSV je lokální čas interpretovaný jako UTC, tj. +7200 s) |

### Code identity (`perf-results/perf3final/code-identity.txt`, cesty relativně k `backend/`)

| soubor | SHA-256 při PERF-3-FINAL | stav po 8A-0 |
|---|---|---|
| `app/services/esl_update_service.py` | `6a29df16ff9f9726c404feee9352498e93b2a54dc8f9cfef9ac30aedb3928fe5` | beze změny |
| `app/services/promotion_sync.py` | `26caa1b43b79840b15f1f76227551e4feb928c271b6a06347b933ec872b90892` | beze změny |
| `app/services/pricing_service.py` | `1b8bc7b58b7bcbbf96907015d96421f9b043c04ac43ce3f5d8807152fa4cb3fd` | **jen docstring** (8A-0 doc sync) → `fa62b6ead956cfcfee633b0f0cb68ef6d9060a0ecd1e6dbe26000ed2f20b6b23`; AST kódu (docstringy maskované) ověřen identický |
| `app/worker.py` | `be249198c50de60166c37d3f38fe5118778dbfbfef19da96aadef680bcc6bb24` | beze změny |
| `app/models/esl.py` | `34b96bd279877cb6131d9474fea9f690ae94d308112a917185e2c2a4e4877012` | beze změny |
| `alembic/versions/f3a4b5c6d7e8_perf_3_fix_02b_delivery_backoff.py` | `46f49090f1b7611ead620a9cbb715be658534f5f1ca0810c51eedb5195d13d5c` | beze změny |
| `perf/perf3.py` | `3551d19c204d2f6af3aad7c486c2611b3be4460fcdb0eddfc7cf9f77c5499766` | beze změny |
| `perf/run.py` | `55ea005e0f5e13754f447ca748c9cc179bc27e8780a0578035f91658d8a44a12` | beze změny |
| `perf/seed.py` | `8bd4e841bdc837acbc9cef5bcdc53f1b38fd928f451f2c86b269b052ff2aa771` | beze změny |
| orchestrátor `perf3.sh` | `21b4f27681da9ae3fc34fc4e20397697dc4d60ee093e12a790a179379a22b733` | od 8A-0 v repu: `scripts/perf/perf3.sh` (byte-identický, viz `scripts/perf/PROVENANCE.md`) |

Ostatní soubory backendu nebyly při PERF-3-FINAL hashovány. Git historie začíná až commitem 8A-0
(`chore: establish tested ESL platform baseline`), který tento stav zachycuje.

## Regrese při PERF-3-FINAL

| sada | výsledek | důkaz |
|---|---|---|
| Backend pytest (`docker compose exec -T backend python -m pytest -q -p no:cacheprovider`) | **1243 passed, 3 skipped, 0 failed** (635 s) | `perf-results/perf3final/backend-full.log` |
| Frontend `tsc --noEmit` (čistý `node:22` kontejner, `npm ci`) | **PASS** (exit 0) | `perf-results/perf3final/frontend.log` |
| Frontend `next build` | **PASS** (exit 0) | `perf-results/perf3final/frontend.log` |
| E2E P0 (`scripts/e2e.py`, stack `esl-e2e`) | **26 passed** | `perf-results/perf3final/e2e.log` |

## PERF-3-FINAL — 23/23 tvrdých kritérií PASS

Scénář: 10 000 ESL, 113 200 produktů, 8 API klientů, 20 min integrovaný load (poll + kampaně + ERP + výpadek
updates workeru 60 s) + drain. Zdroj: `perf-results/perf3final/runner-stdout.txt`, `perf3-20261002T053905.json`.

| oblast | výsledek |
|---|---|
| API | 193 704 req, **161,4 req/s**, p50 45,9 / **p95 83,5** / **p99 140,1 ms**, 0 chyb, izolace 0/79 sond |
| Poll cykly (10 000 zařízení) | 96,4 / 66,6 / 65,9 / 69,1 s (limit 180 s), 0 skipů |
| ERP | #1 1,97 s; **#2 promotion activation 2,51 s** (limit 10 s); #3 2,35 s (0 jobů); #4 2,47 s; #5 1,85 s; identický re-import 0,82 s (0 jobů) |
| Update položky | 3150 (3028 SUCCESS / 122 FAILED záměrně, 0 neočekávaných); p95 mimo výpadek **9,2 s** |
| Výpadek updates workeru | 204 položek, 0 pending, poslední dokončena 8,1 s po restartu |
| Kampaně | C1 73,0 s, C2 38,1 s, C3 157,4 s (limit 180 s) |
| Korektnost | izolace 0, koncový stav 1479/1479, rodičovské joby 0 nesouladů, 0 duplicitních incidentů, AUTO/FIXED 0 porušení, idempotence 0 jobů |
| G3 priorita cen | `g3_oracle.py` **0/3570** porušení (`g3-oracle.txt`); vestavěná kontrola `perf/perf3.py` hlásí 66 falešných porušení (známá chyba oracle — nezná seed ERP promotions) |
| DB spojení max | **30** (`res-pg.csv`), 0 QueuePool chyb |
| Kontejnery | 0 restartů / 0 OOM (`containers-before/after.txt`) |
| Delivery backoff (G4) | 0 automatických jobů uvnitř aktivního backoffu (`post-g4.txt`) |

**Známé omezení:** 38 záměrně simulovaných zařízení „přijme, ale nezobrazí“ (apply_probability < 1) →
132 automatických recovery položek za 20 min, max. 4 na zařízení; delivery backoff je nezachytí (backlog).

## Historie (souvislost)

Původní PERF-3 (`perf-results/perf3/`, 2026-10-01) byl **FAIL a ovlivněný napájením z baterie**
(Kernel-Power: `AcOnline=false`, ~2024 MHz) a Modern Standby po okně; následovaly PERF-3-FIX-01
(kanonický resolver v promo reconcile) a PERF-3-FIX-02B (dávkový promotion_sync + delivery backoff,
migrace `f3a4b5c6d7e8`). Raw logy kontejnerů (`log-*.txt`, `*.jsonl`) zůstávají jen lokálně (nejsou verzované, viz `.gitignore`).
