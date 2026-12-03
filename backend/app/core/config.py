"""
Centrální konfigurace aplikace.
Všechny hodnoty se čtou z prostředí (.env), nic není natvrdo v kódu.
"""
from functools import lru_cache
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # Obecné
    APP_NAME: str = "ESL Management System"
    ENVIRONMENT: str = "development"
    DEBUG: bool = True
    # OPS-2: úroveň strukturovaného JSON logu (app/core/logging_config.py)
    LOG_LEVEL: str = "INFO"

    # Databáze
    DATABASE_URL: str = "postgresql+psycopg2://esl:esl@db:5432/esl_management"
    # PERF-2A: SQLAlchemy pool na proces (výchozí = původní defaulty). Worst-case spojení
    # = procesy × (DB_POOL_SIZE + DB_MAX_OVERFLOW) — viz deploy/README.md "DB connection budget".
    DB_POOL_SIZE: int = 5
    DB_MAX_OVERFLOW: int = 10
    # 8A-SCALE-1F: application_name spojení (pg_stat_activity) = původce transakce. Prázdné = odvodí se z příkazu
    # procesu (celery worker → fronty z -Q, beat, API); viz app.db.session.application_name.
    DB_APPLICATION_NAME: str = ""

    # PERF-2C: hromadné fan-outy (campaign/promo reconciliace, ERP sync, plánované ceny).
    # async = ohraničené chunky položek na Celery frontu `updates` (produkce); inline = zpracovat
    # hned kanonickým process_update_job (pytest). Záměr je v obou režimech nejdřív commitnutý v DB.
    ESL_UPDATE_DISPATCH: Literal["async", "inline"] = "async"
    # 8A-SCALE-1F: část dávky nesmí přesáhnout 200 položek (férové prokládání prodejen, krátké transakce).
    ESL_UPDATE_CHUNK_SIZE: int = Field(default=100, ge=1, le=200)
    # 8A-SCALE-1F: převzetí části dávky workerem (esl_update_job_items.claimed_until). Worker ho prodlužuje, dokud
    # část zpracovává; po vypršení (pád procesu) položky znovu rozešle sweep — ne visibility timeout brokeru.
    ESL_UPDATE_CHUNK_LEASE_SECONDS: float = Field(default=45.0, ge=5)
    ESL_UPDATE_CHUNK_RENEW_SECONDS: float = Field(default=15.0, ge=1)
    # Položka, kterou žádný worker nepřevzal (ztracená zpráva), se rozešle znovu po této lhůtě — jen když je fronta
    # brokeru prázdná (jinak zpráva na zpracování teprve čeká). Bez dostupného brokeru platí STALE_QUEUED_GRACE.
    ESL_UPDATE_UNCLAIMED_GRACE_SECONDS: float = Field(default=60.0, ge=5)
    ESL_UPDATE_SWEEP_SECONDS: float = Field(default=30.0, gt=0)

    # 8A-2B-7: dispatcher hardware operací (app/hardware/dispatch.py, app/services/hardware_dispatcher.py).
    # Souběžnost FYZICKÝCH operací ("aktivní" = operace s platným lease). Žádná hodnota není vázaná na
    # konkrétního výrobce — rozpočet provider connection lze přebít v jejím `limits`
    # ({"max_concurrent_operations": N}). Výchozí hodnoty jsou konzervativní technické výchozí hodnoty.
    HW_DISPATCH_GLOBAL_LIMIT: int = Field(default=200, ge=1)
    HW_DISPATCH_PROVIDER_LIMIT: int = Field(default=100, ge=1)
    HW_DISPATCH_STORE_LIMIT: int = Field(default=20, ge=1)
    HW_DISPATCH_GATEWAY_LIMIT: int = Field(default=10, ge=1)
    # Ověřování (dotazy po nejistém výsledku) má vlastní strop, aby bouře ověřování nevyčerpala rozpočet odesílání.
    HW_DISPATCH_VERIFY_LIMIT: int = Field(default=40, ge=1)
    # Údržba (priorita MAINTENANCE) smí držet nejvýš tento podíl globálního rozpočtu.
    HW_DISPATCH_MAINTENANCE_SHARE: float = Field(default=0.25, gt=0, le=1)
    # Přímé provedení mimo dispatcher (request, položka update jobu) smí využít nejvýš tento podíl
    # každého rozpočtu; zbytek je vyhrazen frontě, kterou férově uvolňuje dispatcher.
    HW_DISPATCH_DIRECT_SHARE: float = Field(default=0.5, gt=0, le=1)
    HW_DISPATCH_TICK_SECONDS: float = Field(default=5.0, gt=0)
    # Jak dlouho drží dispatcher uvolněnou operaci, než ji převezme executor (ztracená zpráva -> znovu).
    HW_DISPATCH_LEASE_SECONDS: int = Field(default=60, ge=5)
    HW_DISPATCH_RECOVERY_BATCH: int = Field(default=200, ge=1)     # propadlé lease na jeden tick
    HW_DISPATCH_PARK_BATCH: int = Field(default=500, ge=1)         # zaparkování za otevřený circuit na tick
    HW_DISPATCH_RECONNECT_BATCH: int = Field(default=50, ge=1)     # 8A-SCALE-1F: nepoužívá se (nahrazeno náběhem níže)
    # 8A-SCALE-1F: NÁBĚH uvolňování po zavření circuitu (ADR 8A-SCALE-1F/4). Začíná na START operací/s, každých
    # STEP_SECONDS bez chyb se zdvojnásobí (strop = rozpočet rozsahu), při chybovosti nad ERROR_RATIO klesne na polovinu.
    HW_DISPATCH_RAMP_START_PER_SECOND: float = Field(default=10.0, gt=0)
    HW_DISPATCH_RAMP_STEP_SECONDS: float = Field(default=30.0, gt=0)
    HW_DISPATCH_RAMP_ERROR_RATIO: float = Field(default=0.2, gt=0, le=1)
    # 8A-SCALE-1F: DOPLNĚNÍ uvolněných slotů bez čekání na tick (ADR 8A-SCALE-1F/1). Signál se slučuje: nejvýš jedno
    # doplnění na připojení za tento interval. Tick zůstává pojistkou (ztracený signál, výpadek Redisu).
    HW_DISPATCH_REFILL_ENABLED: bool = True
    HW_DISPATCH_REFILL_INTERVAL_MS: int = Field(default=200, ge=20, le=5000)
    # Kolik operací smí prodejna dostat v JEDNOM kole férového výběru (ADR 8A-SCALE-1F/3).
    HW_DISPATCH_STORE_ROUND: int = Field(default=2, ge=1, le=20)
    # Jak dlouho smí převzetí rozpočtů čekat na advisory zámek, než se doplnění / tick vzdá (další to zkusí znovu).
    HW_DISPATCH_LOCK_TIMEOUT_MS: int = Field(default=2000, ge=50)
    # 8A-SCALE-1F: nesouhlas zpětného čtení — nejdřív počkat a číst znovu; výchozí lze přebít na připojení
    # (limits["readback_recheck_seconds"]). Nejvýš JEDNO opakované odeslání na operaci, pak FAILED / READBACK_MISMATCH.
    HW_READBACK_RECHECK_SECONDS: float = Field(default=3.0, ge=0, le=300)
    # 8A-SCALE-1F: po vypršení převzetí se otevřený pokus mrtvého executoru uzavře jako LOST_EXECUTOR; pokus otevřený
    # déle než převzetí + tato rezerva je porušení invariantu (sweep ho uzavře a zaloguje).
    HW_ATTEMPT_ORPHAN_GRACE_SECONDS: float = Field(default=30.0, ge=0)
    HW_DISPATCH_RAMP_SECONDS: float = Field(default=60.0, ge=0)    # náběh rozpočtu rozsahu po zavření circuitu
    HW_DISPATCH_JITTER_SECONDS: float = Field(default=5.0, ge=0)   # horní mez jitteru (retry, uvolnění, zkouška)
    HW_DISPATCH_AGING_SECONDS: float = Field(default=300.0, ge=0)  # stárnutí priority: o třídu za interval
    # Circuit breaker (rozsahy: provider connection, prodejna, gateway).
    HW_CIRCUIT_FAILURE_THRESHOLD: int = Field(default=5, ge=1)
    HW_CIRCUIT_WINDOW_SECONDS: float = Field(default=60.0, gt=0)
    HW_CIRCUIT_OPEN_SECONDS: float = Field(default=30.0, gt=0)
    HW_CIRCUIT_OPEN_MAX_SECONDS: float = Field(default=900.0, gt=0)
    HW_CIRCUIT_PROBE_COUNT: int = Field(default=1, ge=1)
    HW_CIRCUIT_PROBE_TIMEOUT_SECONDS: float = Field(default=180.0, gt=0)
    HW_THROTTLE_MAX_LEVEL: int = Field(default=4, ge=0, le=10)
    HW_THROTTLE_DECAY_SECONDS: float = Field(default=60.0, gt=0)

    # 8A-2B-8: gateway health (app/hardware/health.py, app/services/gateway_health_service.py).
    HW_HEALTH_EVALUATE_SECONDS: float = Field(default=30.0, gt=0)       # perioda dávkového vyhodnocení (beat)
    HW_HEALTH_HEARTBEAT_SECONDS: float = Field(default=60.0, gt=0)      # jak často se gateway zkouší (probe adaptéru)
    HW_HEALTH_STALE_MULTIPLIER: float = Field(default=3.0, ge=1)        # bez úspěchu déle než heartbeat x N -> OFFLINE
    HW_HEALTH_OFFLINE_FAILURES: int = Field(default=3, ge=1)            # neúspěšná pozorování v řadě -> OFFLINE
    HW_HEALTH_WINDOW_SECONDS: float = Field(default=120.0, gt=0)        # okno pro DEGRADED
    HW_HEALTH_DEGRADED_FAILURE_RATIO: float = Field(default=0.3, gt=0, le=1)
    HW_HEALTH_DEGRADED_LATENCY_MS: int = Field(default=2000, ge=1)
    HW_HEALTH_STABILIZE_SECONDS: float = Field(default=30.0, ge=0)      # hystereze OFFLINE -> ONLINE i odklad uvolnění po zavření circuitu
    HW_HEALTH_STABILIZE_SUCCESSES: int = Field(default=2, ge=1)
    HW_HEALTH_PROBE_BATCH: int = Field(default=500, ge=1)               # gateway zkoušených v jednom vyhodnocení
    # Incidenty: N selhaných operací se stejnou normalizovanou příčinou v jedné prodejně za okno -> jeden incident.
    HW_INCIDENT_SURGE_THRESHOLD: int = Field(default=10, ge=2)
    HW_INCIDENT_SURGE_WINDOW_SECONDS: float = Field(default=900.0, gt=0)
    HW_INCIDENT_STALLED_SECONDS: float = Field(default=900.0, gt=0)     # dohánění po obnově nepostupuje déle -> incident
    HW_RECONNECT_DELTA_BATCH: int = Field(default=200, ge=1)            # zařízení desired != confirmed na jedno vyhodnocení a gateway
    HW_DISPATCH_DEADLINE_BATCH: int = Field(default=100, ge=1)          # expirace čekajících operací s termínem na tick

    # 8A-SCALE-1G: poll po bránách (app/services/gateway_poll.py, ADR 8A-SCALE-1G/1–2).
    POLL_GATEWAY_BULK: bool = True                                      # False = dosavadní čtení po zařízení
    POLL_SPREAD_SECONDS: float = Field(default=90.0, ge=0)              # průchod se rozloží do vln během této doby
    POLL_WAVES: int = Field(default=10, ge=1)                           # počet vln (brány v pořadí podle hashe ID)
    POLL_SQL_CHUNK: int = Field(default=500, ge=1, le=500)              # řádků v jednom hromadném porovnání / zápisu
    # 8A-SCALE-1G: gateway jedné vlny se čtou souběžně (vlastní spojení na gateway); 1 = postupně
    POLL_GATEWAY_CONCURRENCY: int = Field(default=4, ge=1, le=16)
    # 8A-SCALE-1G (ADR 8A-SCALE-1G/10): zařízení se změnou se vyřizují po částech — jedna krátká transakce na část
    POLL_OBSERVED_CHUNK: int = Field(default=5, ge=1, le=20)
    # Zařízení beze změny (IN_SYNC, stejný otisk, žádný incident) poll nepřepisuje při každém průchodu: last_seen /
    # confirmed_at / telemetrie se zapíší, jen když se telemetrie změnila nebo jsou starší než tato doba.
    POLL_REFRESH_UNCHANGED_SECONDS: float = Field(default=3600.0, ge=0)
    # 8A-SCALE-1G: inkrementální periodické úlohy (app/services/incremental_jobs.py, ADR 8A-SCALE-1G/3).
    PERIODIC_SWEEP_BATCH: int = Field(default=5000, ge=1)               # klíčů rolujícího průchodu na běh
    PERIODIC_CHANGE_MARGIN_SECONDS: float = Field(default=120.0, ge=0)  # rezerva watermarku (pozdní commit)
    PERIODIC_CHUNK: int = Field(default=500, ge=1, le=500)              # prvků v jedné krátké transakci

    # 8A-2B-9: perioda přepočtu store_operational_summary (beat). Souhrn starší než 3× interval je "stale".
    STORE_SUMMARY_INTERVAL_SECONDS: float = Field(default=60.0, gt=0)
    STORE_SUMMARY_CHUNK: int = Field(default=5, ge=1)                   # 8A-SCALE-1G: prodejen v jedné transakci přepočtu
    # 8A-SCALE-2F (ADR 8A-SCALE-2F/11): a nejvýš tolik zařízení v ní; po opravě čtení (rozdíly s tenantem) je upsert
    # části 5 prodejen ~10 ms — větší části = méně sekvenčních příkazů průchodu (vývojový běh 7: 904 příkazů, p95 40 s)
    STORE_SUMMARY_CHUNK_DEVICES: int = Field(default=10000, ge=1)
    STORE_SUMMARY_READ_DEVICES: int = Field(default=4000, ge=1)         # 8A-SCALE-2F: zařízení v jednom čtení čítačů

    # 8A-2B-11: režim prodejny (app/hardware/store_mode.py). Výchozí režim NOVĚ zakládané prodejny; integrace
    # Demo Retail (8A-3) zakládá prodejny jako SHADOW. Existující prodejny migrace nechává v LIVE.
    STORE_DEFAULT_DISPATCH_MODE: Literal["LIVE", "SHADOW", "PAUSED"] = "LIVE"
    # Jak dlouho smí proces věřit nápovědě "které prodejny nejsou LIVE" (store_mode_lookup); admission čte vždy z DB.
    STORE_MODE_CACHE_SECONDS: float = Field(default=5.0, ge=0)
    # Porovnání s pokladnou (app/services/pos_comparison_service.py).
    POS_COMPARE_INTERVAL_SECONDS: float = Field(default=300.0, gt=0)      # perioda běhu (beat)
    POS_COMPARE_RETENTION_DAYS: int = Field(default=90, ge=1)             # běhy a vyřešené rozdíly
    # 8A-SCALE-1G: porovnání po částech prodejen — každá část je vlastní krátká transakce (ADR 8A-SCALE-1G/7)
    POS_COMPARE_STORE_CHUNK: int = Field(default=1, ge=1)   # 8A-SCALE-2F: 1 prodejna (ADR 8A-SCALE-2F/6)
    # 8A-SCALE-2F po běhu 8: zápis a uzavírání rozdílů po pevných dávkách, každá vlastní transakce (ADR 8A-SCALE-2F/10)
    POS_COMPARE_WRITE_BATCH: int = Field(default=500, ge=1)
    POS_INCIDENT_CHUNK: int = Field(default=10, ge=1)       # incidenty prodejen: commit po každých N prodejnách
    POS_PRICE_RETENTION_DAYS: int = Field(default=90, ge=1)               # nahrazené ceny pokladny
    POS_ROUNDING_UNIT: float = Field(default=1.0, gt=0)                   # "rozdíl jen zaokrouhlením" = na celé koruny
    SHELF_POS_MISMATCH_THRESHOLD_SECONDS: float = Field(default=900.0, gt=0)  # starší rozdíl regál ↔ pokladna = výjimka + incident
    POS_IMPORT_MAX_BYTES: int = Field(default=10_000_000, ge=1)         # výchozí limit importu tenantu
    # 8A-SCALE-2F: strop, do kterého může správce limit tenantu zvýšit (`max_import_bytes` v konfiguraci zdroje).
    POS_IMPORT_MAX_BYTES_CEILING: int = Field(default=100_000_000, ge=1)
    # Důkaz ceny na regálu (shelf_price_history): cenová evidence, zákon o cenách §11 — výchozí 3 roky.
    SHELF_PRICE_HISTORY_RETENTION_DAYS: int = Field(default=1095, ge=30)
    PRICE_EVIDENCE_EXPORT_MAX_ROWS: int = Field(default=200_000, ge=1)

    # 8A-2B-11B: zákonné náležitosti cenovky (zapínají se NA TENANT v tabulce tenant_price_compliance, výchozí vypnuto).
    # Časové pásmo tenantu pro data na cenovce a pro 30denní okno; řádek tenantu ho může přebít.
    TENANT_TIMEZONE: str = "Europe/Prague"
    # Perioda záznamu historie prodejní ceny (beat; pricing_service.observe_selling_prices).
    PRICE_HISTORY_INTERVAL_SECONDS: float = Field(default=60.0, gt=0)
    # Historie prodejní ceny je cenová evidence (zákon o cenách §11): nejméně 3 roky.
    SELLING_PRICE_HISTORY_RETENTION_DAYS: int = Field(default=1095, ge=1095)
    # Jak daleko zpět se čte historie pro výpočet referenční ceny (řada postupných slev může začínat dřív než před 30 dny).
    PRICE_REFERENCE_LOOKBACK_DAYS: int = Field(default=365, ge=60)
    # Inbox callbacků (app/services/inbox_service.py).
    INBOX_MAX_BODY_BYTES: int = Field(default=65_536, ge=1)
    INBOX_REPLAY_WINDOW_SECONDS: float = Field(default=300.0, gt=0)       # časové razítko požadavku ±5 min
    INBOX_SWEEP_INTERVAL_SECONDS: float = Field(default=30.0, gt=0)       # periodický sweep nezpracovaných řádků
    INBOX_SWEEP_GRACE_SECONDS: float = Field(default=15.0, ge=0)          # řádek mladší nechává sweep workeru
    INBOX_SWEEP_BATCH: int = Field(default=200, ge=1)
    INBOX_MAX_ATTEMPTS: int = Field(default=5, ge=1)
    INBOX_RETENTION_DAYS: int = Field(default=30, ge=1)

    # PERF-2D: retence obrazových dat historických renderů (app/services/render_retention.py).
    # VYPNUTO — dry-run je vždy povolený, skutečný běh jen ručně (`ops_cli render-retention --apply`)
    # s ENABLED=true. Délky jsou technické výchozí hodnoty; obchodní/právní retenci určuje provozovatel.
    # 8A-2B-10: GC nereferencovaných artefaktů renderu (rendered_artifacts) — grace ve dnech (min. 1).
    RENDER_ARTIFACT_GC_GRACE_DAYS: float = Field(default=7.0, ge=1)
    RENDER_RETENTION_ENABLED: bool = False
    RENDER_RETENTION_DAYS: int = Field(default=90, ge=7)
    RENDER_RETENTION_FAILED_KEEP_DAYS: int = Field(default=90, ge=7)

    # Redis / Celery
    REDIS_URL: str = "redis://redis:6379/0"
    CELERY_BROKER_URL: str = "redis://redis:6379/0"
    CELERY_RESULT_BACKEND: str = "redis://redis:6379/1"

    # Auth
    JWT_SECRET_KEY: str = "CHANGE_ME_IN_PRODUCTION"
    JWT_ALGORITHM: str = "HS256"
    ACCESS_TOKEN_EXPIRE_MINUTES: int = 15             # 8A-2B-12A: krátký access token (dříve 60); obnovu řeší refresh s rotací
    REFRESH_TOKEN_EXPIRE_DAYS: int = 14

    # Multitenancy — první tenant, POUZE jako inicializační seed, nikdy natvrdo v logice
    DEFAULT_TENANT_SLUG: str = "demo"

    # Bezpečnostní pravidlo pro validaci cenových změn (viz spec bod 25)
    MAX_AUTO_PRICE_CHANGE_PERCENT: float = 50.0

    # Battery health thresholds (spec bod 38) — hystereze proti flapping alertů:
    # pod WARNING vzniká/trvá LOW_BATTERY incident, teprve při dosažení vyššího
    # RECOVERY prahu se považuje za vyřešený (viz
    # esl_update_service.reconcile_battery_state). JEDNO místo pravdy pro obě
    # strany, které dřív měly svůj vlastní nezávislý hardcoded threshold:
    # app/adapters/esl/simulator.py (klasifikace DeviceStatusResult.status) i
    # dřívější app/worker.py::LOW_BATTERY_THRESHOLD.
    LOW_BATTERY_WARNING_THRESHOLD: int = 15
    LOW_BATTERY_RECOVERY_THRESHOLD: int = 20

    # CORS — production (same-origin přes reverse proxy) typicky prázdný seznam = CORS middleware vypnutý.
    CORS_ORIGINS: list[str] = ["http://localhost:3000"]

    # DEPLOY-2: /docs, /redoc, /openapi.json. None = výchozí podle prostředí
    # (development zapnuto, production vypnuto); explicitní true/false má přednost.
    ENABLE_API_DOCS: bool | None = None

    # E2E-2: zkrácené beat intervaly — účinné JEN při ENVIRONMENT=e2e (app/worker.py);
    # production guard flag odmítne (app/core/production_guard.py).
    E2E_FAST_SCHEDULE: bool = False

    # SEC-PROD-2: rate limiting /api/auth/login + /api/auth/refresh (Redis, sdílené mezi
    # workery/instancemi — app/core/rate_limit.py). Fixed-window čítače, TTL = okno.
    RATE_LIMIT_ENABLED: bool = True
    # Výpadek Redis: True = propustit (login funguje, loguje se ERROR `rate_limiter_unavailable`),
    # False = 503 (fail closed). Zdůvodnění v app/core/rate_limit.py.
    RATE_LIMIT_FAIL_OPEN: bool = True
    LOGIN_RATE_LIMIT_IP_FAILED_MAX: int = 20          # neúspěšné pokusy z 1 IP / okno
    LOGIN_RATE_LIMIT_IP_TOTAL_MAX: int = 100          # všechny pokusy z 1 IP / okno (bcrypt CPU)
    LOGIN_RATE_LIMIT_IP_WINDOW_SECONDS: int = 300
    LOGIN_RATE_LIMIT_ACCOUNT_MAX: int = 5             # neúspěšné pokusy na (tenant, e-mail) / okno
    LOGIN_RATE_LIMIT_ACCOUNT_WINDOW_SECONDS: int = 900
    REFRESH_RATE_LIMIT_IP_TOTAL_MAX: int = 120
    REFRESH_RATE_LIMIT_IP_FAILED_MAX: int = 10
    REFRESH_RATE_LIMIT_USER_MAX: int = 30
    REFRESH_RATE_LIMIT_WINDOW_SECONDS: int = 300

    # 8A-2B-12A: hádání hesel — rostoucí zpoždění a eskalující dočasné zablokování účtu (app/core/login_guard.py).
    # Po LOGIN_DELAY_AFTER_FAILURES neúspěších v řadě musí další pokus počkat BASE * 2^(n) s (nejvýš MAX). Po
    # LOGIN_RATE_LIMIT_ACCOUNT_MAX neúspěších je účet zablokovaný na okno účtu; každé další zablokování během 24 h
    # trvá dvakrát déle (nejvýš LOGIN_LOCKOUT_MAX_SECONDS). Vše podle (tenant, e-mail) — i pro neexistující účet.
    LOGIN_DELAY_AFTER_FAILURES: int = Field(default=3, ge=1)
    LOGIN_DELAY_BASE_SECONDS: float = Field(default=2.0, ge=0)        # 0 = bez zpoždění (testy)
    LOGIN_DELAY_MAX_SECONDS: float = Field(default=60.0, ge=0)
    LOGIN_LOCKOUT_MAX_SECONDS: int = Field(default=14_400, ge=60)

    # 8A-2B-12A: MFA (TOTP, RFC 6238). Povinné pro TENANT_ADMIN a SUPER_ADMIN, volitelné pro ostatní role.
    MFA_REQUIRED_FOR_ADMINS: bool = True
    MFA_ISSUER: str = "ESL Management"
    MFA_TOKEN_EXPIRE_MINUTES: int = Field(default=5, ge=1)           # mezikrok přihlášení (heslo ověřeno, čeká se na kód)
    MFA_MAX_ATTEMPTS: int = Field(default=5, ge=1)                   # špatné kódy na uživatele / okno
    MFA_ATTEMPT_WINDOW_SECONDS: int = Field(default=900, ge=60)
    MFA_BACKUP_CODE_COUNT: int = Field(default=10, ge=1, le=20)

    # 8A-2B-12A: API. Limit těla požadavku (inbox má vlastní, přísnější INBOX_MAX_BODY_BYTES); opakované 403 z jednoho
    # účtu = bezpečnostní událost REPEATED_FORBIDDEN (jednou za okno).
    MAX_REQUEST_BODY_BYTES: int = Field(default=5 * 1024 * 1024, ge=1024)
    FORBIDDEN_ALERT_THRESHOLD: int = Field(default=10, ge=2)
    FORBIDDEN_ALERT_WINDOW_SECONDS: int = Field(default=300, ge=10)
    INBOX_RATE_LIMIT_IP_MAX: int = Field(default=600, ge=1)          # požadavků na inbox z 1 IP / okno
    INBOX_RATE_LIMIT_WINDOW_SECONDS: int = Field(default=60, ge=1)

    # 8A-2B-12B: RETENCE OSOBNÍCH ÚDAJŮ (app/services/privacy_service.py, DEVELOPMENT/PRIVACY.md). Výchozí lhůty jsou
    # NÁVRH dodavatele — konečné určí Demo Retail jako správce (master §57). RETENTION_ENABLED=false (výchozí, DEV) = úloha jen
    # spočítá, co BY udělala; produkční profil vyžaduje true (app/core/production_guard.py). 0 dní = kategorie vypnutá.
    RETENTION_ENABLED: bool = False
    RETENTION_BATCH_SIZE: int = Field(default=1000, ge=1, le=10_000)
    RETENTION_MAX_BATCHES: int = Field(default=20, ge=1)
    # 8A-SCALE-1G: retence PROVOZNÍCH dat (app/services/data_retention_service.py, ADR 8A-SCALE-1G/4) — výchozí lhůty
    # ve dnech, tenant je smí přepsat (tenant_data_retention); 0 = kategorie vypnutá. Řídí se RETENTION_ENABLED.
    RETENTION_OPERATIONS_DAYS: int = Field(default=90, ge=0)
    RETENTION_JOBS_DAYS: int = Field(default=90, ge=0)
    RETENTION_RENDERS_DAYS: int = Field(default=90, ge=0)
    RETENTION_EVENTS_DAYS: int = Field(default=180, ge=0)
    RETENTION_HEALTH_DAYS: int = Field(default=180, ge=0)
    # IP adresy (a e-mail u neúspěšných přihlášení) v auditu a bezpečnostních událostech: řádek zůstává, údaj se smaže.
    RETENTION_AUDIT_IP_DAYS: int = Field(default=180, ge=0)
    # Doručené / uzavřené notifikace uživatelům.
    RETENTION_NOTIFICATIONS_DAYS: int = Field(default=90, ge=0)
    # Deaktivovaný účet se po lhůtě sám pseudonymizuje (jméno, e-mail, prodejny, MFA, relace). Poslední správce nikdy.
    RETENTION_DEACTIVATED_USER_DAYS: int = Field(default=365, ge=0)
    # Rozpracovaný, nedokončený zápis MFA (tajemství čekající na potvrzení kódem).
    RETENTION_MFA_PENDING_DAYS: int = Field(default=1, ge=0)

    # SEC-PROD-2: integrace. CSV smí číst jen z <INTEGRATION_CSV_BASE_DIR>/<tenant_id>/;
    # nenastaveno = CSV provider fail closed. REST jen https:// na veřejné adresy;
    # INTEGRATION_ALLOW_PRIVATE_NETWORK je jen pro lokální vývoj (production guard ho odmítne).
    INTEGRATION_CSV_BASE_DIR: str = ""
    INTEGRATION_ALLOW_PRIVATE_NETWORK: bool = False
    INTEGRATION_HTTP_TIMEOUT_SECONDS: float = 10.0
    INTEGRATION_MAX_RESPONSE_BYTES: int = 5_000_000
    INTEGRATION_MAX_CSV_BYTES: int = 20_000_000

    # SEC-PROD-4: šifrování integration secrets at rest (AES-256-GCM, app/core/secret_box.py).
    # Klíč = base64 32 bajtů, NIKDY v DB/image. Starší klíče pro rotaci: "kid:base64,kid2:base64".
    INTEGRATION_ENCRYPTION_KEY: str = ""
    INTEGRATION_ENCRYPTION_KEY_ID: str = "k1"
    INTEGRATION_ENCRYPTION_OLD_KEYS: str = ""

    # SEC-PROD-4: retence refresh sessions po revokaci/expiraci (forenzní stopa), pak mazání v dávkách.
    REFRESH_SESSION_RETENTION_DAYS: int = 30

    # NOTIFY-2: e-mailový kanál notifikací — DEFAULTNĚ VYPNUTÝ. Credentials jen z env/secrets,
    # nikdy do DB (preferences/outbox). Production guard validuje, pokud je zapnutý.
    NOTIFY_EMAIL_ENABLED: bool = False
    SMTP_HOST: str = ""
    SMTP_PORT: int = 587
    SMTP_SECURITY: str = "starttls"          # starttls | ssl | none
    SMTP_USERNAME: str = ""
    SMTP_PASSWORD: str = ""
    SMTP_FROM: str = ""
    SMTP_TIMEOUT_SECONDS: float = 10.0
    SMTP_ALLOW_INSECURE: bool = False        # production: SMTP_SECURITY=none jen s explicitním opt-in
    PUBLIC_BASE_URL: str = "http://localhost:3000"
    # Agregace e-mailů: první digest skupiny se odešle po okně, další nejdřív po cooldownu.
    NOTIFY_EMAIL_WINDOW_SECONDS: int = 120
    NOTIFY_EMAIL_COOLDOWN_SECONDS: int = 3600

    @property
    def is_production(self) -> bool:
        return self.ENVIRONMENT.strip().lower() == "production"

    @property
    def api_docs_enabled(self) -> bool:
        if self.ENABLE_API_DOCS is not None:
            return self.ENABLE_API_DOCS
        return not self.is_production


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
