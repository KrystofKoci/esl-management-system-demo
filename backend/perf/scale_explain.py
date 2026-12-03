"""8A-SCALE-1F (sekce 2.4): EXPLAIN (ANALYZE, BUFFERS) výběru dispatcheru nad běžící frontou stacku esl-scale.

    python -m perf.scale_explain          # spouští scripts/perf/scale.sh během S1 -> explain-s1.txt

Jen čte: příkazy jsou přesně ty, které používá app/services/hardware_dispatcher.py (skupiny, řady prodejen za kurzorem,
kandidáti); kandidátní dotaz zamyká řádky jen do konce své transakce, která se vrací (ROLLBACK).
"""
import math
import sys
import uuid
from datetime import datetime, timezone

from sqlalchemy import text

from perf import scale_guard


def main() -> int:
    scale_guard.enforce()
    from app.core.config import settings
    from app.db.session import SessionLocal
    from app.hardware.dispatch import PRIORITIES
    from app.services import hardware_dispatcher as d
    db = SessionLocal()
    scale_guard.enforce(db)
    now = datetime.now(timezone.utc)
    waiting = db.execute(text(
        "SELECT status, count(*) FROM hardware_operations WHERE status IN ('QUEUED','RETRY_WAIT','VERIFY_REQUIRED','ACCEPTED',"
        "'WAITING_CONNECTIVITY','DISPATCHING','SUBMITTED') GROUP BY 1 ORDER BY 1")).all()
    group = db.execute(d._GROUPS).scalar()
    print(f"čas {now.isoformat()}  operace podle stavu: {dict(waiting)}  skupina {group}")
    if group is None:
        print("žádná čekající práce — není co vysvětlovat")
        return 0
    cursor = db.execute(text("SELECT store_cursor FROM hardware_dispatch_cursors WHERE group_id = :g"), {"g": group}).scalar()
    free = settings.HW_DISPATCH_PROVIDER_LIMIT
    wanted = d._LANES_PER_STORE * math.ceil(free / settings.HW_DISPATCH_STORE_ROUND) + d._LANE_MARGIN
    lane_params = {"g": group, "skip_stores": [], "skip_lanes": [], "after": cursor or uuid.UUID(int=0), "low": uuid.UUID(int=0),
                   "high": uuid.UUID(int=2 ** 128 - 1), "limit": wanted}

    def explain(title: str, statement, params: dict) -> None:
        print(f"\n=== {title} ===")
        # Typy parametrů (pole UUID / smallint / boolean) se přebírají z původního příkazu.
        typed = [bind for bind in statement._bindparams.values() if bind.key in params]
        for row in db.execute(text("EXPLAIN (ANALYZE, BUFFERS) " + str(statement)).bindparams(*typed), params):
            print(row[0])

    explain("skupiny rozpočtu s čekající prací (_GROUPS)", d._GROUPS, {})
    explain(f"řady prodejen za kurzorem (_LANES), limit {wanted} pro {free} volných slotů", d._LANES, lane_params)
    lanes = [(row.lane, row.priority) for row in db.execute(d._LANES, lane_params)][:wanted]
    probes = [(lane, priority, verify) for lane, priority in lanes for verify in (False, True)]
    explain(f"kandidáti {len(lanes)} dvojic (řada, priorita) × 2 druhy kroku (_CANDIDATES)", d._CANDIDATES, {
        "lanes": [p[0] for p in probes], "priorities": [p[1] for p in probes], "verifies": [p[2] for p in probes],
        "now": now, "k": 3, "g": group, "busy_devices": []})
    db.rollback()
    return 0


if __name__ == "__main__":
    sys.exit(main())
