"""8A-SCALE-1 (upřesnění): přímý pokus se simulátorem — může zpětné čtení vrátit starý obraz BEZ záměrné chyby?

    python -m perf.scale_readback_race [--rounds 20000] [--readers 1]

Jedno pokusné virtuální zařízení (mimo data testu, na konci se odstraní): hlavní vlákno opakuje „zapiš nový obraz →
hned přečti stav“ (totéž co aplikace po přijatém odeslání), druhé vlákno mezitím opakuje čerstvé čtení stavu (totéž
co poll). Simulátor mění stav zařízení jako GET → úprava → SET celého záznamu; čerstvé čtení záznam také zapisuje.
Počítá se, kolikrát čtení po zápisu vrátilo jiný obraz než právě zapsaný, s čtenářem a bez něj. Příznak
`readback_mismatch` je po celou dobu vypnutý, takže každý nesouhlas je přepsaný / nedokončený zápis, ne záměrná chyba.
"""
import argparse
import base64
import hashlib
import json
import sys
import threading
import time

from perf import scale_guard

HARDWARE_ID = "SCALE-RACE-PROBE-1"


def run(sim, rounds: int, readers: int) -> dict:
    stop = threading.Event()
    reads = [0]

    def reader():
        while not stop.is_set():
            sim.refresh_status(HARDWARE_ID)
            reads[0] += 1

    threads = [threading.Thread(target=reader, daemon=True) for _ in range(readers)]
    for thread in threads:
        thread.start()
    mismatches, flagged, started = 0, 0, time.perf_counter()
    for index in range(rounds):
        image = f"scale-race-{readers}-{index}".encode("ascii")
        sim.update_display(HARDWARE_ID, image, "PNG", float(index))
        shown = sim.get_virtual_display(HARDWARE_ID) or {}
        if shown.get("confirmed_checksum") != hashlib.sha256(image).hexdigest():   # 8A-SCALE-1G: checksum místo obrazu
            mismatches += 1
            flagged += bool(shown.get("readback_mismatch"))
    stop.set()
    for thread in threads:
        thread.join(timeout=5)
    return {"concurrent_fresh_readers": readers, "rounds": rounds, "reads_by_readers": reads[0],
            "readback_differs_from_written": mismatches, "of_which_with_fault_flag": flagged,
            "per_million_writes": round(mismatches / rounds * 1_000_000), "seconds": round(time.perf_counter() - started, 1)}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=20000)
    parser.add_argument("--readers", type=int, default=1)
    parser.add_argument("--out", default=None)
    args = parser.parse_args(argv)
    scale_guard.enforce()
    from app.adapters.esl.registry import get_adapter
    sim = get_adapter("simulator")
    sim.connect(HARDWARE_ID, {})
    try:
        out = {"hardware_id": HARDWARE_ID, "without_reader": run(sim, args.rounds, 0), "with_reader": run(sim, args.rounds, args.readers)}
    finally:
        sim.disconnect(HARDWARE_ID)
    print("[scale] readback-race: " + json.dumps(out, ensure_ascii=False))
    if args.out:
        with open(args.out, "w", encoding="utf-8") as handle:
            json.dump(out, handle, indent=1, ensure_ascii=False)
    return 0


if __name__ == "__main__":
    sys.exit(main())
