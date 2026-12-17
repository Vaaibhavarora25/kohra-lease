"""Concurrent lease fencing benchmark proving single-winner escalation under 50-way contention."""

from __future__ import annotations

import statistics
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from kohra.lease_store import LeaseConflictError, LocalLeaseStore, build_new_trip


def run_benchmark(workers: int = 50) -> dict[str, float | int]:
    """Spawn N threads racing to escalate or renew the same lease epoch."""
    with tempfile.TemporaryDirectory() as tmp:
        db_path = str(Path(tmp) / "bench.sqlite")
        store = LocalLeaseStore(db_path)
        trip = build_new_trip(
            commuter_name="Bench Commuter",
            corridor_id="nh44-murthal",
            guardian_name="Bench Guardian",
            guardian_contact="+91-9811000000",
            idempotency_key="bench-idem-001",
            lease_ttl_s=45,
            lat=29.0279,
            lon=77.0586,
            battery_pct=10,
            risk_level="EXTREME_BLACKOUT",
            visibility_m=32.0,
        )
        created = store.create_trip(trip)
        trip_id = created["trip_id"]

        barrier = threading.Barrier(workers)
        latencies_ms: list[float] = []
        outcomes: list[str] = []
        lock = threading.Lock()

        def worker(idx: int) -> None:
            barrier.wait()
            t0 = time.perf_counter()
            try:
                if idx % 2 == 0:
                    store.escalate_fenced(
                        trip_id=trip_id,
                        expected_epoch=1,
                        reason=f"worker-{idx}-stall",
                    )
                else:
                    store.renew_lease(
                        trip_id=trip_id,
                        expected_epoch=1,
                        lat=29.03,
                        lon=77.059,
                        battery_pct=10,
                        new_lease_ttl_s=45,
                        risk_level="EXTREME_BLACKOUT",
                        visibility_m=32.0,
                        note=f"worker-{idx}-hb",
                    )
                outcome = "winner"
            except LeaseConflictError:
                outcome = "fenced_conflict"
            dt = (time.perf_counter() - t0) * 1000.0
            with lock:
                latencies_ms.append(dt)
                outcomes.append(outcome)

        with ThreadPoolExecutor(max_workers=workers) as pool:
            list(pool.map(worker, range(workers)))

        winners = outcomes.count("winner")
        conflicts = outcomes.count("fenced_conflict")
        assert winners == 1, f"Expected exactly 1 winner, got {winners}"
        assert conflicts == workers - 1, f"Expected {workers - 1} conflicts, got {conflicts}"

        final_trip = store.get_trip(trip_id)
        p50 = statistics.median(latencies_ms)
        p95 = sorted(latencies_ms)[max(0, int(0.95 * len(latencies_ms)) - 1)]
        result = {
            "workers": workers,
            "winners": winners,
            "conflicts": conflicts,
            "final_status": final_trip["status"],
            "final_epoch": int(final_trip["lease_epoch"]),
            "p50_ms": round(p50, 2),
            "p95_ms": round(p95, 2),
        }
        store.close()
        return result


if __name__ == "__main__":
    summary = run_benchmark(50)
    print(f"Benchmark passed: {summary}")
