"""Unit tests for Kohra Lease fog telemetry and fenced lease persistence."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from kohra.fog import (
    CORRIDORS,
    classify_fog_risk,
    fetch_corridor_telemetry,
    match_safe_toll_zone,
)
from kohra.lease_store import (
    DuplicateTripError,
    LeaseConflictError,
    LocalLeaseStore,
    build_new_trip,
)


def test_fog_classifier_adaptive_ttl() -> None:
    blackout = classify_fog_risk("nh44-murthal", 6.2, 5.8, 97.0, 32.0, 3.2)
    assert blackout.risk_level == "EXTREME_BLACKOUT"
    assert blackout.recommended_lease_ttl_s == 45

    dense = classify_fog_risk("yamuna-exp", 9.0, 7.8, 90.0, 160.0, 5.0)
    assert dense.risk_level == "DENSE_FOG"
    assert dense.recommended_lease_ttl_s == 60

    clear = classify_fog_risk("nh48-gurugram", 18.0, 8.0, 52.0, 4500.0, 14.0)
    assert clear.risk_level == "CLEAR"
    assert clear.recommended_lease_ttl_s == 180


def test_simulated_blackout_and_toll_geofence() -> None:
    telemetry = fetch_corridor_telemetry("nh44-murthal", simulate_blackout=True)
    assert telemetry.risk_level == "EXTREME_BLACKOUT"
    assert telemetry.visibility_m == 32.0
    assert match_safe_toll_zone(29.0620, 77.0620) == "Murthal Toll Plaza"
    assert match_safe_toll_zone(29.0279, 77.0586) is None
    assert len(CORRIDORS) == 4


def test_local_store_idempotency_and_fencing() -> None:
    store = LocalLeaseStore()
    trip = build_new_trip(
        commuter_name="Aarav Sharma",
        corridor_id="nh44-murthal",
        guardian_name="Meera Sharma",
        guardian_contact="+91-9811000000",
        idempotency_key="idem-test-001",
        lease_ttl_s=60,
        lat=29.0279,
        lon=77.0586,
        battery_pct=18,
        risk_level="DENSE_FOG",
        visibility_m=120.0,
        now_s=1000,
    )
    created = store.create_trip(trip)
    assert created["lease_epoch"] == 1

    with pytest.raises(DuplicateTripError) as exc_info:
        store.create_trip(trip)
    assert exc_info.value.existing_trip_id == created["trip_id"]

    renewed = store.renew_lease(
        trip_id=created["trip_id"],
        expected_epoch=1,
        lat=29.035,
        lon=77.059,
        battery_pct=14,
        new_lease_ttl_s=45,
        risk_level="EXTREME_BLACKOUT",
        visibility_m=32.0,
        now_s=1030,
    )
    assert renewed["lease_epoch"] == 2
    assert renewed["expires_at"] == 1075

    # Stale epoch 1 escalation must be fenced
    with pytest.raises(LeaseConflictError):
        store.escalate_fenced(created["trip_id"], expected_epoch=1, reason="stale timeout", now_s=1061)

    # Current epoch 2 wins once
    escalated = store.escalate_fenced(
        created["trip_id"], expected_epoch=2, reason="Zero-motion blackout stall", now_s=1080
    )
    assert escalated["status"] == "ESCALATED"

    # Second concurrent escalation at epoch 2 loses cleanly
    with pytest.raises(LeaseConflictError):
        store.escalate_fenced(created["trip_id"], expected_epoch=2, reason="duplicate", now_s=1081)

    # Late renewal after escalation is rejected
    with pytest.raises(LeaseConflictError):
        store.renew_lease(
            trip_id=created["trip_id"],
            expected_epoch=2,
            lat=29.036,
            lon=77.059,
            battery_pct=12,
            new_lease_ttl_s=45,
            risk_level="EXTREME_BLACKOUT",
            visibility_m=32.0,
            now_s=1082,
        )

    safe = store.mark_safe(created["trip_id"], now_s=1200)
    assert safe["status"] == "SAFE"
