"""Handler, watchdog, toll-filter, and SQS consumer tests for Kohra Lease."""

from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from kohra.aws_services import AwsServiceSuite, build_deterministic_rescue_brief
from kohra.handlers import (
    handle_api_request,
    handle_watchdog_check,
    handle_watchdog_escalate,
    sqs_consumer_handler,
)
from kohra.lease_store import LocalLeaseStore


class FakeAwsSuite(AwsServiceSuite):
    """In-memory mock of Polly, S3, Bedrock, SQS, and Step Functions."""

    def __init__(self) -> None:
        super().__init__(
            region_name="ap-southeast-2",
            bucket_name="fake-bucket",
            queue_url="https://sqs.ap-southeast-2.amazonaws.com/000/fake-q",
            sfn_arn="arn:aws:states:ap-southeast-2:000:stateMachine:fake",
        )
        self.stopped_arns: list[str] = []

    def generate_rescue_brief(self, trip: dict, reason: str) -> dict:
        brief = build_deterministic_rescue_brief(trip, reason, triage_detail="mock-triage")
        return brief

    def synthesize_polly_to_s3(self, trip_id: str, lease_epoch: int, voice_text: str) -> tuple[str, str]:
        key = f"polly/{trip_id}/epoch-{lease_epoch}.mp3"
        return key, f"https://example.invalid/{key}"

    def presign_polly_key(self, key: str) -> str:
        return f"https://example.invalid/{key}"

    def enqueue_guardian_alert(self, trip: dict, rescue_brief: dict, polly_url: str) -> str:
        return "msg-mock-001"

    def start_watchdog(self, trip_id: str, wait_seconds: int) -> str:
        return f"arn:aws:states:ap-southeast-2:000:execution:fake:{trip_id}-watchdog"

    def stop_watchdog(self, execution_arn: str, cause: str = "") -> None:
        self.stopped_arns.append(execution_arn)

    def describe_watchdog(self, execution_arn: str) -> dict:
        return {"execution_arn": execution_arn, "status": "RUNNING"}


def _ev(method: str, path: str, body: dict | None = None) -> dict:
    return {
        "rawPath": path,
        "requestContext": {"http": {"method": method}},
        "body": json.dumps(body) if body is not None else None,
        "headers": {},
    }


def test_full_api_lifecycle_and_toll_filter() -> None:
    store = LocalLeaseStore()
    suite = FakeAwsSuite()

    home = handle_api_request(_ev("GET", "/"), store=store, aws_suite=suite)
    assert home["statusCode"] == 200
    assert "Kohra Lease" in home["body"] or "KOHRA LEASE" in home["body"]
    assert "/api/trips" in home["body"]

    health = handle_api_request(_ev("GET", "/api/health"), store=store, aws_suite=suite)
    assert health["statusCode"] == 200
    assert json.loads(health["body"])["polly_voice"] == "Raveena"

    created = handle_api_request(
        _ev(
            "POST",
            "/api/trips",
            {
                "commuter_name": "Rohan Kapoor",
                "corridor_id": "nh44-murthal",
                "guardian_name": "Ananya Kapoor",
                "guardian_contact": "+91-9810000001",
                "idempotency_key": "idem-api-1",
                "battery_pct": 16,
                "simulate_blackout": True,
            },
        ),
        store=store,
        aws_suite=suite,
    )
    assert created["statusCode"] == 201
    trip = json.loads(created["body"])
    trip_id = trip["trip_id"]
    assert trip["risk_level"] == "EXTREME_BLACKOUT"
    assert trip["lease_ttl_s"] == 45

    dup = handle_api_request(
        _ev(
            "POST",
            "/api/trips",
            {
                "commuter_name": "Rohan Kapoor",
                "corridor_id": "nh44-murthal",
                "idempotency_key": "idem-api-1",
            },
        ),
        store=store,
        aws_suite=suite,
    )
    assert dup["statusCode"] == 409

    # Toll plaza stall suppression at 20% battery inside Murthal Toll Plaza
    suppressed = handle_api_request(
        _ev(
            "POST",
            f"/api/trips/{trip_id}/stall",
            {"lat": 29.0620, "lon": 77.0620, "battery_pct": 20},
        ),
        store=store,
        aws_suite=suite,
    )
    assert suppressed["statusCode"] == 200
    assert json.loads(suppressed["body"])["toll_suppressed"] is True

    # Heartbeat advances epoch from 1 -> 2
    hb = handle_api_request(
        _ev(
            "POST",
            f"/api/trips/{trip_id}/heartbeat",
            {"expected_epoch": 1, "battery_pct": 11, "simulate_blackout": True},
        ),
        store=store,
        aws_suite=suite,
    )
    assert hb["statusCode"] == 200
    assert json.loads(hb["body"])["lease_epoch"] == 2

    # Stale epoch 1 heartbeat rejected
    stale = handle_api_request(
        _ev("POST", f"/api/trips/{trip_id}/heartbeat", {"expected_epoch": 1}),
        store=store,
        aws_suite=suite,
    )
    assert stale["statusCode"] == 409

    # Real stall outside toll bay triggers escalation + Polly + SQS
    stalled = handle_api_request(
        _ev(
            "POST",
            f"/api/trips/{trip_id}/stall",
            {"lat": 29.0279, "lon": 77.0586, "battery_pct": 10, "expected_epoch": 2},
        ),
        store=store,
        aws_suite=suite,
    )
    assert stalled["statusCode"] == 200
    stalled_body = json.loads(stalled["body"])
    assert stalled_body["status"] == "ESCALATED"
    assert stalled_body["sqs_message_id"] == "msg-mock-001"
    assert stalled_body["polly_audio_url"].endswith(".mp3")

    # Watchdog cannot double-escalate already escalated lease
    w_check = handle_watchdog_check({"trip_id": trip_id}, store=store)
    assert w_check["continue_watch"] is False
    w_esc = handle_watchdog_escalate({"trip_id": trip_id, "lease_epoch": 2}, store=store, aws_suite=suite)
    assert w_esc["escalated"] is False

    safe = handle_api_request(_ev("POST", f"/api/trips/{trip_id}/safe"), store=store, aws_suite=suite)
    assert safe["statusCode"] == 200
    assert json.loads(safe["body"])["status"] == "SAFE"
    assert len(suite.stopped_arns) == 1


def test_watchdog_expiry_and_sqs_consumer() -> None:
    store = LocalLeaseStore()
    suite = FakeAwsSuite()
    created = handle_api_request(
        _ev(
            "POST",
            "/api/trips",
            {
                "commuter_name": "Kabir Singh",
                "corridor_id": "yamuna-exp",
                "idempotency_key": "idem-watch-1",
                "lease_ttl_s": 30,
                "simulate_blackout": True,
            },
        ),
        store=store,
        aws_suite=suite,
    )
    trip = json.loads(created["body"])
    w_future = handle_watchdog_check(
        {"trip_id": trip["trip_id"]}, store=store, now_s=trip["expires_at"] + 5
    )
    assert w_future["expired"] is True

    w_esc = handle_watchdog_escalate(
        {"trip_id": trip["trip_id"], "lease_epoch": 1}, store=store, aws_suite=suite
    )
    assert w_esc["escalated"] is True

    sqs_res = sqs_consumer_handler(
        {
            "Records": [
                {"messageId": "m1", "body": json.dumps({"trip_id": trip["trip_id"], "guardian_name": "G1"})},
                {"messageId": "m2", "body": "not-json"},
            ]
        },
        None,
    )
    assert sqs_res["processed"] == 1
    assert sqs_res["batchItemFailures"] == [{"itemIdentifier": "m2"}]
