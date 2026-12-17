"""AWS Lambda handlers for HTTP API v2, Step Functions watchdog, and SQS dispatch."""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any

from kohra.aws_services import AwsServiceSuite
from kohra.fog import (
    CORRIDORS,
    fetch_corridor_telemetry,
    list_all_corridors,
    match_safe_toll_zone,
)
from kohra.lease_store import (
    DuplicateTripError,
    DynamoDBLeaseStore,
    LeaseConflictError,
    LocalLeaseStore,
    TripNotFoundError,
    build_new_trip,
)

STATIC_HTML_PATH = Path(__file__).resolve().parent / "static" / "index.html"
_LOCAL_STORE: LocalLeaseStore | None = None


def get_store() -> Any:
    """Return DynamoDBLeaseStore when KOHRA_TABLE is configured, else LocalLeaseStore."""
    global _LOCAL_STORE
    table_name = os.environ.get("KOHRA_TABLE", "")
    if table_name:
        return DynamoDBLeaseStore(
            table_name=table_name,
            region_name=os.environ.get("AWS_REGION", "ap-southeast-2"),
        )
    if _LOCAL_STORE is None:
        _LOCAL_STORE = LocalLeaseStore(os.environ.get("KOHRA_LOCAL_DB", ":memory:"))
    return _LOCAL_STORE


def get_aws_suite() -> AwsServiceSuite:
    """Build AwsServiceSuite configured from Lambda environment variables."""
    return AwsServiceSuite()


def _json_resp(status_code: int, payload: Any) -> dict[str, Any]:
    return {
        "statusCode": status_code,
        "headers": {
            "Content-Type": "application/json; charset=utf-8",
            "Access-Control-Allow-Origin": "*",
            "Access-Control-Allow-Headers": "Content-Type,X-Idempotency-Key",
            "Access-Control-Allow-Methods": "GET,POST,OPTIONS",
        },
        "body": json.dumps(payload),
    }


def _html_resp(status_code: int, html: str) -> dict[str, Any]:
    return {
        "statusCode": status_code,
        "headers": {
            "Content-Type": "text/html; charset=utf-8",
            "Cache-Control": "no-cache",
        },
        "body": html,
    }


def _parse_body(event: dict[str, Any]) -> dict[str, Any]:
    raw = event.get("body") or "{}"
    if event.get("isBase64Encoded"):
        import base64

        raw = base64.b64decode(raw).decode("utf-8")
    if isinstance(raw, dict):
        return raw
    try:
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, dict) else {}
    except json.JSONDecodeError:
        return {}


def _execute_escalation_pipeline(
    store: Any,
    aws_suite: AwsServiceSuite,
    trip: dict[str, Any],
    reason: str,
) -> dict[str, Any]:
    """Generate rescue brief (Bedrock or fallback), Polly MP3, S3 URL, and SQS message."""
    brief = aws_suite.generate_rescue_brief(trip, reason)
    polly_key, polly_url = aws_suite.synthesize_polly_to_s3(
        trip["trip_id"], int(trip["lease_epoch"]), brief["commuter_voice_alert"]
    )
    updated = store.attach_rescue_artifacts(trip["trip_id"], brief, polly_key)
    sqs_msg_id = aws_suite.enqueue_guardian_alert(updated, brief, polly_url)
    updated["polly_audio_url"] = polly_url
    updated["sqs_message_id"] = sqs_msg_id
    return updated


def handle_api_request(
    event: dict[str, Any],
    store: Any | None = None,
    aws_suite: AwsServiceSuite | None = None,
) -> dict[str, Any]:
    """Route API Gateway HTTP API v2 requests cleanly."""
    store = store or get_store()
    aws_suite = aws_suite or get_aws_suite()

    http_ctx = event.get("requestContext", {}).get("http", {})
    method = str(http_ctx.get("method") or event.get("httpMethod") or "GET").upper()
    path = str(event.get("rawPath") or event.get("path") or "/")

    if method == "OPTIONS":
        return _json_resp(204, {})

    if method == "GET" and path == "/":
        html = STATIC_HTML_PATH.read_text(encoding="utf-8") if STATIC_HTML_PATH.exists() else "<h1>Kohra Lease</h1>"
        return _html_resp(200, html)

    if method == "GET" and path == "/api/health":
        return _json_resp(
            200,
            {
                "service": "kohra-lease",
                "status": "ok",
                "region": aws_suite.region_name,
                "store_backend": "dynamodb" if os.environ.get("KOHRA_TABLE") else "local-sqlite",
                "sfn_configured": bool(aws_suite.sfn_arn),
                "polly_voice": "Raveena",
                "bedrock_model_id": aws_suite.bedrock_model_id,
                "corridors_count": len(CORRIDORS),
            },
        )

    if method == "GET" and path == "/api/corridors":
        return _json_resp(200, {"corridors": list_all_corridors()})

    if method == "GET" and path == "/api/trips":
        return _json_resp(200, {"trips": store.list_trips(limit=20)})

    if method == "POST" and path == "/api/trips":
        body = _parse_body(event)
        corridor_id = str(body.get("corridor_id") or "nh44-murthal")
        if corridor_id not in CORRIDORS:
            return _json_resp(400, {"error": "invalid_corridor", "corridor_id": corridor_id})

        commuter_name = str(body.get("commuter_name") or "").strip() or "Aarav Verma"
        guardian_name = str(body.get("guardian_name") or "").strip() or "Meera Verma"
        guardian_contact = str(body.get("guardian_contact") or "").strip() or "+91-9811000000"
        headers = {k.lower(): v for k, v in (event.get("headers") or {}).items()}
        idempotency_key = str(
            body.get("idempotency_key") or headers.get("x-idempotency-key") or ""
        ).strip()
        if not idempotency_key:
            return _json_resp(400, {"error": "idempotency_key_required"})

        simulate_blackout = bool(body.get("simulate_blackout", False))
        assessment = fetch_corridor_telemetry(corridor_id, simulate_blackout=simulate_blackout)
        corridor = CORRIDORS[corridor_id]
        lat = float(body.get("lat", corridor["lat"]))
        lon = float(body.get("lon", corridor["lon"]))
        battery_pct = int(body.get("battery_pct", 24))
        requested_ttl = body.get("lease_ttl_s")
        lease_ttl_s = int(requested_ttl) if requested_ttl else assessment.recommended_lease_ttl_s

        trip = build_new_trip(
            commuter_name=commuter_name,
            corridor_id=corridor_id,
            guardian_name=guardian_name,
            guardian_contact=guardian_contact,
            idempotency_key=idempotency_key,
            lease_ttl_s=lease_ttl_s,
            lat=lat,
            lon=lon,
            battery_pct=battery_pct,
            risk_level=assessment.risk_level,
            visibility_m=assessment.visibility_m,
        )
        try:
            created = store.create_trip(trip)
        except DuplicateTripError as exc:
            return _json_resp(
                409,
                {
                    "error": "duplicate_idempotency_key",
                    "existing_trip_id": exc.existing_trip_id,
                    "message": str(exc),
                },
            )

        sfn_arn = aws_suite.start_watchdog(created["trip_id"], created["lease_ttl_s"])
        if sfn_arn:
            store.attach_sfn_arn(created["trip_id"], sfn_arn)
            created["sfn_execution_arn"] = sfn_arn

        created["fog_telemetry"] = assessment.to_dict()
        return _json_resp(201, created)

    parts = [p for p in path.split("/") if p]
    if len(parts) >= 3 and parts[0] == "api" and parts[1] == "trips":
        trip_id = parts[2]

        if method == "GET" and len(parts) == 3:
            try:
                trip = store.get_trip(trip_id)
            except TripNotFoundError:
                return _json_resp(404, {"error": "trip_not_found", "trip_id": trip_id})
            if trip.get("polly_key"):
                trip["polly_audio_url"] = aws_suite.presign_polly_key(trip["polly_key"])
            if trip.get("sfn_execution_arn"):
                trip["sfn_status"] = aws_suite.describe_watchdog(trip["sfn_execution_arn"])
            return _json_resp(200, trip)

        if method == "POST" and len(parts) == 4 and parts[3] == "heartbeat":
            body = _parse_body(event)
            try:
                current = store.get_trip(trip_id)
            except TripNotFoundError:
                return _json_resp(404, {"error": "trip_not_found", "trip_id": trip_id})

            expected_epoch = int(body.get("expected_epoch", current["lease_epoch"]))
            simulate_blackout = bool(body.get("simulate_blackout", False))
            assessment = fetch_corridor_telemetry(
                current["corridor_id"], simulate_blackout=simulate_blackout
            )
            lat = float(body.get("lat", current["lat"]))
            lon = float(body.get("lon", current["lon"]))
            battery_pct = int(body.get("battery_pct", max(1, int(current["battery_pct"]) - 2)))
            toll_zone = match_safe_toll_zone(lat, lon)
            note = f"Inside safe toll zone: {toll_zone}" if toll_zone else str(body.get("note", ""))

            try:
                updated = store.renew_lease(
                    trip_id=trip_id,
                    expected_epoch=expected_epoch,
                    lat=lat,
                    lon=lon,
                    battery_pct=battery_pct,
                    new_lease_ttl_s=assessment.recommended_lease_ttl_s,
                    risk_level=assessment.risk_level,
                    visibility_m=assessment.visibility_m,
                    note=note,
                )
            except LeaseConflictError as exc:
                return _json_resp(409, {"error": "lease_conflict", "message": str(exc)})

            updated["fog_telemetry"] = assessment.to_dict()
            updated["toll_zone"] = toll_zone
            return _json_resp(200, updated)

        if method == "POST" and len(parts) == 4 and parts[3] == "stall":
            body = _parse_body(event)
            try:
                current = store.get_trip(trip_id)
            except TripNotFoundError:
                return _json_resp(404, {"error": "trip_not_found", "trip_id": trip_id})

            lat = float(body.get("lat", current["lat"]))
            lon = float(body.get("lon", current["lon"]))
            battery_pct = int(body.get("battery_pct", 10))
            force = bool(body.get("force", True))
            reason = str(
                body.get("reason")
                or f"Zero-motion blackout stall ({battery_pct}% battery, visibility {int(current['visibility_m'])}m)"
            )
            toll_zone = match_safe_toll_zone(lat, lon)
            if toll_zone and battery_pct > 5 and not bool(body.get("override_toll_filter", False)):
                return _json_resp(
                    200,
                    {
                        "trip_id": trip_id,
                        "status": current["status"],
                        "toll_suppressed": True,
                        "toll_zone": toll_zone,
                        "message": f"Stall suppressed inside illuminated toll bay ({toll_zone}).",
                    },
                )

            expected_epoch = int(body.get("expected_epoch", current["lease_epoch"]))
            if body.get("simulate_blackout", True):
                current["visibility_m"] = min(float(current["visibility_m"]), 32.0)
                current["risk_level"] = "EXTREME_BLACKOUT"

            try:
                escalated = store.escalate_fenced(
                    trip_id=trip_id,
                    expected_epoch=expected_epoch,
                    reason=reason if force else "Lease stall check",
                    lat=lat,
                    lon=lon,
                    battery_pct=battery_pct,
                )
            except LeaseConflictError as exc:
                return _json_resp(409, {"error": "lease_conflict", "message": str(exc)})

            if body.get("simulate_blackout", True):
                escalated["visibility_m"] = 32.0
                escalated["risk_level"] = "EXTREME_BLACKOUT"

            enriched = _execute_escalation_pipeline(store, aws_suite, escalated, reason)
            return _json_resp(200, enriched)

        if method == "POST" and len(parts) == 4 and parts[3] == "safe":
            try:
                updated = store.mark_safe(trip_id)
            except TripNotFoundError:
                return _json_resp(404, {"error": "trip_not_found", "trip_id": trip_id})
            if updated.get("sfn_execution_arn"):
                aws_suite.stop_watchdog(updated["sfn_execution_arn"])
            return _json_resp(200, updated)

    return _json_resp(404, {"error": "route_not_found", "method": method, "path": path})


def api_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    """AWS Lambda entrypoint for API Gateway HTTP API v2."""
    return handle_api_request(event)


def handle_watchdog_check(
    event: dict[str, Any],
    store: Any | None = None,
    now_s: int | None = None,
) -> dict[str, Any]:
    """Step Functions Wait-loop check evaluating whether trip lease has expired."""
    store = store or get_store()
    trip_id = str(event.get("trip_id", ""))
    now = now_s if now_s is not None else int(time.time())
    try:
        trip = store.get_trip(trip_id)
    except TripNotFoundError:
        return {"trip_id": trip_id, "status": "MISSING", "expired": False, "continue_watch": False}

    status = str(trip["status"])
    if status != "ACTIVE":
        return {
            "trip_id": trip_id,
            "status": status,
            "lease_epoch": int(trip["lease_epoch"]),
            "expired": False,
            "continue_watch": False,
        }

    remaining = int(trip["expires_at"]) - now
    if remaining <= 0:
        return {
            "trip_id": trip_id,
            "status": status,
            "lease_epoch": int(trip["lease_epoch"]),
            "expired": True,
            "continue_watch": False,
        }

    return {
        "trip_id": trip_id,
        "status": status,
        "lease_epoch": int(trip["lease_epoch"]),
        "expired": False,
        "continue_watch": True,
        "wait_seconds": max(5, min(remaining + 2, 180)),
    }


def watchdog_check_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    """AWS Lambda entrypoint for Step Functions lease expiry inspection."""
    return handle_watchdog_check(event)


def handle_watchdog_escalate(
    event: dict[str, Any],
    store: Any | None = None,
    aws_suite: AwsServiceSuite | None = None,
) -> dict[str, Any]:
    """Step Functions fenced escalation handler invoked on expired lease."""
    store = store or get_store()
    aws_suite = aws_suite or get_aws_suite()
    trip_id = str(event.get("trip_id", ""))
    expected_epoch = int(event.get("lease_epoch", 1))
    reason = "Dead-man lease TTL expired with missed commuter heartbeat"
    try:
        trip = store.escalate_fenced(
            trip_id=trip_id,
            expected_epoch=expected_epoch,
            reason=reason,
        )
    except (LeaseConflictError, TripNotFoundError) as exc:
        return {"trip_id": trip_id, "escalated": False, "reason": str(exc)}

    enriched = _execute_escalation_pipeline(store, aws_suite, trip, reason)
    return {
        "trip_id": trip_id,
        "escalated": True,
        "polly_key": enriched.get("polly_key", ""),
        "sqs_message_id": enriched.get("sqs_message_id", ""),
    }


def watchdog_escalate_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    """AWS Lambda entrypoint for Step Functions escalation."""
    return handle_watchdog_escalate(event)


def sqs_consumer_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    """Process guardian emergency alert packets from SQS with partial batch safety."""
    failures: list[dict[str, str]] = []
    processed = 0
    for record in event.get("Records", []):
        msg_id = str(record.get("messageId", "unknown"))
        try:
            payload = json.loads(record.get("body", "{}"))
            print(
                json.dumps(
                    {
                        "event": "KOHRA_GUARDIAN_DISPATCHED",
                        "message_id": msg_id,
                        "trip_id": payload.get("trip_id"),
                        "guardian": payload.get("guardian_name"),
                        "corridor": payload.get("corridor_id"),
                        "urgency": payload.get("rescue_brief", {}).get("urgency", "HIGH"),
                    }
                )
            )
            processed += 1
        except Exception:
            failures.append({"itemIdentifier": msg_id})
    return {"processed": processed, "batchItemFailures": failures}
