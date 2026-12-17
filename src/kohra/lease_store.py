"""Fenced distributed lease persistence backed by DynamoDB (AWS) or SQLite (local)."""

from __future__ import annotations

import json
import sqlite3
import threading
import time
import uuid
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any


class KohraStoreError(Exception):
    """Base exception for lease persistence errors."""


class DuplicateTripError(KohraStoreError):
    """Raised when an idempotency key collides with an already registered trip."""

    def __init__(self, existing_trip_id: str) -> None:
        super().__init__(f"Duplicate idempotency_key mapped to trip {existing_trip_id}")
        self.existing_trip_id = existing_trip_id


class TripNotFoundError(KohraStoreError):
    """Raised when a requested trip_id does not exist."""


class LeaseConflictError(KohraStoreError):
    """Raised when conditional compare-and-swap fails due to epoch or status mismatch."""


def _now_epoch_s() -> int:
    return int(time.time())


def _to_dynamo(value: Any) -> Any:
    """Recursively convert floats to Decimal for boto3 DynamoDB compatibility."""
    if isinstance(value, float):
        return Decimal(str(value))
    if isinstance(value, dict):
        return {k: _to_dynamo(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_to_dynamo(v) for v in value]
    return value


def _from_dynamo(value: Any) -> Any:
    """Recursively convert DynamoDB Decimal numbers back to int/float."""
    if isinstance(value, Decimal):
        return int(value) if value % 1 == 0 else float(value)
    if isinstance(value, dict):
        return {k: _from_dynamo(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_from_dynamo(v) for v in value]
    return value


@dataclass
class TripRecord:
    """Canonical representation of an active or resolved commuter safety lease."""

    trip_id: str
    commuter_name: str
    corridor_id: str
    guardian_name: str
    guardian_contact: str
    idempotency_key: str
    status: str
    lease_epoch: int
    lease_ttl_s: int
    created_at: int
    last_heartbeat_at: int
    expires_at: int
    lat: float
    lon: float
    battery_pct: int
    risk_level: str
    visibility_m: float
    escalation_reason: str = ""
    sfn_execution_arn: str = ""
    polly_key: str = ""
    rescue_brief: dict[str, Any] = field(default_factory=dict)
    events: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "trip_id": self.trip_id,
            "commuter_name": self.commuter_name,
            "corridor_id": self.corridor_id,
            "guardian_name": self.guardian_name,
            "guardian_contact": self.guardian_contact,
            "idempotency_key": self.idempotency_key,
            "status": self.status,
            "lease_epoch": self.lease_epoch,
            "lease_ttl_s": self.lease_ttl_s,
            "created_at": self.created_at,
            "last_heartbeat_at": self.last_heartbeat_at,
            "expires_at": self.expires_at,
            "lat": self.lat,
            "lon": self.lon,
            "battery_pct": self.battery_pct,
            "risk_level": self.risk_level,
            "visibility_m": self.visibility_m,
            "escalation_reason": self.escalation_reason,
            "sfn_execution_arn": self.sfn_execution_arn,
            "polly_key": self.polly_key,
            "rescue_brief": self.rescue_brief,
            "events": self.events,
        }


def build_new_trip(
    commuter_name: str,
    corridor_id: str,
    guardian_name: str,
    guardian_contact: str,
    idempotency_key: str,
    lease_ttl_s: int,
    lat: float,
    lon: float,
    battery_pct: int,
    risk_level: str,
    visibility_m: float,
    now_s: int | None = None,
) -> dict[str, Any]:
    """Create initial dictionary state for a new ACTIVE trip lease."""
    now = now_s if now_s is not None else _now_epoch_s()
    trip_id = f"trp-{uuid.uuid4().hex[:10]}"
    return {
        "trip_id": trip_id,
        "commuter_name": commuter_name,
        "corridor_id": corridor_id,
        "guardian_name": guardian_name,
        "guardian_contact": guardian_contact,
        "idempotency_key": idempotency_key,
        "status": "ACTIVE",
        "lease_epoch": 1,
        "lease_ttl_s": int(lease_ttl_s),
        "created_at": now,
        "last_heartbeat_at": now,
        "expires_at": now + int(lease_ttl_s),
        "lat": float(lat),
        "lon": float(lon),
        "battery_pct": int(battery_pct),
        "risk_level": risk_level,
        "visibility_m": float(visibility_m),
        "escalation_reason": "",
        "sfn_execution_arn": "",
        "polly_key": "",
        "rescue_brief": {},
        "events": [
            {
                "ts": now,
                "epoch": 1,
                "type": "TRIP_STARTED",
                "detail": f"Lease acquired on {corridor_id} ({risk_level}, TTL {lease_ttl_s}s)",
            }
        ],
    }


class LocalLeaseStore:
    """Thread-safe SQLite store enforcing atomic fenced CAS and idempotency."""

    def __init__(self, db_path: str = ":memory:") -> None:
        self._conn = sqlite3.connect(db_path, check_same_thread=False, isolation_level=None)
        self._lock = threading.Lock()
        with self._lock:
            self._conn.execute(
                "CREATE TABLE IF NOT EXISTS trips ("
                "trip_id TEXT PRIMARY KEY, "
                "idempotency_key TEXT UNIQUE NOT NULL, "
                "payload TEXT NOT NULL, "
                "created_at INTEGER NOT NULL)"
            )

    def create_trip(self, trip: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    "SELECT trip_id FROM trips WHERE idempotency_key = ?",
                    (trip["idempotency_key"],),
                ).fetchone()
                if row is not None:
                    self._conn.execute("ROLLBACK")
                    raise DuplicateTripError(str(row[0]))
                self._conn.execute(
                    "INSERT INTO trips (trip_id, idempotency_key, payload, created_at) VALUES (?, ?, ?, ?)",
                    (trip["trip_id"], trip["idempotency_key"], json.dumps(trip), int(trip["created_at"])),
                )
                self._conn.execute("COMMIT")
                return json.loads(json.dumps(trip))
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    def get_trip(self, trip_id: str) -> dict[str, Any]:
        with self._lock:
            row = self._conn.execute(
                "SELECT payload FROM trips WHERE trip_id = ?", (trip_id,)
            ).fetchone()
        if row is None:
            raise TripNotFoundError(f"Trip {trip_id} not found")
        return json.loads(row[0])

    def list_trips(self, limit: int = 20) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT payload FROM trips ORDER BY created_at DESC LIMIT ?", (limit,)
            ).fetchall()
        return [json.loads(r[0]) for r in rows]

    def attach_sfn_arn(self, trip_id: str, sfn_execution_arn: str) -> None:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    "SELECT payload FROM trips WHERE trip_id = ?", (trip_id,)
                ).fetchone()
                if row is None:
                    raise TripNotFoundError(f"Trip {trip_id} not found")
                item = json.loads(row[0])
                item["sfn_execution_arn"] = sfn_execution_arn
                self._conn.execute(
                    "UPDATE trips SET payload = ? WHERE trip_id = ?",
                    (json.dumps(item), trip_id),
                )
                self._conn.execute("COMMIT")
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    def renew_lease(
        self,
        trip_id: str,
        expected_epoch: int,
        lat: float,
        lon: float,
        battery_pct: int,
        new_lease_ttl_s: int,
        risk_level: str,
        visibility_m: float,
        note: str = "",
        now_s: int | None = None,
    ) -> dict[str, Any]:
        now = now_s if now_s is not None else _now_epoch_s()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    "SELECT payload FROM trips WHERE trip_id = ?", (trip_id,)
                ).fetchone()
                if row is None:
                    raise TripNotFoundError(f"Trip {trip_id} not found")
                item = json.loads(row[0])
                if item["status"] != "ACTIVE" or int(item["lease_epoch"]) != int(expected_epoch):
                    raise LeaseConflictError(
                        f"Expected ACTIVE epoch {expected_epoch}, saw {item['status']} epoch {item['lease_epoch']}"
                    )
                next_epoch = int(item["lease_epoch"]) + 1
                item["lease_epoch"] = next_epoch
                item["lease_ttl_s"] = int(new_lease_ttl_s)
                item["last_heartbeat_at"] = now
                item["expires_at"] = now + int(new_lease_ttl_s)
                item["lat"] = float(lat)
                item["lon"] = float(lon)
                item["battery_pct"] = int(battery_pct)
                item["risk_level"] = risk_level
                item["visibility_m"] = float(visibility_m)
                detail = f"Heartbeat #{next_epoch} renewed (battery {battery_pct}%, TTL {new_lease_ttl_s}s)"
                if note:
                    detail = f"{detail} - {note}"
                item["events"].append({"ts": now, "epoch": next_epoch, "type": "LEASE_RENEWED", "detail": detail})
                self._conn.execute(
                    "UPDATE trips SET payload = ? WHERE trip_id = ?",
                    (json.dumps(item), trip_id),
                )
                self._conn.execute("COMMIT")
                return item
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    def escalate_fenced(
        self,
        trip_id: str,
        expected_epoch: int,
        reason: str,
        lat: float | None = None,
        lon: float | None = None,
        battery_pct: int | None = None,
        now_s: int | None = None,
    ) -> dict[str, Any]:
        now = now_s if now_s is not None else _now_epoch_s()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    "SELECT payload FROM trips WHERE trip_id = ?", (trip_id,)
                ).fetchone()
                if row is None:
                    raise TripNotFoundError(f"Trip {trip_id} not found")
                item = json.loads(row[0])
                if item["status"] != "ACTIVE" or int(item["lease_epoch"]) != int(expected_epoch):
                    raise LeaseConflictError(
                        f"Escalation fenced: expected ACTIVE epoch {expected_epoch}, saw {item['status']} epoch {item['lease_epoch']}"
                    )
                item["status"] = "ESCALATED"
                item["escalation_reason"] = reason
                if lat is not None:
                    item["lat"] = float(lat)
                if lon is not None:
                    item["lon"] = float(lon)
                if battery_pct is not None:
                    item["battery_pct"] = int(battery_pct)
                item["events"].append(
                    {
                        "ts": now,
                        "epoch": int(expected_epoch),
                        "type": "ESCALATION_TRIGGERED",
                        "detail": reason,
                    }
                )
                self._conn.execute(
                    "UPDATE trips SET payload = ? WHERE trip_id = ?",
                    (json.dumps(item), trip_id),
                )
                self._conn.execute("COMMIT")
                return item
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    def attach_rescue_artifacts(
        self,
        trip_id: str,
        rescue_brief: dict[str, Any],
        polly_key: str,
    ) -> dict[str, Any]:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    "SELECT payload FROM trips WHERE trip_id = ?", (trip_id,)
                ).fetchone()
                if row is None:
                    raise TripNotFoundError(f"Trip {trip_id} not found")
                item = json.loads(row[0])
                item["rescue_brief"] = rescue_brief
                item["polly_key"] = polly_key
                self._conn.execute(
                    "UPDATE trips SET payload = ? WHERE trip_id = ?",
                    (json.dumps(item), trip_id),
                )
                self._conn.execute("COMMIT")
                return item
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    def mark_safe(self, trip_id: str, now_s: int | None = None) -> dict[str, Any]:
        now = now_s if now_s is not None else _now_epoch_s()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    "SELECT payload FROM trips WHERE trip_id = ?", (trip_id,)
                ).fetchone()
                if row is None:
                    raise TripNotFoundError(f"Trip {trip_id} not found")
                item = json.loads(row[0])
                if item["status"] == "SAFE":
                    self._conn.execute("COMMIT")
                    return item
                item["status"] = "SAFE"
                item["events"].append(
                    {
                        "ts": now,
                        "epoch": int(item["lease_epoch"]),
                        "type": "COMMUTER_SAFE",
                        "detail": "Commuter confirmed safe arrival; lease released.",
                    }
                )
                self._conn.execute(
                    "UPDATE trips SET payload = ? WHERE trip_id = ?",
                    (json.dumps(item), trip_id),
                )
                self._conn.execute("COMMIT")
                return item
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise


class DynamoDBLeaseStore:
    """DynamoDB-backed store using transactional idempotency and conditional fencing."""

    def __init__(self, table_name: str, region_name: str = "ap-southeast-2") -> None:
        import boto3
        from botocore.exceptions import ClientError

        self._ClientError = ClientError
        self._table_name = table_name
        self._dynamodb = boto3.resource("dynamodb", region_name=region_name)
        self._client = boto3.client("dynamodb", region_name=region_name)
        self._table = self._dynamodb.Table(table_name)

    def create_trip(self, trip: dict[str, Any]) -> dict[str, Any]:
        from boto3.dynamodb.types import TypeSerializer

        serializer = TypeSerializer()
        trip_item = _to_dynamo(dict(trip))
        trip_item["pk"] = f"TRIP#{trip['trip_id']}"
        trip_item["sk"] = "META"
        idem_item = {
            "pk": f"IDEMP#{trip['idempotency_key']}",
            "sk": "LOCK",
            "trip_id": trip["trip_id"],
            "created_at": int(trip["created_at"]),
        }
        try:
            self._client.transact_write_items(
                TransactItems=[
                    {
                        "Put": {
                            "TableName": self._table_name,
                            "Item": {k: serializer.serialize(v) for k, v in trip_item.items()},
                            "ConditionExpression": "attribute_not_exists(pk)",
                        }
                    },
                    {
                        "Put": {
                            "TableName": self._table_name,
                            "Item": {k: serializer.serialize(v) for k, v in idem_item.items()},
                            "ConditionExpression": "attribute_not_exists(pk)",
                        }
                    },
                ]
            )
            return trip
        except self._ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code in ("TransactionCanceledException", "ConditionalCheckFailedException"):
                existing = self._table.get_item(
                    Key={"pk": f"IDEMP#{trip['idempotency_key']}", "sk": "LOCK"}
                ).get("Item")
                if existing:
                    raise DuplicateTripError(str(existing["trip_id"])) from exc
                raise LeaseConflictError("Trip creation race conflict") from exc
            raise

    def get_trip(self, trip_id: str) -> dict[str, Any]:
        resp = self._table.get_item(Key={"pk": f"TRIP#{trip_id}", "sk": "META"})
        item = resp.get("Item")
        if not item:
            raise TripNotFoundError(f"Trip {trip_id} not found")
        cleaned = _from_dynamo(item)
        cleaned.pop("pk", None)
        cleaned.pop("sk", None)
        return cleaned

    def list_trips(self, limit: int = 20) -> list[dict[str, Any]]:
        resp = self._table.scan(
            FilterExpression="begins_with(pk, :p) AND sk = :m",
            ExpressionAttributeValues={":p": "TRIP#", ":m": "META"},
        )
        items = [_from_dynamo(x) for x in resp.get("Items", [])]
        for x in items:
            x.pop("pk", None)
            x.pop("sk", None)
        items.sort(key=lambda x: int(x.get("created_at", 0)), reverse=True)
        return items[:limit]

    def attach_sfn_arn(self, trip_id: str, sfn_execution_arn: str) -> None:
        self._table.update_item(
            Key={"pk": f"TRIP#{trip_id}", "sk": "META"},
            UpdateExpression="SET sfn_execution_arn = :arn",
            ConditionExpression="attribute_exists(pk)",
            ExpressionAttributeValues={":arn": sfn_execution_arn},
        )

    def renew_lease(
        self,
        trip_id: str,
        expected_epoch: int,
        lat: float,
        lon: float,
        battery_pct: int,
        new_lease_ttl_s: int,
        risk_level: str,
        visibility_m: float,
        note: str = "",
        now_s: int | None = None,
    ) -> dict[str, Any]:
        now = now_s if now_s is not None else _now_epoch_s()
        next_epoch = int(expected_epoch) + 1
        detail = f"Heartbeat #{next_epoch} renewed (battery {battery_pct}%, TTL {new_lease_ttl_s}s)"
        if note:
            detail = f"{detail} - {note}"
        event = _to_dynamo(
            [{"ts": now, "epoch": next_epoch, "type": "LEASE_RENEWED", "detail": detail}]
        )
        try:
            resp = self._table.update_item(
                Key={"pk": f"TRIP#{trip_id}", "sk": "META"},
                UpdateExpression=(
                    "SET lease_epoch = :ne, lease_ttl_s = :ttl, last_heartbeat_at = :now, "
                    "expires_at = :exp, lat = :lat, lon = :lon, battery_pct = :bat, "
                    "risk_level = :rl, visibility_m = :vis, "
                    "events = list_append(if_not_exists(events, :empty), :ev)"
                ),
                ConditionExpression="#st = :active AND lease_epoch = :ee",
                ExpressionAttributeNames={"#st": "status"},
                ExpressionAttributeValues=_to_dynamo(
                    {
                        ":ne": next_epoch,
                        ":ttl": int(new_lease_ttl_s),
                        ":now": now,
                        ":exp": now + int(new_lease_ttl_s),
                        ":lat": float(lat),
                        ":lon": float(lon),
                        ":bat": int(battery_pct),
                        ":rl": risk_level,
                        ":vis": float(visibility_m),
                        ":ev": event,
                        ":empty": [],
                        ":active": "ACTIVE",
                        ":ee": int(expected_epoch),
                    }
                ),
                ReturnValues="ALL_NEW",
            )
            out = _from_dynamo(resp["Attributes"])
            out.pop("pk", None)
            out.pop("sk", None)
            return out
        except self._ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                raise LeaseConflictError("Fenced renewal failed due to epoch/status mismatch") from exc
            raise

    def escalate_fenced(
        self,
        trip_id: str,
        expected_epoch: int,
        reason: str,
        lat: float | None = None,
        lon: float | None = None,
        battery_pct: int | None = None,
        now_s: int | None = None,
    ) -> dict[str, Any]:
        now = now_s if now_s is not None else _now_epoch_s()
        event = _to_dynamo(
            [
                {
                    "ts": now,
                    "epoch": int(expected_epoch),
                    "type": "ESCALATION_TRIGGERED",
                    "detail": reason,
                }
            ]
        )
        expr = (
            "SET #st = :esc, escalation_reason = :rsn, "
            "events = list_append(if_not_exists(events, :empty), :ev)"
        )
        vals: dict[str, Any] = {
            ":esc": "ESCALATED",
            ":rsn": reason,
            ":ev": event,
            ":empty": [],
            ":active": "ACTIVE",
            ":ee": int(expected_epoch),
        }
        if lat is not None and lon is not None:
            expr += ", lat = :lat, lon = :lon"
            vals[":lat"] = float(lat)
            vals[":lon"] = float(lon)
        if battery_pct is not None:
            expr += ", battery_pct = :bat"
            vals[":bat"] = int(battery_pct)

        try:
            resp = self._table.update_item(
                Key={"pk": f"TRIP#{trip_id}", "sk": "META"},
                UpdateExpression=expr,
                ConditionExpression="#st = :active AND lease_epoch = :ee",
                ExpressionAttributeNames={"#st": "status"},
                ExpressionAttributeValues=_to_dynamo(vals),
                ReturnValues="ALL_NEW",
            )
            out = _from_dynamo(resp["Attributes"])
            out.pop("pk", None)
            out.pop("sk", None)
            return out
        except self._ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                raise LeaseConflictError("Fenced escalation failed due to epoch/status mismatch") from exc
            raise

    def attach_rescue_artifacts(
        self,
        trip_id: str,
        rescue_brief: dict[str, Any],
        polly_key: str,
    ) -> dict[str, Any]:
        resp = self._table.update_item(
            Key={"pk": f"TRIP#{trip_id}", "sk": "META"},
            UpdateExpression="SET rescue_brief = :rb, polly_key = :pk",
            ConditionExpression="attribute_exists(pk)",
            ExpressionAttributeValues=_to_dynamo({"rb": rescue_brief, "pk": polly_key}),
            ReturnValues="ALL_NEW",
        ) if False else self._table.update_item(
            Key={"pk": f"TRIP#{trip_id}", "sk": "META"},
            UpdateExpression="SET rescue_brief = :rb, polly_key = :polly",
            ConditionExpression="attribute_exists(pk)",
            ExpressionAttributeValues=_to_dynamo({":rb": rescue_brief, ":polly": polly_key}),
            ReturnValues="ALL_NEW",
        )
        out = _from_dynamo(resp["Attributes"])
        out.pop("pk", None)
        out.pop("sk", None)
        return out

    def mark_safe(self, trip_id: str, now_s: int | None = None) -> dict[str, Any]:
        now = now_s if now_s is not None else _now_epoch_s()
        current = self.get_trip(trip_id)
        if current["status"] == "SAFE":
            return current
        event = _to_dynamo(
            [
                {
                    "ts": now,
                    "epoch": int(current["lease_epoch"]),
                    "type": "COMMUTER_SAFE",
                    "detail": "Commuter confirmed safe arrival; lease released.",
                }
            ]
        )
        resp = self._table.update_item(
            Key={"pk": f"TRIP#{trip_id}", "sk": "META"},
            UpdateExpression="SET #st = :safe, events = list_append(if_not_exists(events, :empty), :ev)",
            ConditionExpression="attribute_exists(pk)",
            ExpressionAttributeNames={"#st": "status"},
            ExpressionAttributeValues=_to_dynamo(
                {":safe": "SAFE", ":ev": event, ":empty": []}
            ),
            ReturnValues="ALL_NEW",
        )
        out = _from_dynamo(resp["Attributes"])
        out.pop("pk", None)
        out.pop("sk", None)
        return out
