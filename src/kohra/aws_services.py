"""AWS service integrations: Polly Raveena MP3, Bedrock triage, SQS dispatch, Step Functions."""

from __future__ import annotations

import json
import os
import re
from typing import Any

from kohra.fog import CORRIDORS

DEFAULT_BEDROCK_MODEL_ID = "apac.amazon.nova-lite-v1:0"


def _extract_json_block(raw_text: str) -> dict[str, Any]:
    match = re.search(r"\{.*\}", raw_text, flags=re.DOTALL)
    if not match:
        raise ValueError("No JSON object found in model output")
    return json.loads(match.group(0))


def build_deterministic_rescue_brief(
    trip: dict[str, Any], reason: str, triage_detail: str = ""
) -> dict[str, Any]:
    """Produce a grounded emergency brief without hallucination when Bedrock is unavailable."""
    corridor = CORRIDORS.get(trip["corridor_id"], {})
    safe_bay = corridor.get("nearest_dhaba", "Nearest illuminated highway toll bay")
    helpline = corridor.get("emergency_helpline", "112 / 1033")
    vis = float(trip.get("visibility_m", 0.0))
    bat = int(trip.get("battery_pct", 0))
    voice_text = (
        f"Kohra alert for {trip['commuter_name']}. "
        f"Visibility on {corridor.get('short_label', trip['corridor_id'])} is {int(vis)} meters. "
        f"Turn hazard blinkers on, move off the fast lane toward {safe_bay}, "
        f"and switch your phone to low-power mode at {bat} percent battery."
    )
    return {
        "urgency": "CRITICAL" if bat <= 12 or vis <= 50 else "HIGH",
        "triage_source": "deterministic-fallback",
        "triage_detail": triage_detail or "Deterministic highway safety triage engine",
        "summary": (
            f"{trip['commuter_name']} stalled on {corridor.get('name', trip['corridor_id'])} "
            f"at {trip['lat']:.4f}, {trip['lon']:.4f} with {bat}% battery and {int(vis)}m visibility. "
            f"Reason: {reason}."
        ),
        "guardian_action": (
            f"Call {trip['commuter_name']} immediately; if unreachable within 2 minutes, "
            f"share GPS ({trip['lat']:.5f}, {trip['lon']:.5f}) with {helpline}."
        ),
        "commuter_voice_alert": voice_text,
        "nearest_safe_bay": safe_bay,
        "helpline": helpline,
    }


class AwsServiceSuite:
    """Facade wrapping Polly, S3 presigned URLs, Bedrock, SQS, and Step Functions."""

    def __init__(
        self,
        region_name: str | None = None,
        bucket_name: str | None = None,
        queue_url: str | None = None,
        sfn_arn: str | None = None,
        bedrock_model_id: str | None = None,
    ) -> None:
        self.region_name = region_name or os.environ.get("AWS_REGION", "ap-southeast-2")
        self.bucket_name = bucket_name if bucket_name is not None else os.environ.get("KOHRA_BUCKET", "")
        self.queue_url = queue_url if queue_url is not None else os.environ.get("KOHRA_QUEUE_URL", "")
        self.sfn_arn = sfn_arn if sfn_arn is not None else os.environ.get("KOHRA_SFN_ARN", "")
        self.bedrock_model_id = bedrock_model_id or os.environ.get(
            "BEDROCK_MODEL_ID", DEFAULT_BEDROCK_MODEL_ID
        )
        self._clients: dict[str, Any] = {}

    def _client(self, service: str) -> Any:
        if service not in self._clients:
            import boto3

            self._clients[service] = boto3.client(service, region_name=self.region_name)
        return self._clients[service]

    def generate_rescue_brief(self, trip: dict[str, Any], reason: str) -> dict[str, Any]:
        """Request structured JSON rescue triage from Bedrock, falling back deterministically."""
        corridor = CORRIDORS.get(trip["corridor_id"], {})
        prompt = (
            "You are Kohra Lease emergency highway triage for North India winter fog. "
            "Return ONLY valid JSON with keys: urgency, summary, guardian_action, "
            "commuter_voice_alert, nearest_safe_bay, helpline. Keep commuter_voice_alert under 35 words.\n"
            f"Data: commuter={trip['commuter_name']}, corridor={corridor.get('name', trip['corridor_id'])}, "
            f"lat={trip['lat']}, lon={trip['lon']}, battery_pct={trip['battery_pct']}, "
            f"visibility_m={trip['visibility_m']}, risk={trip['risk_level']}, reason={reason}, "
            f"safe_bay={corridor.get('nearest_dhaba', 'Toll bay')}, helpline={corridor.get('emergency_helpline', '1033')}."
        )
        try:
            rt = self._client("bedrock-runtime")
            resp = rt.converse(
                modelId=self.bedrock_model_id,
                messages=[{"role": "user", "content": [{"text": prompt}]}],
                inferenceConfig={"maxTokens": 320, "temperature": 0.1},
            )
            raw_text = resp["output"]["message"]["content"][0]["text"]
            parsed = _extract_json_block(raw_text)
            required = {"urgency", "summary", "guardian_action", "commuter_voice_alert"}
            if not required.issubset(parsed.keys()):
                raise ValueError("Missing required keys in Bedrock response")
            parsed["triage_source"] = "bedrock"
            parsed["triage_detail"] = f"Live Bedrock converse ({self.bedrock_model_id})"
            parsed.setdefault("nearest_safe_bay", corridor.get("nearest_dhaba", "Nearest toll bay"))
            parsed.setdefault("helpline", corridor.get("emergency_helpline", "1033 (NHAI)"))
            return parsed
        except Exception as exc:
            err_msg = f"{type(exc).__name__}: {str(exc)[:140]}"
            return build_deterministic_rescue_brief(trip, reason, triage_detail=err_msg)

    def synthesize_polly_to_s3(
        self, trip_id: str, lease_epoch: int, voice_text: str
    ) -> tuple[str, str]:
        """Synthesize Raveena en-IN MP3 via Polly, upload to S3, and return (key, presigned_url)."""
        if not self.bucket_name:
            return ("", "")
        polly = self._client("polly")
        s3 = self._client("s3")
        speech = polly.synthesize_speech(
            Text=voice_text,
            OutputFormat="mp3",
            VoiceId="Raveena",
            Engine="standard",
        )
        audio_bytes = speech["AudioStream"].read()
        key = f"polly/{trip_id}/epoch-{lease_epoch}.mp3"
        s3.put_object(
            Bucket=self.bucket_name,
            Key=key,
            Body=audio_bytes,
            ContentType="audio/mpeg",
        )
        url = s3.generate_presigned_url(
            "get_object",
            Params={"Bucket": self.bucket_name, "Key": key},
            ExpiresIn=3600,
        )
        return (key, url)

    def presign_polly_key(self, key: str) -> str:
        """Generate a fresh presigned GET URL for an existing S3 Polly MP3 object."""
        if not self.bucket_name or not key:
            return ""
        s3 = self._client("s3")
        return str(
            s3.generate_presigned_url(
                "get_object",
                Params={"Bucket": self.bucket_name, "Key": key},
                ExpiresIn=3600,
            )
        )

    def enqueue_guardian_alert(
        self, trip: dict[str, Any], rescue_brief: dict[str, Any], polly_url: str
    ) -> str:
        """Enqueue guardian escalation packet into SQS and return MessageId."""
        if not self.queue_url:
            return "local-sqs-skipped"
        sqs = self._client("sqs")
        payload = {
            "trip_id": trip["trip_id"],
            "commuter_name": trip["commuter_name"],
            "guardian_name": trip["guardian_name"],
            "guardian_contact": trip["guardian_contact"],
            "corridor_id": trip["corridor_id"],
            "lat": trip["lat"],
            "lon": trip["lon"],
            "battery_pct": trip["battery_pct"],
            "lease_epoch": trip["lease_epoch"],
            "rescue_brief": rescue_brief,
            "polly_audio_url": polly_url,
        }
        resp = sqs.send_message(QueueUrl=self.queue_url, MessageBody=json.dumps(payload))
        return str(resp.get("MessageId", ""))

    def start_watchdog(self, trip_id: str, wait_seconds: int) -> str:
        """Start KohraLeaseWatchdog Step Functions execution and return executionArn."""
        if not self.sfn_arn:
            return ""
        sfn = self._client("stepfunctions")
        wait_clamped = max(10, min(int(wait_seconds), 300))
        resp = sfn.start_execution(
            stateMachineArn=self.sfn_arn,
            name=f"{trip_id}-watchdog",
            input=json.dumps({"trip_id": trip_id, "wait_seconds": wait_clamped}),
        )
        return str(resp["executionArn"])

    def stop_watchdog(self, execution_arn: str, cause: str = "Commuter checked in SAFE") -> None:
        """Best-effort stop of Step Functions watchdog once trip ends safely."""
        if not execution_arn:
            return
        try:
            sfn = self._client("stepfunctions")
            sfn.stop_execution(executionArn=execution_arn, error="CommuterSafe", cause=cause[:250])
        except Exception:
            pass

    def describe_watchdog(self, execution_arn: str) -> dict[str, Any]:
        """Return compact Step Functions execution status for live UI inspection."""
        if not execution_arn:
            return {}
        try:
            sfn = self._client("stepfunctions")
            desc = sfn.describe_execution(executionArn=execution_arn)
            return {
                "execution_arn": execution_arn,
                "status": desc.get("status", "UNKNOWN"),
                "start_date": desc["startDate"].isoformat() if desc.get("startDate") else "",
                "stop_date": desc["stopDate"].isoformat() if desc.get("stopDate") else "",
            }
        except Exception as exc:
            return {"execution_arn": execution_arn, "status": "UNAVAILABLE", "error": str(exc)[:100]}
