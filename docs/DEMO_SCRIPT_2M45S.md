# Kohra Lease - 2m45s Demo Recording Guide

Total target duration: 2 minutes 45 seconds (fits under the 3-minute AWS Bharat Builds Tour limit).

## 0:00 - 0:25 | The Problem & Architecture Hook
- Show the live public URL in browser (`https://<api-id>.execute-api.ap-southeast-2.amazonaws.com`).
- Explain the winter North India highway scenario: radiation fog drops NH-44 / Yamuna Expressway visibility under 35 meters while cold drains commuter phone batteries under 10%. Continuous GPS apps die or flood toll booths with false alarms.
- State the solution: **Kohra Lease**, an adaptive dead-man switch backed by fenced DynamoDB leases, Step Functions Wait/Check watchdogs, Amazon Polly (`Raveena` en-IN) spoken hazard alerts, and SQS guardian dispatch.

## 0:25 - 1:05 | Live Corridor Telemetry & Fenced Lease Acquisition
- Switch across the 4 NCR highway corridors (`NH-44 Murthal`, `Yamuna Exp`, `NH-48 Manesar`, `DME Hapur`) on the Leaflet dark map.
- Point out live Dew-Point Depression and Open-Meteo visibility metrics dynamically adjusting the dead-man lease TTL (`45s` blackout vs `60s` dense fog vs `180s` clear).
- Click **Start Lease** (note unique `idempotency_key` preventing double trip creation on flaky 2G retries). Show the live epoch `#1` countdown timer ticking and Step Functions execution ARN appearing in the Guardian panel.

## 1:05 - 1:40 | Voice Check-In & Toll-Plaza False-Alarm Suppression
- Click **Renew Heartbeat** (or use **Voice Check-In** and speak "All ok") to advance the DynamoDB fence token from epoch `1` to epoch `2`.
- Click **Test Toll Bay Queue**: show how stopping at `29.0620, 77.0620` inside the Murthal Toll Plaza geofence at 20% battery is suppressed (`toll_suppressed: true`) so highway queuing does not trigger false rescues.

## 1:40 - 2:25 | 1-Click NH-44 Blackout Stall & Real AWS Escalation
- Click **Simulate NH-44 Fog Stall (10% Battery)** in the top bar.
- Show the atomic transition `ACTIVE -> ESCALATED` via DynamoDB conditional `ConditionExpression`.
- Play the live **Amazon Polly (`Raveena` en-IN)** MP3 warning audio served over a presigned S3 URL.
- Highlight the structured Rescue Brief (`urgency: CRITICAL`, safe bay target, NHAI 1033 helpline), SQS MessageId, and chronological audit events.

## 2:25 - 2:45 | Terminal Proof & Wrap-Up
- Switch briefly to terminal showing `pytest -v` (`5 passed`), `eval/lease_stress_bench.py` (`1 winner / 49 fenced conflicts` across 50 concurrent racers), and live `aws stepfunctions list-executions` + `aws dynamodb scan` on the `ap-southeast-2` stack.
