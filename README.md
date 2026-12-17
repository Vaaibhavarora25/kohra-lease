# Kohra Lease

Voice-driven radiation-fog dead-man switch and corridor tripwire for late-night North India highway commuters running on low battery.

Live Demo (AWS `ap-southeast-2`): https://4vdzv4itwc.execute-api.ap-southeast-2.amazonaws.com

---

## Problem

Dense winter radiation fog across North India corridors (`NH-44`, `Yamuna Expressway`, `NH-48`, `NH-9/DME`) drops highway visibility below 50 meters while sub-10 C night temperatures rapidly drain phone batteries under 15%. Continuous GPS tracking drains remaining power and triggers false rescue alerts whenever cars queue at illuminated toll plazas.

## How Kohra Lease Works

Instead of continuous location polling, Kohra Lease uses a **fenced distributed lease** paired with **adaptive weather-driven TTLs**:

1. **Corridor Telemetry & Fog Classifier (`src/kohra/fog.py`):** Pulls live temperature, dew point, humidity, visibility, and wind speed from Open-Meteo for four NCR corridors and classifies risk into `CLEAR` (180s lease), `HAZE` (120s), `DENSE_FOG` (60s), or `EXTREME_BLACKOUT` (45s).
2. **Idempotent Fenced Leases (`src/kohra/lease_store.py`):**
   - `POST /api/trips` atomically writes both `TRIP#{trip_id}` and `IDEMP#{idempotency_key}` using DynamoDB `TransactWriteItems`, returning `409 Conflict` on mobile network retries.
   - `POST /api/trips/{id}/heartbeat` renews the deadline only when `status == ACTIVE` and `lease_epoch == expected_epoch` (`ConditionExpression`), incrementing the monotonic epoch counter.
   - `POST /api/trips/{id}/stall` checks known toll-plaza safe-bay geofences first; non-critical waits at Murthal, Jewar, Kherki Daula, or Chhijarsi toll plazas are suppressed (`toll_suppressed: true`), while highway blackout stalls perform a one-way conditional transition (`ACTIVE -> ESCALATED`).
3. **Serverless Watchdog & Escalation (`infra/template.yaml`, `src/kohra/handlers.py`, `src/kohra/aws_services.py`):**
   - Starts an **AWS Step Functions** `Wait -> CheckLeaseState -> Choice` watchdog loop per active trip (`kohra-lease-watchdog`).
   - Synthesizes an `en-IN` spoken hazard warning via **Amazon Polly (`Raveena`)**, stores the MP3 in private **S3**, and returns a presigned `audio/mpeg` URL to the commuter phone.
   - Generates a structured rescue checklist via **Amazon Bedrock** `converse` (`apac.amazon.nova-lite-v1:0`) with automatic failover to a deterministic safety triage engine when Bedrock model runtime is gated by project-level permissions (`ValidationException: Operation not allowed` on Free-plan projects).
   - Pushes guardian dispatch packets into **Amazon SQS** (`kohra-lease-escalation-queue`) backed by a Dead-Letter Queue (`maxReceiveCount: 3`) and Lambda batch consumer (`ReportBatchItemFailures`).
4. **Live Fog Map & Dual-Device Console (`src/kohra/static/index.html`):** Split-screen Leaflet dark-map dashboard with one-click **`Simulate NH-44 Fog Stall (10% Battery)`**, Web Speech API voice check-in, Amazon Polly audio playback, and real-time Step Functions / DynamoDB / SQS inspection.

---

## Architecture

```
Commuter Phone / Web Speech API
        |
        v
API Gateway HTTP API v2 (ap-southeast-2)
        |
        v
KohraApiFunction (Python 3.12 Lambda)
   |-----> DynamoDB (kohra-lease-leases) [TransactWriteItems + epoch fencing]
   |-----> Step Functions (kohra-lease-watchdog)
   |          |--> WaitForLeaseWindow --> KohraWatchdogCheckFunction
   |          |--> KohraWatchdogEscalateFunction (fenced CAS)
   |-----> Amazon Polly (Raveena MP3) --> S3 Presigned URL
   |-----> Amazon Bedrock converse (with deterministic triage fallback)
   '-----> Amazon SQS --> KohraSqsConsumerFunction (+ DLQ)
```

---

## Repository Layout

- `src/kohra/fog.py` - NCR corridor definitions, Haversine safe-bay geofences, Open-Meteo client, radiation-fog classifier
- `src/kohra/lease_store.py` - Fenced lease state machine for DynamoDB (`TransactWriteItems` + `ConditionExpression`) and SQLite (`BEGIN IMMEDIATE`)
- `src/kohra/aws_services.py` - Polly MP3 synthesis, S3 presigning, Bedrock triage wrapper, SQS dispatch, Step Functions control
- `src/kohra/handlers.py` - HTTP API v2 router, Step Functions watchdog check/escalate handlers, SQS batch consumer
- `src/kohra/static/index.html` - Single-file Leaflet fog map and dual-device Commuter/Guardian interface
- `infra/template.yaml` - CloudFormation stack for `ap-southeast-2`
- `scripts/deploy_aws.py` - Pure-Python bundle builder, S3 artifact uploader, and CloudFormation deployer
- `eval/lease_stress_bench.py` - 50-thread concurrent fencing benchmark
- `tests/` - Core lease/fog unit tests and mocked API/watchdog handler suite

---

## Observed Verification Results

- **Unit & Handler Suite (`pytest -v`):** 5 passed (fog classifier TTLs, toll geofence filter, idempotency `409`, epoch fencing `409`, full API lifecycle, Step Functions check/escalate, SQS partial-failure handling).
- **Concurrency Fencing Benchmark (`python eval/lease_stress_bench.py`):** 50 concurrent threads racing on the same lease epoch yielded strictly `1` winner and `49` fenced conflicts (`p50 = 21.22 ms`, `p95 = 29.22 ms`).
- **Live AWS `ap-southeast-2` Stack Verification (`https://4vdzv4itwc.execute-api.ap-southeast-2.amazonaws.com`):**
  - `GET /` -> HTTP `200` (`43,487` bytes)
  - `GET /api/health` -> HTTP `200` (`store_backend: "dynamodb"`, `sfn_configured: true`, `polly_voice: "Raveena"`)
  - `GET /api/corridors` -> HTTP `200` (`4` corridors fetched live via `open-meteo`)
  - `POST /api/trips` duplicate retry -> HTTP `409` (`duplicate_idempotency_key`)
  - `POST /api/trips/{id}/stall` inside Murthal Toll Plaza -> HTTP `200` (`toll_suppressed: true`)
  - `POST /api/trips/{id}/heartbeat` -> epoch `1 -> 2`; stale epoch `1` replay -> HTTP `409`
  - `POST /api/trips/{id}/stall` outside safe zone -> HTTP `200` (`ESCALATED`, SQS message dispatched, S3 presigned Polly `Raveena` MP3 verified HTTP `200` `audio/mpeg` `104,429` bytes)
  - `POST /api/trips/{id}/safe` -> HTTP `200` (`SAFE`, Step Functions execution transitioned cleanly)

---

## Quickstart & Deployment

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
pip install "botocore[crt]"

# Run unit tests and 50-worker fencing benchmark
pytest -v
python eval/lease_stress_bench.py

# Package and deploy to ap-southeast-2
set AWS_PROFILE=aws-project
set AWS_REGION=ap-southeast-2
python scripts/deploy_aws.py
```

## License

MIT - see [LICENSE](LICENSE).
