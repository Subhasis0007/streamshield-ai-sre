# 🎬 StreamShield — Multi-Cloud AI SRE for Streaming

[![CI](https://github.com/Subhasis0007/streamshield-ai-sre/actions/workflows/ci.yml/badge.svg)](https://github.com/Subhasis0007/streamshield-ai-sre/actions/workflows/ci.yml)
[![Floci](https://github.com/Subhasis0007/streamshield-ai-sre/actions/workflows/floci-multicloud.yml/badge.svg)](https://github.com/Subhasis0007/streamshield-ai-sre/actions/workflows/floci-multicloud.yml)

**Live demo:** https://streamshield-ai-sre.onrender.com (Render free, may sleep ~50s first hit). **Full stack locally/CI:** `docker compose -f docker-compose.full.yml up --build`
**By Subhasis Nanda, Bengaluru** — Azure production, AZ-400, DevOps/SRE.


## Mission — FAANG-grade DevOps/AIOps, $0, for anyone willing to learn
Built to get shortlisted at the world's best FAANG companies using **maximum free/open-source tools** simulating real-world production scenarios. Message to every college student: you do **not** need expensive AI subscriptions or paid cloud to explore AI/DevOps — you need willpower and the desire to learn. Every tool here is free/OSS or a free tier, and every capability is honestly labelled **LIVE vs CI vs LOCAL vs MANIFEST** below.

## Real-world story
A Netflix-like platform: playback, recommendation and gateway services emit telemetry. A bad deploy spikes errors, a cache storm spikes latency, an attacker tries an unsigned image. StreamShield's AI SRE agent uses tools (metrics, logs, deploy history, image-signature status) to diagnose root cause, recommends/executes safe remediation (rollback/scale), records MTTD/MTTR, and Kyverno blocks unsigned deploys at admission.

## Architecture
```mermaid
flowchart LR
  U[Viewer] --> GW[Streaming gateway]
  GW --> PB[Playback API]
  GW --> REC[Recommendation]
  PB --> K[(Redpanda/Kafka playback-events)]
  REC --> R[(Redis cache + rate limit)]
  K --> TEL[Telemetry ingestion]
  TEL --> DB[(Supabase Postgres incidents)]
  TEL --> AGENT[AI SRE agent]
  AGENT -->|diagnose + remediate| PB
  CI[GitHub Actions: test Trivy SBOM Cosign SLSA] --> IMG[Signed GHCR image]
  IMG --> KY{Kyverno admission}
  KY -->|signed| K3S[Floci AKS/EKS real k3s]
  KY -->|unsigned| DENY[DENIED]
  MQ[RabbitMQ notifications + DLQ] --> NOTIF[Notification/billing jobs]
```

## 3-minute recruiter demo
1. Open live URL → dashboard shows playback/recommendation/gateway SLOs.
2. Click **Bad deploy** → **AI diagnose** (tools + confidence + rollback plan) → **Remediate** → MTTD/MTTR + metrics recover.
3. Click **Unsigned image** → blocked. Open green Floci workflow: real k3s pod, Kyverno denial, Kafka/RabbitMQ/Redis evidence, load test.

## Honesty matrix
| Capability | Status |
|---|---|
| Dashboard, incident trigger, AI agent (NVIDIA NIM LLM live; rule-based fallback labelled), remediation, MTTD/MTTR | **Running LIVE** (Render free) |
| NVIDIA NIM LLM diagnosis | **Running LIVE** (free NIM key in Render secret, model nemotron; llm text-extraction fix staged) |
| Supabase Postgres incidents | Schema + REST code ready; live DB when `SUPABASE_URL/KEY` secrets set, else in-memory |
| Redpanda/Kafka 100 playback events, RabbitMQ queue+DLQ config, Redis cache/rate-limit | **Running in CI** (real containers) |
| Floci Azure AKS (real k3s) + ACR, Kyverno signed/unsigned, load test | **Running in CI** |
| Floci AWS S3/SQS/DynamoDB | **Running in CI** |
| Prometheus histogram/counters + alerts, Grafana dashboard (4 panels), Loki log ingestion, k6 load | **Running in CI** (`observability.yml`: real containers, PromQL/Loki/Grafana API asserts, screenshot + k6 summary artifacts) |
| Helm, Argo CD/Rollouts, KEDA, Terraform | Manifests in repo, validated/applied where noted in workflows |
| Real Azure/AWS cloud | Not claimed. Same code targets real cloud by changing endpoint/credentials. |

## Run locally (free)
```bash
docker compose up --build
# http://localhost:8080  (app)  floci-az :4577  floci-aws :4566
python3 -m unittest discover -s tests -v
```

## Observability (run it yourself, free)
```bash
docker compose -f observability/docker-compose.observability.yml up --build
# app :8080  Prometheus :9090  Grafana :3000 (admin/streamshield, dashboard 'StreamShield AI SRE')  Loki :3100
```
`/metrics` exposes a real Prometheus histogram (`streamshield_request_duration_seconds_bucket{service,le}`),
counters by result, active-fault and incident counters — all from actual executions, so
`histogram_quantile(0.95, ...)` and error-ratio PromQL in the Grafana dashboard move when you
inject a fault. App logs are pushed to Loki when `LOKI_URL` is set. Alert rules
(error-budget burn, p95) are in `observability/alerts.yml`. k6: `load/k6.js` (20 VUs).

## API
`GET /healthz /readyz /metrics /api/state /api/incidents` · `POST /incident/trigger {kind: latency|bad_deploy|unsigned}` · `POST /agent/diagnose` · `POST /agent/remediate`

## Interview deep-dive
Kafka partitioning/lag & KEDA scaling · RabbitMQ DLQ/retry/idempotency · Redis cache stampede · canary rollback on SLO burn · Kyverno vs CI checks · Cosign keyless/SLSA/SBOM · AI agent guardrails (read-only tools, approval for writes, evals) · MTTD/MTTR & error budgets · multi-cloud portability vs lowest-common-denominator.

## Evidence
Green workflows + artifacts linked from Actions tab; numbers updated in release notes/README after each run. Sister project: [aks-secure-supply-chain](https://github.com/Subhasis0007/aks-secure-supply-chain) (signed-image gate proof: 500 req, p95 4.3ms, Kyverno denial).

## Verified evidence (2026-12-27)
- **Live:** https://streamshield-ai-sre.onrender.com/ — health ok; bad-deploy incident diagnosed (MTTD 3.8s) and remediated/rollback (MTTR 7.3s) on the live site.
- **CI green:** tests, Docker smoke incident flow, Trivy, Syft SBOM, Cosign sign+verify, SLSA provenance. https://github.com/Subhasis0007/streamshield-ai-sre/actions
- **Floci multi-cloud green:** https://github.com/Subhasis0007/streamshield-ai-sre/actions/runs/52145970044 — real k3s node Ready v1.37.2+k3s1, signed pod 1/1 Running, load **500 requests, 0 errors, p95 3.0ms**, unsigned image **DENIED by Kyverno**, Kafka 100 playback events produced/consumed, RabbitMQ notifications queue, Redis cache/rate-limit, Floci AWS S3/SQS/DynamoDB. Evidence artifacts attached to run.
- **Supabase:** project `streamshield-ai-sre` created (free), `incidents` table + RLS policies applied. Paste `SUPABASE_URL` + anon key into Render env to persist incidents (keys never committed).
- **AI key:** set `NVIDIA_API_KEY` in Render env to enable NVIDIA NIM diagnosis; rule-based agent works without it.


## Full free/OSS stack (microservices + events)
`docker-compose.full.yml` runs real separate processes: playback-api, recommendation
(Redis cache-aside hit/miss), streaming-gateway (HTTP proxy), worker (Redis consumer,
poison -> DLQ, lag metric), Redpanda (Kafka API), RabbitMQ (management+DLQ), Redis,
Prometheus, Grafana, Loki, plus the AI SRE app. CI workflow
`microservices.yml` proves: Kafka 200 produced/consumed lag=0, RabbitMQ 50 consumed +
poison in DLQ, Redis worker lag=0. Honest boundary: live Render free tier runs the
single AI SRE service only (free tier = 1 web service); microservices/events run in
CI/local compose, not on the live URL. No paid cloud, no card.

## Roadmap — maximum free/OSS, real-world scenarios
| Area | Free/OSS tools | Status |
|---|---|---|
| Cloud emulation | Floci Azure/AWS, real k3s | CI |
| GitOps / progressive delivery | Argo CD, Argo Rollouts canary + auto-rollback | Manifest / CI next |
| Policy & supply chain | Kyverno, Cosign, Syft SBOM, SLSA, Trivy | CI |
| Event streaming | Redpanda/Kafka, RabbitMQ + DLQ, Redis | CI / local compose |
| Observability | Prometheus, Grafana, Loki, Tempo, OpenTelemetry | Prom/Grafana/Loki CI; Tempo/OTel roadmap |
| Load / E2E / chaos | k6, Playwright, Chaos Mesh / Litmus | k6 CI; Playwright/chaos roadmap |
| AI agent | NVIDIA NIM free LLM, Ollama local/CI | NIM **LIVE**; Ollama roadmap |
| Data (free tiers) | Supabase/Neon Postgres, Upstash Redis/Kafka | Code ready, secrets pending |
| Observability cloud | Grafana Cloud free | Roadmap |
| Hosting (free) | Render, Koyeb, Northflank | Render **LIVE**; microservices hosting pending |

Real-world scenarios simulated: bad deploy → LLM diagnosis → rollback + recovery probe; latency/cache storm; unsigned-image supply-chain attack blocked at admission; event lag/poison-message DLQ; error-budget burn alerts; load at scale (k6). All reproducible free: `docker compose -f docker-compose.full.yml up --build`.

## v2 — Real-world live data (not synthetic-only)
Ingests **real public data, free, no key**: Open-Meteo weather (Bengaluru/Mumbai/Delhi/Chennai/Pune) + USGS earthquakes (2.5+ past hour), every 5 min.
Pipeline: poll → queue (in-process LIVE; Redpanda/Kafka in CI compose; QStash publish when `QSTASH_TOKEN` set) → cache (Upstash Redis REST when env set, else memory) → z-score/magnitude anomaly detection → incident + Supabase. DLQ for poison records.
Endpoints: `GET /api/live` (ingested/consumed/dlq/anomalies/latest), `POST /api/live/poll`, `POST /incident/trigger {"kind":"canary"|"chaos"}` (canary probes + auto-rollback/promote), Prometheus `streamshield_live_*` gauges.
Honesty: weather/quake data is real; queue/cache upgrade only when env secrets present (labelled in `/api/live`); Kafka/RabbitMQ/Floci/Grafana-Loki full stack = CI/local compose; Render+Fly = live app tier.
