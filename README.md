# AI Pipeline Demo — Async Task System with Celery

A production-shaped async task pipeline for computer-vision workloads: **a file upload enqueues a chain of tasks that run on GPU and CPU workers, branch on input type, and write results to S3.**

Built as a focused, runnable demonstration of the pattern described in the project brief. The model inference functions are intentional **stubs** ("black boxes") — swap them for real model calls and nothing else changes.

---

## What this demonstrates

| Brief requirement | Where it lives |
|---|---|
| **Task queue (Celery + broker)** | `app/celery_app.py`, `docker-compose.yml` (Redis) |
| **Separate GPU / CPU queues + routing** | `app/celery_app.py` (`task_queues`, `task_routes`) |
| **Upload trigger** | `app/cli.py` (`upload` command → `build_pipeline`) |
| **Pipeline with branching (panorama vs single)** | `app/tasks.py` (`build_pipeline`) |
| **S3 result write + key schema + manifest** | `app/s3_writer.py` |
| **Reliability: retries, backoff, idempotency, dead-letter, timeouts** | `app/tasks.py` (task decorators) |
| **Observability: Flower + structured logs + metrics** | `docker-compose.yml` (Flower), `structlog` everywhere |
| **Dockerized GPU/CPU workers, one command** | `docker-compose.yml` + `Dockerfile` |
| **Model inference as black box** | `app/inference/__init__.py` |

---

## Quick start

```bash
# 1. Boot the whole stack: Redis + GPU worker + CPU worker + Flower + MinIO (S3)
docker compose up --build

# 2. (new terminal) Enqueue a single-image pipeline
python -m app.cli upload samples/single.png

# 3. Enqueue a panorama pipeline (different task path)
python -m app.cli upload samples/panorama.jpg --type panorama
```

Then inspect:

- **Flower** (task monitoring): http://localhost:5555
- **MinIO console** (S3 results): http://localhost:9001 — user `minioadmin` / pass `minioadmin`
  - Results land in bucket `pipeline-results` → `<upload_id>/<step>.json` + `manifest.json`

---

## Architecture at a glance

```
                ┌─────────────┐
  file upload → │  cli / API  │  build_pipeline(upload_id, bytes, type)
                └──────┬──────┘
                       │  apply_async()
                       ▼
            ┌────────────────────┐     GPU queue      ┌──────────────┐
            │   Celery broker    │ ─────────────────▶ │  gpu-worker  │  segmentation / panorama
            │      (Redis)       │                    └──────┬───────┘
            │                    │     CPU queue             │ result
            │                    │ ─────────────────▶        ▼
            │                    │             ┌──────────────┐
            │                    │             │  cpu-worker  │  feature_detection → finalize
            │                    │             └──────┬───────┘
            └────────────────────┘                    │
                       ▲                              ▼
                       │              ┌───────────────────────────┐
                  result backend      │  S3 (MinIO / AWS)          │
                                      │  <upload_id>/step.json     │
                                      │  <upload_id>/manifest.json │
                                      └───────────────────────────┘
```

See **[ARCHITECTURE.md](ARCHITECTURE.md)** for the broker decision (Redis vs RabbitMQ), routing design, idempotency keys, and production notes (GPU autoscaling, AWS deploy).

---

## Pipeline branching

The chain **branches on input type**, exactly as the brief asks:

```
single image  :  segmentation(gpu) → feature_detection(cpu) → finalize
panorama      :  panorama(gpu)     → feature_detection(cpu) → finalize
```

Each step writes its own result to S3; `finalize` aggregates them into a manifest.

---

## Idempotency

Re-running the same upload **never duplicates work**:

- Every S3 key is `s3://<bucket>/<upload_id>/<step>.json` — deterministic by `(upload_id, step)`.
- A retry re-writes the same key instead of creating a new one.
- Celery `acks_late=True` + `task_reject_on_worker_lost=True` means a worker crash re-queues the task, and the deterministic key keeps the result clean.

---

## Reliability features

| Feature | How |
|---|---|
| Retries with exponential backoff | `autoretry_for=(Exception,)`, `retry_backoff=True`, `max_retries=3` |
| Dead-letter handling | `cpu.dead_letter` sink task; in prod → SQS DLQ / S3 quarantine prefix |
| Idempotency | deterministic S3 keys by `(upload_id, step)` |
| Timeouts | `task_time_limit=300s` (hard), `task_soft_time_limit=240s` (soft) |
| Crash safety | `acks_late=True`, `task_reject_on_worker_lost=True` |
| Fair scheduling | `worker_prefetch_multiplier=1` — GPU workers don't hoard long tasks |

---

## Swapping the stub models

The inference layer is in `app/inference/__init__.py`. Each function has the signature
`run_<task>(image_bytes: bytes, meta: dict) -> dict`. Replace the body of
`run_segmentation`, `run_panorama`, `run_feature_detection` with real model calls
(Triton client, ONNX session, torch model, etc.) — **the pipeline, routing, retries,
and S3 writes do not change.**

---

## License

Proprietary — © ShiftLine. Demonstration code, not for production use without review.
