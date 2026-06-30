# Architecture — AI Pipeline Demo

This document explains the **why** behind the choices, not just the what. It's the kind of reasoning we'd walk through on a call.

---

## 1. Two queues: why split GPU and CPU work

GPU time is expensive and scarce; CPU time is cheap and abundant. Mixing them in one queue creates a classic pathology: a long GPU job blocks the worker, and a cheap CPU task waits behind it. Worse, the worker's process model (long-lived model loaded in GPU memory) is the wrong shape for fast CPU work.

**Solution:** two queues with dedicated worker pools.

| Queue | Workers | Tasks | Node shape |
|---|---|---|---|
| `gpu` | `--concurrency=2` | `segmentation`, `panorama` | GPU instances (g4dn / g5 in AWS) |
| `cpu` | `--concurrency=4` | `feature_detection`, `finalize`, `dead_letter` | Cheap CPU boxes (c6i / t3) |

Routing is **implicit by task name prefix** (`gpu.*` → gpu queue, `cpu.*` → cpu queue), defined in `celery_app.py::task_routes`. This makes it hard to mis-route a task — the name carries the queue.

---

## 2. Broker: Redis here, RabbitMQ in production

We chose **Redis** for this demo:

- **Simplest** single-container broker; zero ops overhead for local demo.
- **Low latency** on a single node.
- Good enough to demonstrate routing, retries, and result backends.

**In production we'd switch to RabbitMQ**, and here's the honest reasoning:

| Need | Redis | RabbitMQ |
|---|---|---|
| Priority queues (fair GPU allocation) | Approximate (separate queues per priority) | First-class (`x-max-priority`) |
| Dead-letter exchange | Manual (separate DL queue) | Built-in DLX |
| Durable, survival of broker restart | With AOF, but not its strength | Native, battle-tested |
| Per-message TTL | Yes | Yes |
| Operational maturity for this exact pattern | OK | **The standard** |

The brief calls out "fair GPU resource allocation between users (priority rules)" and "production-level reliability." For a demo that runs on a laptop, Redis is the right call. For a system where losing a job costs real money, RabbitMQ's DLX + priority queues earn their overhead. The codebase is broker-agnostic — swap `CELERY_BROKER_URL` and you're done.

---

## 3. Idempotency: deterministic S3 keys

Re-running an upload must not duplicate work. We enforce this at the **storage layer**, not the task layer:

```
s3://<bucket>/<upload_id>/<step>.json
```

The pair `(upload_id, step)` is the idempotency key. A retry re-writes the same object instead of creating `step_2.json`, `step_3.json`, etc. The final manifest at `s3://<bucket>/<upload_id>/manifest.json` always reflects the latest successful run.

This survives:
- Task retry after transient failure (same key re-written)
- Worker crash mid-task (`acks_late` re-queues; next run re-writes)
- Manual re-enqueue of the same upload (same key)

---

## 4. Branching: panorama vs single image

The brief asks for different task paths per input type. We model this as **two different chains** built by `build_pipeline()` in `tasks.py`:

```python
if input_type == "panorama":
    gpu_step = panorama.s(...)
else:
    gpu_step = segmentation.s(...)

chain(gpu_step, feature_detection.s(...), finalize.s(...))
```

This is preferable to a single chain with conditional branching inside a task, because:
- Each step stays a pure Celery task — visible in Flower, individually retriable.
- The routing is correct: `panorama` and `segmentation` both go to the `gpu` queue automatically.
- Adding a third input type (e.g. `video`) means adding one function and one branch — no surgery on existing tasks.

---

## 5. Reliability defaults (in `celery_app.py`)

```python
task_acks_late=True             # ack AFTER completion — survive worker crash
task_reject_on_worker_lost=True # requeue if the GPU box dies mid-task
worker_prefetch_multiplier=1    # fair scheduling: don't hoard long GPU tasks
task_time_limit=300             # hard kill at 5 minutes
task_soft_time_limit=240        # SoftTimeLimitExceeded at 4 min → graceful cleanup
```

`worker_prefetch_multiplier=1` is the single most important setting for GPU queues: without it, a worker grabs the next task before finishing the current one, and on a 2-concurrency GPU box you can end up with two model instances fighting for one GPU.

---

## 6. Dead-letter handling

After `max_retries` (3 by default, with exponential backoff 1s→2s→4s), a failing task would normally just vanish. Instead, the pipeline routes it to the `cpu.dead_letter` sink task, which:

- Logs structured failure info (task name, upload_id, error, traceback).
- In production: pushes to a durable store (SQS DLQ, or an `s3://<bucket>/_dead/<upload_id>/` prefix) and triggers an alert.

The key principle: **no upload is ever silently lost.** Either it completes and writes a manifest, or it lands in the dead-letter store with enough context to debug.

---

## 7. Observability

Three layers, each visible in the demo:

1. **Flower** (http://localhost:5555) — real-time task states, queue depth, worker status, failure rate. The brief asks for "queue depth, task latency, failure rate" — Flower gives all three out of the box.
2. **Structured logs** — `structlog` emits JSON to stdout, one event per task lifecycle stage. In production these go to CloudWatch / Loki / ELK.
3. **S3 manifest** — every completed upload produces `manifest.json` with the list of steps and their keys. This is the durable record that survives broker/worker churn.

---

## 8. Production deployment notes (AWS)

The demo runs locally with MinIO as an S3 stand-in. For AWS:

| Component | Local (demo) | Production (AWS) |
|---|---|---|
| Broker | Redis container | **ElastiCache (Redis)** or **Amazon MQ (RabbitMQ)** |
| GPU workers | CPU container with stub | **ECS on EC2 g5.xlarge** or **EKS with nvidia device plugin** |
| CPU workers | CPU container | **ECS on F5/c6i** or **EKS** |
| Object storage | MinIO | **S3** (just unset `S3_ENDPOINT_URL`) |
| Autoscaling | none | **CloudWatch → ECS service autoscaling** on `ApproximateNumberOfMessagesVisible` per queue |
| Dead-letter | in-process task | **SQS DLQ** or S3 `_dead/` prefix + SNS alert |

**GPU autoscaling** is the interesting bit: scale on queue depth of the `gpu` queue, with a cooldown long enough for model loading (~60–90s). Scale-to-zero is viable if cold-start latency is acceptable; otherwise keep one warm GPU box.

---

## 9. What is intentionally NOT here

- **No model training / CV algorithm work** — explicitly out of scope per the brief. The inference functions are stubs.
- **No frontend / upload API** — the brief says "we expose an event/hook you consume." `build_pipeline()` is that consumer.
- **No real GPU** — the demo runs on CPU so it works anywhere. Swap `app/inference/__init__.py` for real calls and the pipeline is production-shaped.
