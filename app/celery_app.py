"""Celery application — AI Pipeline Demo.

Design notes
------------
* Two task queues with dedicated worker pools, dispatched by routing key:
    - ``gpu`` : heavy GPU workloads (segmentation, panorama stitching)
    - ``cpu`` : lightweight CPU workloads (feature detection, manifest write)

  In production these run on separate node pools — GPU boxes for ``gpu``, cheap
  CPU boxes for ``cpu``. ``docker-compose.yml`` mirrors this with two worker
  services targeting different queues.

* Broker: Redis. We chose Redis here for simplicity and low latency on a
  single-node demo. In production with durable priority queues and dead-letter
  exchange semantics we'd switch to RabbitMQ — see ARCHITECTURE.md § Broker.

* Retry / idempotency: every task is annotated with ``bind=True`` and uses
  ``self.request.retries`` for exponential backoff. Idempotency is enforced by
  keying the result on ``(upload_id, task_step)`` in S3 — see ``s3_writer.py``.
"""
from __future__ import annotations

import os

from celery import Celery
from kombu import Queue

BROKER_URL = os.environ.get("CELERY_BROKER_URL", "redis://localhost:6379/0")
RESULT_BACKEND = os.environ.get("CELERY_RESULT_BACKEND", "redis://localhost:6379/1")

app = Celery(
    "ai_pipeline",
    broker=BROKER_URL,
    backend=RESULT_BACKEND,
    include=["app.tasks"],
)

# ---- Queues: separate pools for GPU and CPU workloads ------------------------
app.conf.task_queues = (
    Queue("gpu", routing_key="gpu.#"),
    Queue("cpu", routing_key="cpu.#"),
)

# Route by task name prefix. Tasks are registered as ``gpu.<name>`` or
# ``cpu.<name>`` so routing is implicit and hard to get wrong.
app.conf.task_routes = {
    "gpu.*": {"queue": "gpu", "routing_key": "gpu.task"},
    "cpu.*": {"queue": "cpu", "routing_key": "cpu.task"},
}

# ---- Reliability defaults ---------------------------------------------------
app.conf.update(
    task_acks_late=True,            # ack after completion — survive worker crash
    task_reject_on_worker_lost=True,# requeue if the GPU box dies mid-task
    worker_prefetch_multiplier=1,   # fair scheduling: don't hoard long GPU tasks
    task_time_limit=60 * 5,         # hard kill at 5 min
    task_soft_time_limit=60 * 4,   # soft warning at 4 min
    result_extended=True,
    task_default_retry_delay=5,
    task_default_max_retries=3,
)


@app.main_setup
def configure_logging(_app):
    """Plug structlog into Celery's logging surface."""
    import structlog
    structlog.configure(processors=[
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.add_log_level,
        structlog.processors.JSONRenderer(),
    ])
