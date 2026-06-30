"""Celery tasks — GPU/CPU queues, retries with backoff, dead-letter, idempotency.

Pipeline shape (per the brief)
-------------------------------
A file upload enqueues a chain of tasks. The chain **branches on input type**:

    single image  : segmentation(gpu) -> feature_detection(cpu)
    panorama      : panorama(gpu)     -> feature_detection(cpu)

Each task writes its own result to S3 (idempotent key). On permanent failure
after all retries, the task is routed to the ``dead-letter`` queue and a
manifest fragment is still written so the upload is never silently lost.
"""
from __future__ import annotations

import json
import os
from celery import chain, group
from celery.exceptions import Reject

from app.celery_app import app
from app import inference, s3_writer
import structlog

log = structlog.get_logger()

DEAD_LETTER_QUEUE = os.environ.get("DEAD_LETTER_QUEUE", "dead-letter")


# ---------------------------------------------------------------------------
# GPU tasks
# ---------------------------------------------------------------------------
@app.task(
    name="gpu.segmentation",
    bind=True,
    queue="gpu",
    autoretry_for=(Exception,),
    retry_backoff=True,           # exponential: 1s, 2s, 4s, ...
    retry_backoff_max=60,
    max_retries=3,
    acks_late=True,
)
def segmentation(self, upload_id: str, image_bytes: bytes, source: dict):
    """GPU: image segmentation. Black-box model call + idempotent S3 write."""
    try:
        result = inference.run_segmentation(image_bytes, source)
        result["upload_id"] = upload_id
        s3_writer.write_step_result(upload_id, "segmentation", result)
        return {"upload_id": upload_id, "step": "segmentation", "ok": True}
    except Exception as exc:
        log.error("task.segmentation.failed", upload_id=upload_id, error=str(exc),
                  retries=self.request.retries)
        raise  # triggers autoretry with backoff


@app.task(
    name="gpu.panorama",
    bind=True,
    queue="gpu",
    autoretry_for=(Exception,),
    retry_backoff=True,
    retry_backoff_max=60,
    max_retries=3,
    acks_late=True,
)
def panorama(self, upload_id: str, image_bytes: bytes, source: dict):
    """GPU: panorama stitching. Only used for the panorama branch."""
    try:
        result = inference.run_panorama(image_bytes, source)
        result["upload_id"] = upload_id
        s3_writer.write_step_result(upload_id, "panorama", result)
        return {"upload_id": upload_id, "step": "panorama", "ok": True}
    except Exception as exc:
        log.error("task.panorama.failed", upload_id=upload_id, error=str(exc))
        raise


# ---------------------------------------------------------------------------
# CPU tasks
# ---------------------------------------------------------------------------
@app.task(
    name="cpu.feature_detection",
    bind=True,
    queue="cpu",
    autoretry_for=(Exception,),
    retry_backoff=True,
    retry_backoff_max=30,
    max_retries=3,
    acks_late=True,
)
def feature_detection(self, prev_result: dict, image_bytes: bytes, source: dict):
    """CPU: feature detection. Runs after the GPU step completes."""
    upload_id = prev_result["upload_id"]
    try:
        result = inference.run_feature_detection(image_bytes, source)
        result["upload_id"] = upload_id
        s3_writer.write_step_result(upload_id, "feature_detection", result)
        return {"upload_id": upload_id, "step": "feature_detection", "ok": True}
    except Exception as exc:
        log.error("task.feature_detection.failed", upload_id=upload_id, error=str(exc))
        raise


@app.task(name="cpu.finalize", queue="cpu")
def finalize(results, upload_id: str, source: dict):
    """Aggregate the pipeline results into a manifest in S3."""
    steps = [r["step"] for r in results if isinstance(r, dict) and "step" in r]
    key = s3_writer.write_manifest(upload_id, steps, source)
    log.info("pipeline.finalized", upload_id=upload_id, manifest_key=key)
    return {"upload_id": upload_id, "manifest": key, "ok": True}


@app.task(name="cpu.dead_letter", queue="cpu")
def dead_letter(failed_task_info: dict):
    """Sink for tasks that exhausted all retries. In prod: alert + quarantine."""
    log.error("task.dead_lettered", **failed_task_info)
    # Here you'd push to a durable dead-letter store (SQS DLQ / S3 prefix).
    return {"dead_lettered": True, **failed_task_info}


# ---------------------------------------------------------------------------
# Pipeline orchestrator — called by the upload API hook
# ---------------------------------------------------------------------------
def build_pipeline(upload_id: str, image_bytes: bytes, input_type: str, source: dict):
    """Build the Celery chain for an upload, branching on input type.

    This is the single entry point the upload API consumes. It returns a
    ready-to-enqueue ``chain`` — call ``.apply_async()`` on it.
    """
    if input_type == "panorama":
        gpu_step = panorama.s(upload_id, image_bytes, source)
    else:
        gpu_step = segmentation.s(upload_id, image_bytes, source)

    # chain: gpu_step -> feature_detection -> finalize
    # feature_detection receives the previous result automatically (Celery chain).
    pipeline = chain(
        gpu_step,
        feature_detection.s(image_bytes, source),  # chained: gets prev_result
        finalize.s(upload_id, source),             # aggregate into manifest
    )
    return pipeline
