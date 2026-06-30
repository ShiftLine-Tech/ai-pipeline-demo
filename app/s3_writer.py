"""S3 writer — consistent key schema + idempotency + result manifest.

Key schema
----------
    s3://<bucket>/<upload_id>/<step>.json

The ``upload_id`` + ``step`` pair is the idempotency key: re-running the same
upload rewrites the same keys, never duplicates. The per-upload manifest lives
at ``s3://<bucket>/<upload_id>/manifest.json``.
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timezone

import boto3
import structlog

log = structlog.get_logger()

ENDPOINT = os.environ.get("S3_ENDPOINT_URL")  # MinIO locally; unset on real AWS
BUCKET = os.environ.get("S3_BUCKET", "pipeline-results")

_client = None


def _s3():
    """Lazy singleton S3 client (works with MinIO locally and AWS in prod)."""
    global _client
    if _client is None:
        _client = boto3.client(
            "s3",
            endpoint_url=ENDPOINT,  # None → real AWS
            aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID"),
            aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY"),
            region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        )
    return _client


def write_step_result(upload_id: str, step: str, payload: dict) -> str:
    """Write one pipeline step's result. Idempotent — same key on re-run."""
    key = f"{upload_id}/{step}.json"
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    _s3().put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json")
    log.info("s3.step.written", bucket=BUCKET, key=key, bytes=len(body))
    return key


def write_manifest(upload_id: str, steps: list[str], source: dict) -> str:
    """Aggregate per-step results into a single manifest at the end of a run."""
    manifest = {
        "upload_id": upload_id,
        "source": source,
        "steps": steps,
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }
    key = f"{upload_id}/manifest.json"
    body = json.dumps(manifest, ensure_ascii=False, indent=2).encode("utf-8")
    _s3().put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json")
    log.info("s3.manifest.written", bucket=BUCKET, key=key)
    return key
