"""Inference stubs — the BLACK BOX the client plugs real models into.

Every function here has the signature the production pipeline expects:
    ``run_<task>(image_bytes: bytes, meta: dict) -> dict``

These stubs return deterministic dummy data with a small sleep so the pipeline
behaves realistically (GPU tasks slower than CPU ones). Swap ``pass``-through
for real model calls and nothing else changes.
"""
from __future__ import annotations

import hashlib
import time

import structlog

log = structlog.get_logger()


def _fingerprint(image_bytes: bytes) -> str:
    return hashlib.sha256(image_bytes).hexdigest()[:12]


def run_segmentation(image_bytes: bytes, meta: dict) -> dict:
    """GPU task. Pretends to run image segmentation."""
    log.info("inference.segmentation.start", fp=_fingerprint(image_bytes), meta=meta)
    time.sleep(3)  # simulate GPU work
    result = {
        "task": "segmentation",
        "mask_objects": 14,
        "fingerprint": _fingerprint(image_bytes),
    }
    log.info("inference.segmentation.done", **result)
    return result


def run_panorama(image_bytes: bytes, meta: dict) -> dict:
    """GPU task. Pretends to stitch a panorama."""
    log.info("inference.panorama.start", fp=_fingerprint(image_bytes), meta=meta)
    time.sleep(4)
    result = {
        "task": "panorama",
        "stitched_panels": 6,
        "fingerprint": _fingerprint(image_bytes),
    }
    log.info("inference.panorama.done", **result)
    return result


def run_feature_detection(image_bytes: bytes, meta: dict) -> dict:
    """CPU task. Pretends to detect features/landmarks."""
    log.info("inference.features.start", fp=_fingerprint(image_bytes), meta=meta)
    time.sleep(1)
    result = {
        "task": "feature_detection",
        "features_found": 23,
        "fingerprint": _fingerprint(image_bytes),
    }
    log.info("inference.features.done", **result)
    return result
