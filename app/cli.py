"""CLI — simulate the "file upload triggers a pipeline" hook.

Usage
-----
    python -m app.cli upload path/to/image.jpg --type panorama
    python -m app.cli upload path/to/image.png            # defaults to 'single'
    python -m app.cli status <task-id>

In production the upload API would call ``build_pipeline(...).apply_async()``
in its post-save signal — this CLI just lets you drive the same code by hand.
"""
from __future__ import annotations

import uuid

import click

from app.celery_app import app
from app.tasks import build_pipeline


def _detect_input_type(path: str) -> str:
    """Heuristic: in real life the client tells us, or we sniff the file."""
    low = path.lower()
    if "panorama" in low or "pano" in low:
        return "panorama"
    return "single"


@click.group()
def cli():
    """AI Pipeline Demo — enqueue and inspect processing jobs."""


@cli.command()
@click.argument("image_path", type=click.Path(exists=True))
@click.option("--type", "input_type", type=click.Choice(["single", "panorama"]),
              default=None, help="Override auto-detected input type.")
def upload(image_path: str, input_type: str | None):
    """Upload an image and enqueue its processing pipeline."""
    with open(image_path, "rb") as f:
        image_bytes = f.read()

    input_type = input_type or _detect_input_type(image_path)
    upload_id = f"upl_{uuid.uuid4().hex[:10]}"

    source = {"file": image_path, "bytes": len(image_bytes), "type": input_type}
    pipeline = build_pipeline(upload_id, image_bytes, input_type, source)
    result = pipeline.apply_async()

    click.echo(f"✓ Enqueued pipeline for {upload_id}")
    click.echo(f"  type            : {input_type}")
    click.echo(f"  chain head id   : {result.id}")
    click.echo(f"  results will land in: s3://{_bucket()}/{upload_id}/")


def _bucket():
    import os
    return os.environ.get("S3_BUCKET", "pipeline-results")


@cli.command()
@click.argument("task_id")
def status(task_id: str):
    """Inspect a task chain by its head id."""
    res = app.AsyncResult(task_id)
    click.echo(f"state   : {res.state}")
    if res.successful():
        click.echo(f"result  : {res.result}")


if __name__ == "__main__":
    cli()
