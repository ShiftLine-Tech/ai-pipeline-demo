# Dockerfile — shared image for CPU and GPU workers
# In production you'd build a GPU variant on nvidia/cuda base and add Triton client.

FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

# System deps for OpenCV (nice-to-have in the brief) and image handling.
RUN apt-get update && apt-get install -y --no-install-recommends \
    libgl1 libglib2.0-0 ffmpeg \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

# Default: CPU worker. docker-compose overrides the command per service.
CMD ["celery", "-A", "app.celery_app", "worker", "--loglevel=INFO", "-Q", "cpu"]
