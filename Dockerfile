# Una sola imagen para el pipeline, el servidor de Prefect y el dashboard
FROM python:3.13-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY pipeline/ pipeline/
COPY dashboard/ dashboard/
COPY sql/ sql/

ENV PYTHONUNBUFFERED=1 \
    DATA_DIR=/app/data