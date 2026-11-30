# Una sola imagen para el pipeline, el servidor de Prefect y el dashboard.
FROM python:3.13-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Código del pipeline organizado por las fases de CRISP DM.
COPY pipeline/ pipeline/
COPY dashboard/ dashboard/
COPY .streamlit/ .streamlit/
COPY sql/ sql/
COPY docs/ docs/
COPY tests/ tests/
COPY pytest.ini .

ENV PYTHONUNBUFFERED=1 \
    DATA_DIR=/app/data \
    EVIDENCIAS_DIR=/app/evidencias
