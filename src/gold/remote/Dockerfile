FROM python:3.11-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1
ENV PORT=8080
ENV PYTHONPATH=/app/src/gold/remote:/app/src/gold/bigquery/incremental:/app/src/gold/bigquery/historico:/app/src:/app

COPY src/ /app/src/

RUN pip install --no-cache-dir \
    google-cloud-storage \
    google-cloud-bigquery \
    cryptography \
    pyarrow \
    PyYAML

USER 65532:65532

EXPOSE 8080

CMD ["python", "/app/src/gold/remote/app.py"]
