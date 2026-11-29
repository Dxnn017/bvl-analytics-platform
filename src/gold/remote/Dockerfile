FROM python@sha256:7032841967d07aa3353905945dc186901c89b6b319c61425f4439f677a4a8a34

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1
ENV PORT=8080
ENV PYTHONPATH=/app/src/gold/remote:/app/src/gold/bigquery/incremental:/app/src/gold/bigquery/historico:/app/src:/app

COPY src/ /app/src/

RUN pip install --no-cache-dir -r /app/src/gold/remote/requirements.lock

USER 65532:65532

EXPOSE 8080

CMD ["python", "/app/src/gold/remote/app.py"]
