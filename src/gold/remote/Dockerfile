FROM python@sha256:7032841967d07aa3353905945dc186901c89b6b319c61425f4439f677a4a8a34

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1
ENV PORT=8080
ENV PYTHONPATH=/app/src/gold/remote:/app/src/gold/bigquery/incremental:/app/src/gold/bigquery/historico:/app/src:/app

COPY src/ /app/src/

RUN pip install --no-cache-dir -r /app/src/gold/remote/requirements.lock

COPY docs/bigquery/integracion_workflows_f8/sql_multiproducto/merge_mercado_t22_preservacion_bloqueado.sql /app/docs/bigquery/integracion_workflows_f8/sql_multiproducto/merge_mercado_t22_preservacion_bloqueado.sql

ARG BVL_RELEASE_COMMIT

RUN python -c "import os,re; from pathlib import Path; c=os.environ['BVL_RELEASE_COMMIT']; assert re.fullmatch('[0-9a-f]{40}',c); p=Path('/app/.bvl-release-commit'); p.write_text(c); p.chmod(0o444)"

USER 65532:65532

EXPOSE 8080

CMD ["python", "/app/src/gold/remote/app.py"]
