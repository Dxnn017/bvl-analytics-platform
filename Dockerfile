# Backend + web React de BVL Analytics para Cloud Run (cuenta de servicio sa-bvl-app).
# No contiene credenciales: en Cloud Run se usa la identidad del servicio (ADC del metadata server).

FROM node:22-slim AS web
WORKDIR /web
COPY web/package.json web/package-lock.json ./
RUN npm ci
COPY web/ ./
RUN npx vite build

FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONIOENCODING=utf-8 \
    BVL_ENV=gcp BVL_LECTURAS=bigquery ENABLE_FINAL_GOLD_WRITE=false PORT=8080
WORKDIR /app
COPY requirements-backend.txt ./
RUN pip install --no-cache-dir -r requirements-backend.txt
COPY backend/ backend/
COPY scripts/__init__.py scripts/__init__.py
COPY scripts/ingestion/ scripts/ingestion/
COPY scripts/integration/ scripts/integration/
COPY scripts/processing/__init__.py scripts/processing/etiqueta.py scripts/processing/f8_cotizaciones_workflows_contrato.py scripts/processing/
# La misma imagen sirve al servicio de orquestación (scripts.orquestacion.servicio:app), con otra cuenta.
COPY scripts/orquestacion/ scripts/orquestacion/
COPY config/ config/
# Predicciones ML locales (no publicadas) hasta que el job oficial publique en gold_analytics.ml_*
COPY ml_web/ ml_web/
COPY --from=web /web/dist web/dist
RUN useradd --create-home --uid 10001 app && chown -R app /app
USER app
CMD ["sh", "-c", "uvicorn backend.api:app --host 0.0.0.0 --port ${PORT}"]
