"""Auditoría de SOLO LECTURA de la automatización del pipeline en GCP.

    python -m backend.auditar_gcp

Responde: ¿existe el landing de Bronze?, ¿qué dispara el pipeline (Eventarc, notificaciones
GCS, Scheduler, Workflows)?, ¿se ha ejecutado (ejecuciones de Workflows, batches Dataproc)?,
¿llegan datos a BigQuery Gold y ML? Solo usa métodos GET y metadatos con las credenciales
ADC; no crea, modifica ni ejecuta nada, y no lee el contenido de los datos.
"""
from __future__ import annotations

import os
import sys
from datetime import datetime, timezone

PROYECTO = os.getenv("GCP_PROJECT", "bvl-analytics-2026")
REGIONES = [r for r in dict.fromkeys([os.getenv("GCP_REGION", "southamerica-west1"), "us-central1"])]
DATASETS = ("gold_analytics", "ml_analytics_staging")
TABLAS_CONOCIDAS = {"gold_analytics": ("mercado_valor_diario", "actividad_sab_diaria", "empresa_trimestre",
                                       "ml_predicciones_riesgo", "ml_corridas_registro")}


def _sesion():
    import google.auth
    from google.auth.transport.requests import AuthorizedSession
    cred, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    return AuthorizedSession(cred)


def _get(s, url, clave):
    """GET y devuelve (lista, error). Errores comunes: API no habilitada o sin permiso."""
    try:
        r = s.get(url, timeout=30)
    except Exception as exc:  # noqa: BLE001
        return [], f"sin conexión: {exc}"
    if r.status_code == 200:
        return r.json().get(clave, []), None
    try:
        msg = r.json().get("error", {}).get("message", r.text)
    except ValueError:
        msg = r.text
    if r.status_code == 403 and ("has not been used" in msg or "is disabled" in msg):
        return [], "API no habilitada en el proyecto"
    if r.status_code == 403:
        return [], "sin permiso de lectura"
    return [], f"HTTP {r.status_code}: {msg[:140]}"


def _corto(nombre):
    return nombre.rsplit("/", 1)[-1]


def seccion(titulo):
    print(f"\n── {titulo} " + "─" * max(0, 60 - len(titulo)))


def main() -> int:
    try:
        s = _sesion()
    except Exception as exc:  # noqa: BLE001
        print(f"✖ Sin credenciales ADC: {exc}\n  Ejecuta: gcloud auth application-default login")
        return 2
    print(f"Auditoría de solo lectura · proyecto {PROYECTO} · regiones {', '.join(REGIONES)} · "
          f"{datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC")
    hallazgos = {}

    seccion("Cloud Storage (buckets y notificaciones)")
    buckets, err = _get(s, f"https://storage.googleapis.com/storage/v1/b?project={PROYECTO}", "items")
    print(f"  ✖ {err}" if err else "")
    for b in buckets:
        notif, e2 = _get(s, f"https://storage.googleapis.com/storage/v1/b/{b['name']}/notificationConfigs", "items")
        destino = ", ".join(_corto(n.get("topic", "")) for n in notif) or ("—" if not e2 else e2)
        print(f"  • {b['name']:<40} {b.get('location', ''):<20} notificaciones Pub/Sub: {destino}")
    hallazgos["buckets"] = len(buckets)

    seccion("Disparadores (Eventarc · Cloud Scheduler)")
    triggers, err = _get(s, f"https://eventarc.googleapis.com/v1/projects/{PROYECTO}/locations/-/triggers", "triggers")
    if err:
        print(f"  Eventarc: {err}")
    for t in triggers:
        filtros = ", ".join(f"{f['attribute']}={f['value']}" for f in t.get("eventFilters", []))
        dest = t.get("destination", {})
        print(f"  • Eventarc {_corto(t['name'])}: {filtros} → {dest.get('workflow') or dest.get('cloudRun', {}).get('service') or dest}")
    jobs = []
    for reg in REGIONES:
        j, err = _get(s, f"https://cloudscheduler.googleapis.com/v1/projects/{PROYECTO}/locations/{reg}/jobs", "jobs")
        if err and reg == REGIONES[0]:
            print(f"  Scheduler ({reg}): {err}")
        jobs += j
    for j in jobs:
        print(f"  • Scheduler {_corto(j['name'])}: '{j.get('schedule')}' estado {j.get('state')} · última {j.get('lastAttemptTime', '—')}")
    hallazgos["disparadores"] = len(triggers) + len(jobs)

    seccion("Cloud Workflows (definiciones y últimas ejecuciones)")
    flujos, err = _get(s, f"https://workflows.googleapis.com/v1/projects/{PROYECTO}/locations/-/workflows", "workflows")
    if err:
        print(f"  ✖ {err}")
    ejecuciones = 0
    for w in flujos:
        print(f"  • {_corto(w['name'])} · {w.get('state')} · cuenta {w.get('serviceAccount', '—').rsplit('/', 1)[-1]} "
              f"· actualizado {w.get('updateTime', '—')[:19]}")
        exe, e2 = _get(s, f"https://workflowexecutions.googleapis.com/v1/{w['name']}/executions?pageSize=5", "executions")
        if e2:
            print(f"      ejecuciones: {e2}")
        for x in exe:
            ejecuciones += 1
            print(f"      - {x.get('startTime', '')[:19]} {x.get('state'):<10} {(x.get('error') or {}).get('payload', '')[:90]}")
    hallazgos["workflows"], hallazgos["ejecuciones"] = len(flujos), ejecuciones

    seccion("Cómputo (Dataproc Serverless · Cloud Run · Functions · Composer)")
    batches = []
    for reg in REGIONES:
        b, err = _get(s, f"https://dataproc.googleapis.com/v1/projects/{PROYECTO}/locations/{reg}/batches?pageSize=10", "batches")
        if err and reg == REGIONES[0]:
            print(f"  Dataproc ({reg}): {err}")
        batches += b
    for b in batches:
        print(f"  • batch {_corto(b['name'])}: {b.get('state')} · {b.get('createTime', '')[:19]} · "
              f"runtime {b.get('runtimeConfig', {}).get('version', '—')}")
    servicios, err = _get(s, f"https://run.googleapis.com/v2/projects/{PROYECTO}/locations/-/services", "services")
    if err:
        print(f"  Cloud Run: {err}")
    for sv in servicios:
        print(f"  • Cloud Run {_corto(sv['name'])} · {sv.get('uri', '')} · cuenta {sv.get('template', {}).get('serviceAccount', '—')}")
    funciones, err = _get(s, f"https://cloudfunctions.googleapis.com/v2/projects/{PROYECTO}/locations/-/functions", "functions")
    if err:
        print(f"  Functions: {err}")
    for f in funciones:
        print(f"  • Function {_corto(f['name'])} · {f.get('state')} · disparador {f.get('eventTrigger', {}).get('eventType', 'HTTP')}")
    composer = []
    for reg in REGIONES:
        c, _ = _get(s, f"https://composer.googleapis.com/v1/projects/{PROYECTO}/locations/{reg}/environments", "environments")
        composer += c
    for c in composer:
        print(f"  • Composer {_corto(c['name'])} · {c.get('state')}")
    hallazgos["batches"] = len(batches)

    seccion("BigQuery (metadatos: filas y última modificación)")
    try:
        from google.cloud import bigquery
        bq = bigquery.Client(project=PROYECTO)
        for ds in DATASETS:
            try:
                nombres = [t.table_id for t in bq.list_tables(f"{PROYECTO}.{ds}")]
                print(f"  {ds}: {len(nombres)} tabla(s)")
            except Exception as exc:  # noqa: BLE001
                # Sin bigquery.tables.list: se consultan por nombre las tablas conocidas.
                nombres = list(TABLAS_CONOCIDAS.get(ds, ()))
                print(f"  {ds}: sin permiso para listar ({type(exc).__name__}); se revisan {len(nombres)} tabla(s) conocidas")
            for nombre in nombres:
                try:
                    m = bq.get_table(f"{PROYECTO}.{ds}.{nombre}")
                except Exception as exc:  # noqa: BLE001
                    print(f"    ✖ {nombre:<30} {type(exc).__name__}")
                    continue
                etiqueta = m.labels.get("version_gold", "—")
                print(f"    • {nombre:<30} {m.num_rows or 0:>10,} filas · modificada {m.modified:%Y-%m-%d %H:%M} "
                      f"· version_gold={etiqueta}")
                hallazgos[f"filas_{nombre}"] = m.num_rows or 0
    except Exception as exc:  # noqa: BLE001
        print(f"  ✖ BigQuery: {exc}")

    seccion("Diagnóstico")
    automatizado = hallazgos.get("disparadores", 0) > 0 and hallazgos.get("workflows", 0) > 0
    con_datos = hallazgos.get("filas_mercado_valor_diario", 0) > 0
    print(f"  {'✔' if hallazgos.get('workflows') else '✖'} Workflow de ingesta desplegado: {hallazgos.get('workflows', 0)}")
    print(f"  {'✔' if hallazgos.get('disparadores') else '✖'} Disparador automático (Eventarc/Scheduler): {hallazgos.get('disparadores', 0)}")
    print(f"  {'✔' if hallazgos.get('ejecuciones') else '✖'} Ejecuciones registradas del workflow: {hallazgos.get('ejecuciones', 0)}")
    print(f"  {'✔' if hallazgos.get('batches') else '✖'} Batches Dataproc (ML/Spark): {hallazgos.get('batches', 0)}")
    print(f"  {'✔' if con_datos else '✖'} Gold con datos en BigQuery (mercado_valor_diario)")
    print("\n  Pipeline automatizado de extremo a extremo." if automatizado and con_datos else
          "\n  El flujo automático aún no está completo en GCP (ver ✖).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
