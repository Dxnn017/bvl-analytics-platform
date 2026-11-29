# Demostración del recorrido AUTOMÁTICO completo en local (datos SINTÉTICOS, separado de la web real).
#
#   powershell -ExecutionPolicy Bypass -File .\demo_e2e.ps1          # http://localhost:8090
#
# Simula Cloud Workflows en la PC: al subir un JSON en «Cargar datos», el lote pasa solo por
# landing → Bronze → Silver → Quality → Gold → ML y la web se actualiza (Seguimiento + antes/después).
# La web muestra «DATOS SINTÉTICOS»: es la demostración del flujo, no datos de la BVL.
# Genera el archivo para subir en outputs\tmp\demo_e2e\cotizaciones_demo.json.
param([int]$Puerto = 8090)
$ErrorActionPreference = "Stop"
Set-Location -Path $PSScriptRoot
$py = Join-Path $PSScriptRoot ".venv\Scripts\python.exe"
if (-not (Test-Path $py)) { $py = "python" }
$raiz = Join-Path $PSScriptRoot "outputs\tmp\demo_e2e"

# Carpeta limpia y aislada en cada arranque
if (Test-Path $raiz) { Remove-Item -Recurse -Force $raiz }
New-Item -ItemType Directory -Force $raiz | Out-Null
if (Test-Path "outputs\riesgo.sqlite") { Copy-Item "outputs\riesgo.sqlite" "$raiz\riesgo.sqlite" }

$env:PYTHONIOENCODING = "utf-8"
$env:BVL_ENV = "local"; $env:BVL_LECTURAS = "local"; $env:BVL_LOCAL_ROOT = $raiz
$env:ML_DB = "$raiz\riesgo.sqlite"; $env:ML_STAGING_DB = "$raiz\ml_staging.sqlite"; $env:ML_EVALUACION = "$raiz\evaluacion.json"
$env:BVL_PRECALENTAR = "0"; $env:PORT = "$Puerto"
Remove-Item Env:BVL_ML_LOCAL -ErrorAction SilentlyContinue
$modelo = Join-Path $PSScriptRoot "outputs\tmp\e2e\modelos\rf-e2e\e2etrain_attempt_1"
if (Test-Path $modelo) { $env:LOCAL_ML_MODEL = $modelo; $env:LOCAL_ML_VERSION = "rf-e2e" }
else { Write-Host "Sin modelo local de muestra: la etapa ML se omitirá (el resto del flujo funciona)." -ForegroundColor Yellow }
$hadoop = Join-Path $PSScriptRoot ".venv\hadoop"
if (Test-Path $hadoop) { $env:HADOOP_HOME = $hadoop; $env:Path = "$hadoop\bin;$env:Path" }

# JSON de ejemplo: el día hábil siguiente al último de la muestra, para SIM0 y SIM1
& $py -c @"
import pandas as pd
from datetime import timedelta
from backend.validacion import ejemplo_json
ult = pd.Timestamp(pd.read_csv('data/sample/mercado_valor_diario.csv')['fecha'].max())
nuevo = ult + timedelta(days=3 if ult.weekday() == 4 else 1)
open(r'$raiz\cotizaciones_demo.json', 'wb').write(ejemplo_json(('SIM0', 'SIM1'), nuevo.strftime('%d/%m/%Y'), ult.strftime('%d/%m/%Y')))
print('JSON de ejemplo:', nuevo.date())
"@
Write-Host "Archivo para subir: $raiz\cotizaciones_demo.json" -ForegroundColor Cyan

$url = "http://localhost:$Puerto/?vista=carga"
Start-Job -ScriptBlock { param($u) for ($i = 0; $i -lt 60; $i++) { try { Invoke-WebRequest ($u -replace '\?.*$', 'api/salud') -UseBasicParsing -TimeoutSec 3 | Out-Null; Start-Process $u; break } catch { Start-Sleep 2 } } } -ArgumentList $url | Out-Null
Write-Host "Abriendo $url (Ctrl+C para detener). Sube el JSON, envíalo y mira Seguimiento." -ForegroundColor Green
& $py -m backend.api --port $Puerto
