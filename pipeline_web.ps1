# Pipeline AUTOMATIZADO de punta a punta desde la web, sobre una copia local del Gold REAL.
#
#   powershell -ExecutionPolicy Bypass -File .\pipeline_web.ps1            # http://localhost:8095
#   powershell -ExecutionPolicy Bypass -File .\pipeline_web.ps1 -Limpiar   # vuelve al Gold original
#
# En «Cargar datos»: «Descargar archivo de ejemplo» (o tu propio JSON SMV/BVL) → Validar → Enviar.
# El lote pasa solo por landing → Bronze → Silver → Quality → Gold → ML (Random Forest, Spark MLlib)
# → publicación local, y la web (Mercado, Analítica, Riesgo del día, Predicciones) lo muestra.
# No escribe en BigQuery ni en GCS: todo queda en outputs\tmp\pipeline_web.
param([int]$Puerto = 8095, [switch]$Limpiar)
$ErrorActionPreference = "Stop"
Set-Location -Path $PSScriptRoot
$py = Join-Path $PSScriptRoot ".venv\Scripts\python.exe"
if (-not (Test-Path $py)) { $py = "python" }
$env:PYTHONIOENCODING = "utf-8"
Remove-Item Env:BVL_ML_LOCAL, Env:BVL_INGESTA_DESHABILITADA, Env:GOLD_DIR -ErrorAction SilentlyContinue

# Web compilada y al día
$dist = Join-Path $PSScriptRoot "web\dist\index.html"
$fuente = Get-ChildItem (Join-Path $PSScriptRoot "web\src") -Recurse -File | Sort-Object LastWriteTime -Descending | Select-Object -First 1
if (-not (Test-Path $dist) -or ((Get-Item $dist).LastWriteTime -lt $fuente.LastWriteTime)) {
    Write-Host "Compilando la web..."
    Push-Location (Join-Path $PSScriptRoot "web")
    if (-not (Test-Path "node_modules")) { npm ci }
    npx vite build
    Pop-Location
}

# Entorno aislado (Gold real + modelo y predicciones de backend.ml_local)
$argsPrep = @("-m", "backend.pipeline_web", "preparar", "--formato", "ps1")
if ($Limpiar) { $argsPrep += "--limpiar" }
$lineas = & $py @argsPrep
if ($LASTEXITCODE -ne 0) { Write-Host "No se pudo preparar el entorno." -ForegroundColor Red; exit 1 }
$lineas | ForEach-Object { Invoke-Expression $_ }
if ($env:HADOOP_HOME) { $env:Path = "$env:HADOOP_HOME\bin;$env:Path" }
$env:PORT = "$Puerto"
Write-Host "Gold base: $env:BVL_GOLD_BASE_DIR" -ForegroundColor Cyan
if ($env:LOCAL_ML_MODEL) { Write-Host "Modelo ML: $env:LOCAL_ML_VERSION (corte $env:LOCAL_ML_SPLIT)" -ForegroundColor Cyan }
else { Write-Host "Sin modelo ML local: la etapa ML se omitirá (genera uno con: python -m backend.ml_local)." -ForegroundColor Yellow }

$url = "http://localhost:$Puerto/?vista=carga"
Start-Job -ScriptBlock { param($u) for ($i = 0; $i -lt 60; $i++) { try { Invoke-WebRequest ($u -replace '\?.*$', 'api/salud') -UseBasicParsing -TimeoutSec 3 | Out-Null; Start-Process $u; break } catch { Start-Sleep 2 } } } -ArgumentList $url | Out-Null
Write-Host "Abriendo $url (Ctrl+C para detener)." -ForegroundColor Green
& $py -m backend.api --port $Puerto
