# Arranca la web de BVL Analytics para la demostración (Windows PowerShell).
#
#   .\demo.ps1                 # web + BigQuery (solo lectura) + predicciones ML locales, puerto 8081
#   .\demo.ps1 -Puerto 8080    # otro puerto
#   .\demo.ps1 -SinML          # sin predicciones locales (la web mostrará «ML pendiente»)
#
# Requisitos: .venv con requirements.txt, Node (para compilar la web) y credenciales ADC:
#   gcloud auth application-default login
# No escribe nada en GCP: lee Gold en BigQuery y sirve la web en http://localhost:<Puerto>.
param(
    [int]$Puerto = 8081,
    [switch]$SinML
)
$ErrorActionPreference = "Stop"
Set-Location -Path $PSScriptRoot
$py = Join-Path $PSScriptRoot ".venv\Scripts\python.exe"
if (-not (Test-Path $py)) { $py = "python" }
$env:PYTHONIOENCODING = "utf-8"

Write-Host "== BVL Analytics · demo ==" -ForegroundColor Cyan

# 1. Credenciales de Google (ADC)
& $py -c "import google.auth; google.auth.default()" 2>$null
if ($LASTEXITCODE -ne 0) {
    Write-Host "Faltan credenciales de Google. Ejecuta: gcloud auth application-default login" -ForegroundColor Red
    exit 1
}
Write-Host "[ok] Credenciales ADC"

# 2. Web compilada y al día
$dist = Join-Path $PSScriptRoot "web\dist\index.html"
$fuente = Get-ChildItem (Join-Path $PSScriptRoot "web\src") -Recurse -File | Sort-Object LastWriteTime -Descending | Select-Object -First 1
if (-not (Test-Path $dist) -or ((Get-Item $dist).LastWriteTime -lt $fuente.LastWriteTime)) {
    Write-Host "Compilando la web..."
    Push-Location (Join-Path $PSScriptRoot "web")
    if (-not (Test-Path "node_modules")) { npm ci }
    npx vite build
    Pop-Location
}
Write-Host "[ok] Web compilada"

# 3. Predicciones ML locales sobre Gold real (solo la primera vez, ~2 min)
$mlDir = "outputs/tmp/ml_gold_real"
if (-not $SinML) {
    if (-not (Test-Path (Join-Path $PSScriptRoot "$mlDir\manifiesto.json"))) {
        Write-Host "Generando predicciones ML locales (exporta Gold de BigQuery y entrena con Spark)..."
        & $py -m backend.ml_local --carpeta $mlDir
        if ($LASTEXITCODE -ne 0) { Write-Host "No se pudo generar el ML local; sigo sin él." -ForegroundColor Yellow; $SinML = $true }
    }
}
if (-not $SinML) { $env:BVL_ML_LOCAL = $mlDir; Write-Host "[ok] Predicciones ML locales" } else { Remove-Item Env:BVL_ML_LOCAL -ErrorAction SilentlyContinue }

# 4. Backend + web
$env:BVL_LECTURAS = "bigquery"
$env:PORT = "$Puerto"
$url = "http://localhost:$Puerto"
Start-Job -ScriptBlock {
    param($u)
    for ($i = 0; $i -lt 60; $i++) {
        try { Invoke-WebRequest "$u/api/salud" -UseBasicParsing -TimeoutSec 3 | Out-Null; Start-Process $u; break } catch { Start-Sleep 2 }
    }
} -ArgumentList $url | Out-Null
Write-Host "Abriendo $url (Ctrl+C para detener)" -ForegroundColor Green
& $py -m backend.api --port $Puerto
