
# Inicia SmartCity Analytics desde la carpeta principal del dashboard.
$ErrorActionPreference = "Stop"

# El script está en dashboard/dashboard, pero los conectores
# y el archivo de configuración están en dashboard.
$DashboardDir = Split-Path -Parent $PSScriptRoot
Set-Location $DashboardDir

# Evitamos conflictos con variables de certificados en Windows.
Remove-Item Env:REQUESTS_CA_BUNDLE, Env:CURL_CA_BUNDLE, Env:SSL_CERT_FILE -ErrorAction SilentlyContinue

# Creamos el entorno virtual si todavía no existe.
$Python = Join-Path $DashboardDir ".venv\Scripts\python.exe"

if (-not (Test-Path $Python)) {
    Write-Host "Creando entorno virtual..." -ForegroundColor Cyan
    py -m venv (Join-Path $DashboardDir ".venv")
}

# Revisamos la configuración local de PostgreSQL y MongoDB.
$EnvFile = Join-Path $DashboardDir ".env"
$EnvExample = Join-Path $DashboardDir ".env.example"

if (-not (Test-Path $EnvFile)) {
    if (Test-Path $EnvExample) {
        Copy-Item $EnvExample $EnvFile
    }

    Write-Host "Revisa dashboard/.env y configura tus credenciales." -ForegroundColor Yellow
    exit 1
}

# Instalamos las dependencias necesarias.
$Requirements = Join-Path $DashboardDir "requirements.txt"

if (Test-Path $Requirements) {
    Write-Host "Verificando dependencias..." -ForegroundColor Cyan
    & $Python -m pip install -r $Requirements

    if ($LASTEXITCODE -ne 0) {
        throw "No se pudieron instalar las dependencias."
    }
}

# Permitimos que app.py encuentre la carpeta conectores.
$env:PYTHONPATH = $DashboardDir

# Iniciamos el panel principal.
$App = Join-Path $PSScriptRoot "app.py"

if (-not (Test-Path $App)) {
    throw "No se encontró dashboard/dashboard/app.py"
}

Write-Host "Iniciando SmartCity Analytics..." -ForegroundColor Green
& $Python -m streamlit run $App