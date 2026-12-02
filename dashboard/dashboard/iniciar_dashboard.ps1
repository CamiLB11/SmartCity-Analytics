# Arranca el dashboard de SmartCity Analytics (Windows PowerShell)
$ErrorActionPreference = "Stop"
Set-Location -Path $PSScriptRoot

# Limpia variables TLS conflictivas de PostgreSQL 18 en Windows
Remove-Item Env:REQUESTS_CA_BUNDLE, Env:CURL_CA_BUNDLE, Env:SSL_CERT_FILE -ErrorAction SilentlyContinue

if (-not (Test-Path ".\.venv\Scripts\Activate.ps1")) {
    Write-Host "Creando entorno virtual (.venv)..." -ForegroundColor Cyan
    py -m venv .venv
}

. .\.venv\Scripts\Activate.ps1

if (-not (Test-Path ".\.env")) {
    Copy-Item .\.env.example .\.env
    Write-Host "[ATENCION] Se creó dashboard/.env desde .env.example. Edita tus credenciales de PostgreSQL antes de continuar." -ForegroundColor Yellow
}

Write-Host "Verificando dependencias de Python..." -ForegroundColor Cyan
pip install -q -r .\requirements.txt

if (Test-Path ".\app.py") {
    Write-Host "Iniciando dashboard completo (app.py + Módulo Multi-Motor)..." -ForegroundColor Green
    streamlit run .\app.py
} else {
    Write-Host "app.py aún no existe; iniciando Módulo de Consultas Multi-Motor..." -ForegroundColor Green
    streamlit run .\pages\2_Consultas_MultiMotor.py
}