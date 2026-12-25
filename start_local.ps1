# QuickCart One-Click Windows Local Runner
$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $MyInvocation.MyCommand.Path
$env:PYTHONPATH = $Root

Write-Host "1/4 Checking reference data..." -ForegroundColor Cyan
if (-not (Test-Path "$Root\data\reference\order_history_60d.parquet")) {
    python -m backend.data_gen.generate_reference
}

Write-Host "2/4 Checking ML models..." -ForegroundColor Cyan
if (-not (Test-Path "$Root\data\models\eta_model.joblib")) {
    python -m backend.ml.train_models
}

Write-Host "3/4 Starting FastAPI + Push Streaming Backend on http://localhost:8000 ..." -ForegroundColor Green
Start-Process powershell -ArgumentList "-NoExit", "-Command", "cd '$Root'; `$env:PYTHONPATH='$Root'; uvicorn backend.api.main:app --host 0.0.0.0 --port 8000"

Write-Host "4/4 Starting React Vite Frontend on http://localhost:5173 ..." -ForegroundColor Green
Set-Location "$Root\frontend"
if (-not (Test-Path "node_modules")) {
    npm install
}
npm run dev
