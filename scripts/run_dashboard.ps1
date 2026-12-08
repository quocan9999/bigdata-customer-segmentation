param(
    [ValidateRange(1024,65535)][int]$Port=8501,
    [string]$BundleDir='',
    [string]$TrustFile=''
)
$ErrorActionPreference='Stop'
$projectRoot=Split-Path -Parent $PSScriptRoot
$python=Join-Path $projectRoot '.venv\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $python)) {
    throw 'Missing dashboard venv. Run: py -3.11 -m venv .venv; .venv\Scripts\python.exe -m pip install -r requirements-dashboard.txt'
}
if (Get-NetTCPConnection -State Listen -LocalPort $Port -ErrorAction SilentlyContinue) {
    throw "Local port $Port is already in use. Stop the intended old server manually or choose -Port <another-port>."
}
$previousBundle=$env:SEGMENT_BUNDLE_DIR
$previousTrust=$env:SEGMENT_BUNDLE_TRUST
$locationPushed=$false
try {
    if ($BundleDir) { $env:SEGMENT_BUNDLE_DIR=(Resolve-Path -LiteralPath $BundleDir).Path }
    if ($TrustFile) { $env:SEGMENT_BUNDLE_TRUST=(Resolve-Path -LiteralPath $TrustFile).Path }
    Push-Location -LiteralPath $projectRoot
    $locationPushed=$true
    & $python -X utf8 -m streamlit run dashboard/app.py --server.address 127.0.0.1 --server.port $Port --server.headless true --browser.gatherUsageStats false
    if ($LASTEXITCODE -ne 0) { throw "Dashboard exited with code $LASTEXITCODE" }
} finally {
    if ($locationPushed) { Pop-Location }
    $env:SEGMENT_BUNDLE_DIR=$previousBundle
    $env:SEGMENT_BUNDLE_TRUST=$previousTrust
}
