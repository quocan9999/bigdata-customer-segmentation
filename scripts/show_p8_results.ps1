param(
    [Parameter(Mandatory=$true)][string]$EvidenceDir,
    [Parameter(Mandatory=$true)][ValidateSet('environment','pipeline','benchmark','sensitivity','validation')][string]$View
)
$ErrorActionPreference='Stop'
[Console]::OutputEncoding=[System.Text.UTF8Encoding]::new($false)
$projectRoot=Split-Path -Parent $PSScriptRoot
$python=Join-Path $projectRoot '.venv/Scripts/python.exe'
Clear-Host
& $python -X utf8 (Join-Path $PSScriptRoot 'display_p8_results.py') --evidence-dir (Resolve-Path -LiteralPath $EvidenceDir).Path --view $View
if ($LASTEXITCODE -ne 0) { throw "Saved evidence display failed: $LASTEXITCODE" }
