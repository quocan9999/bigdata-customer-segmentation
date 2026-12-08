param([Parameter(Mandatory=$true)][string]$EvidenceDir)
$ErrorActionPreference='Stop'
$projectRoot=Split-Path -Parent $PSScriptRoot
$evidence=(Resolve-Path -LiteralPath $EvidenceDir).Path
$display=Join-Path $PSScriptRoot 'show_p8_results.ps1'
$terminal=Get-Command wt.exe -ErrorAction SilentlyContinue
if (-not $terminal) { throw 'Windows Terminal (wt.exe) missing. Use show_p8_results.ps1 for each saved view.' }
$terminalArgs=@('-w','new')
foreach ($view in @('environment','pipeline','benchmark','sensitivity','validation')) {
    if ($terminalArgs.Count -gt 2) { $terminalArgs+=';' }
    $terminalArgs+=@('new-tab','--title',('P8 - '+$view),'--suppressApplicationTitle','-d',$projectRoot,
        'pwsh','-NoExit','-File',$display,'-EvidenceDir',$evidence,'-View',$view)
}
# Direct argv invocation keeps paths as arguments and semicolons as Terminal commands.
& $terminal.Source @terminalArgs
if ($LASTEXITCODE -ne 0) { throw "Windows Terminal failed: $LASTEXITCODE" }
