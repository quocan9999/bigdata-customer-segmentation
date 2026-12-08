param(
    [Parameter(Mandatory=$true)][string]$RunId,
    [Parameter(Mandatory=$true)][string]$OutputDir,
    [string]$Dataset='',
    [string]$StorageDir='',
    [ValidateSet('all','preflight','prepare','upload','explore','clean','rfm','train','select','profile','export')][string]$Stage='all',
    [ValidateSet('prepare','upload','explore','clean','rfm','train','select','profile','export')][string]$Through='export',
    [string]$SelectionFile='',
    [string]$MappingFile='',
    [switch]$Resume,
    [switch]$RecoverOnly
)
$ErrorActionPreference='Stop'
$projectRoot=Split-Path -Parent $PSScriptRoot
$python=Join-Path $projectRoot '.venv/Scripts/python.exe'
if (-not (Test-Path -LiteralPath $python)) { throw 'Prepare Python 3.11 venv and requirements-preparation.txt first.' }
$pipelineArguments=@('-X','utf8',(Join-Path $PSScriptRoot 'pipeline.py'),'--run-id',$RunId,'--output-dir',$OutputDir,'--stage',$Stage,'--through',$Through)
if ($Dataset) { $pipelineArguments+=@('--dataset',$Dataset) }
if ($StorageDir) { $pipelineArguments+=@('--storage-dir',$StorageDir) }
if ($SelectionFile) { $pipelineArguments+=@('--selection-file',$SelectionFile) }
if ($MappingFile) { $pipelineArguments+=@('--mapping-file',$MappingFile) }
if ($Resume) { $pipelineArguments+='--resume' }
if ($RecoverOnly) { $pipelineArguments+='--recover-only' }
& $python @pipelineArguments
exit $LASTEXITCODE
