param(
    [Parameter(Mandatory=$true)][string]$CsvPath,
    [Parameter(Mandatory=$true)][string]$RunId,
    [Parameter(Mandatory=$true)][string]$EvidenceDir
)
$ErrorActionPreference = 'Stop'
# A parent PowerShell 7 process can prepend its modules to Windows PowerShell's path.
# Load this process's own built-in Utility module; never alter the machine environment.
if ($PSVersionTable.PSEdition -eq 'Desktop') {
    Import-Module (Join-Path $PSHOME 'Modules\Microsoft.PowerShell.Utility\Microsoft.PowerShell.Utility.psd1') -ErrorAction Stop
}
if ($RunId -notmatch '^[A-Za-z0-9][A-Za-z0-9._-]{0,95}$') { throw 'Unsafe RunId' }
$source = (Resolve-Path -LiteralPath $CsvPath).Path
if ([IO.Path]::GetExtension($source) -ne '.csv') { throw 'Expected a CSV file' }
$logDir = Join-Path $EvidenceDir 'upload'
if (Test-Path -LiteralPath $logDir) { throw 'Upload evidence already exists; use a new evidence directory' }
New-Item -ItemType Directory -Path $logDir -Force | Out-Null
$script:sequence = 0

function Invoke-DockerRecorded {
    param([string[]]$DockerArgs)
    $script:sequence++
    $started = (Get-Date).ToString('o')
    $log = Join-Path $logDir ('{0:D2}.txt' -f $script:sequence)
    # Capture native stderr without treating warnings as PowerShell exceptions.
    $previousPreference = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        $lines = & docker @DockerArgs 2>&1
        $code = $LASTEXITCODE
    } finally { $ErrorActionPreference = $previousPreference }
    $text = ($lines | ForEach-Object { $_.ToString() }) -join "`n"
    $record = [ordered]@{command=@('docker')+$DockerArgs; started_at=$started;
        finished_at=(Get-Date).ToString('o'); exit_code=$code; log=[IO.Path]::GetFileName($log)}
    @('COMMAND_ARGV: '+($record.command | ConvertTo-Json -Compress), $text, "EXIT_CODE: $code") |
        Set-Content -LiteralPath $log -Encoding utf8
    $record | ConvertTo-Json -Compress | Add-Content -LiteralPath (Join-Path $logDir 'commands.jsonl') -Encoding utf8
    if ($code -ne 0) { throw "Docker/HDFS command failed, exit ${code}: $text" }
    return $text
}

$localHash = (Get-FileHash -LiteralPath $source -Algorithm SHA256).Hash.ToLowerInvariant()
$localBytes = (Get-Item -LiteralPath $source).Length
$hdfsDir = "/bigdata/raw/online_retail/$RunId"
$hdfsFile = "$hdfsDir/online_retail.csv"
$uri = "hdfs://namenode:8020$hdfsFile"
$containerInput = "/tmp/${RunId}-upload.csv"
$containerReadback = "/tmp/${RunId}-readback.csv"

Invoke-DockerRecorded -DockerArgs @('compose','exec','-T','namenode','hdfs','dfs','-mkdir','-p','/bigdata/raw/online_retail') | Out-Null
# No -p for the run directory: an existing namespace must fail, never overwrite.
Invoke-DockerRecorded -DockerArgs @('compose','exec','-T','namenode','hdfs','dfs','-mkdir',$hdfsDir) | Out-Null
Invoke-DockerRecorded -DockerArgs @('compose','cp',$source,"namenode:$containerInput") | Out-Null
Invoke-DockerRecorded -DockerArgs @('compose','exec','-T','namenode','hdfs','dfs','-put',$containerInput,$hdfsFile) | Out-Null
$hdfsSizeText = Invoke-DockerRecorded -DockerArgs @('compose','exec','-T','namenode','hdfs','dfs','-stat','%b',$hdfsFile)
$hdfsBytes = [long]$hdfsSizeText.Trim()
if ($hdfsBytes -ne $localBytes) { throw 'HDFS file size mismatch' }
# Read as the same HDFS user as Spark. Binary CSV never crosses PowerShell redirection.
Invoke-DockerRecorded -DockerArgs @('compose','exec','-T','-e','HADOOP_USER_NAME=spark','namenode','hdfs','dfs','-get',$hdfsFile,$containerReadback) | Out-Null
$checksumText = Invoke-DockerRecorded -DockerArgs @('compose','exec','-T','namenode','sha256sum',$containerReadback)
$match = [regex]::Match($checksumText, '(?m)^([0-9a-fA-F]{64})\s+')
if (-not $match.Success) { throw 'Cannot parse readback SHA-256' }
$readbackHash = $match.Groups[1].Value.ToLowerInvariant()
if ($readbackHash -ne $localHash) { throw 'HDFS readback SHA-256 mismatch' }
Invoke-DockerRecorded -DockerArgs @('compose','exec','-T','namenode','hdfs','dfs','-ls',$hdfsDir) | Out-Null
$manifest = [ordered]@{run_id=$RunId; status='verified'; hdfs_uri=$uri;
    csv_file=[IO.Path]::GetFileName($source); source_bytes=$localBytes; hdfs_bytes=$hdfsBytes;
    source_sha256=$localHash; hdfs_readback_sha256=$readbackHash;
    hdfs_read_test_user='spark'; instructor_approval='pending'; verified_at=(Get-Date).ToString('o')}
$manifest | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath (Join-Path $logDir 'upload_manifest.json') -Encoding utf8
Write-Output ('HDFS_UPLOAD_VERIFIED: ' + ($manifest | ConvertTo-Json -Compress))
