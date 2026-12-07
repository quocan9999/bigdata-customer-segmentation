param(
    [Parameter(Mandatory=$true)][string]$ConversionMetadata,
    [Parameter(Mandatory=$true)][string]$UploadManifest
)
$ErrorActionPreference = 'Stop'
if ($PSVersionTable.PSEdition -eq 'Desktop') {
    Import-Module (Join-Path $PSHOME 'Modules\Microsoft.PowerShell.Utility\Microsoft.PowerShell.Utility.psd1') -ErrorAction Stop
}
$conversion = Get-Content -LiteralPath $ConversionMetadata -Raw | ConvertFrom-Json
$upload = Get-Content -LiteralPath $UploadManifest -Raw | ConvertFrom-Json
if ($upload.status -ne 'verified' -or $conversion.csv_sha256 -notmatch '^[0-9a-fA-F]{64}$' -or
    $conversion.csv_data_rows -le 0 -or $conversion.csv_bytes -le 0) {
    throw 'Incomplete conversion/upload evidence'
}
if ($upload.source_sha256 -ne $conversion.csv_sha256 -or
    $upload.hdfs_readback_sha256 -ne $conversion.csv_sha256 -or
    $upload.source_bytes -ne $conversion.csv_bytes -or
    $upload.hdfs_bytes -ne $conversion.csv_bytes) {
    throw 'Conversion -> upload -> HDFS provenance mismatch; do not submit Spark'
}
if ($upload.hdfs_uri -notmatch '^hdfs://namenode:8020/bigdata/raw/online_retail/') {
    throw 'Expected the verified research raw HDFS namespace'
}
[ordered]@{status='verified'; run_id=$upload.run_id; hdfs_uri=$upload.hdfs_uri;
    expected_rows=$conversion.csv_data_rows; source_sha256=$upload.hdfs_readback_sha256;
    csv_bytes=$conversion.csv_bytes} | ConvertTo-Json -Compress
