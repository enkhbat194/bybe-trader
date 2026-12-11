# BYBE Trader: verified, opt-in release staging (never starts or replaces a running bot).
# SPDX-License-Identifier: GPL-3.0-or-later
[CmdletBinding(SupportsShouldProcess)]
param(
    [switch]$Stage,
    [switch]$SelfTest,
    [string]$CurrentVersion = "0.0.0",
    [string]$StagingRoot = (Join-Path $env:LOCALAPPDATA "BYBE-Trader\updates")
)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
Add-Type -AssemblyName System.IO.Compression.FileSystem

function Get-BYBEVersion([string]$Tag) {
    if ($Tag -notmatch '^bybe-v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$') { throw 'Unexpected release tag' }
    return [version]($Tag.Substring(6))
}
function Assert-BYBEDigest([string]$File, [string]$Digest) {
    if ($Digest -notmatch '^sha256:[0-9a-fA-F]{64}$') { throw 'Missing authenticated GitHub asset SHA256' }
    if ((Get-FileHash -LiteralPath $File -Algorithm SHA256).Hash.ToLowerInvariant() -cne $Digest.Substring(7).ToLowerInvariant()) {
        throw 'Asset digest mismatch'
    }
}
function Expand-BYBEVerifiedBundle([string]$Zip, [string]$Destination, [string]$SourceCommit) {
    if ($SourceCommit -notmatch '^[0-9a-f]{40}$') { throw 'Invalid source commit' }
    $required = @('BYBE_Trader_windows_x64.exe','any_platform.zip','SOURCE_COMMIT.txt','SHA256SUMS.txt','LICENSE','BYBE-Update.ps1','BYBE_VERSION.txt')
    $archive = [IO.Compression.ZipFile]::OpenRead($Zip)
    try {
        $seen = @{}
        $total = [long]0
        foreach ($entry in $archive.Entries) {
            if ($entry.FullName -cnotin $required -or $seen.ContainsKey($entry.FullName)) { throw 'Unexpected or duplicate ZIP member' }
            $seen[$entry.FullName] = $true
            $total += $entry.Length
            if ($entry.Length -le 0 -or $total -gt 600MB) { throw 'Invalid archive size' }
        }
        foreach ($file in $required) { if (!$seen.ContainsKey($file)) { throw "Missing $file" } }
        foreach ($entry in $archive.Entries) {
            [IO.Compression.ZipFileExtensions]::ExtractToFile($entry, (Join-Path $Destination $entry.FullName), $false)
        }
    } finally { $archive.Dispose() }
    if ((Get-Content -LiteralPath (Join-Path $Destination 'SOURCE_COMMIT.txt') -Raw).Trim() -cne $SourceCommit) { throw 'Source commit mismatch' }
    $hashes = @{}
    foreach ($line in Get-Content -LiteralPath (Join-Path $Destination 'SHA256SUMS.txt')) {
        if ($line -notmatch '^([0-9a-fA-F]{64})  ([A-Za-z0-9_.-]+)$') { throw 'Malformed SHA256SUMS' }
        if ($Matches[2] -cnotin $required -or $Matches[2] -ceq 'SHA256SUMS.txt' -or $hashes.ContainsKey($Matches[2])) { throw 'Invalid hash entry' }
        $hashes[$Matches[2]] = $Matches[1].ToLowerInvariant()
    }
    foreach ($file in $required | Where-Object { $_ -cne 'SHA256SUMS.txt' }) {
        if (!$hashes.ContainsKey($file)) { throw "Missing checksum for $file" }
        Assert-BYBEDigest (Join-Path $Destination $file) ('sha256:' + $hashes[$file])
    }
}

if ($SelfTest) {
    $temp = Join-Path ([IO.Path]::GetTempPath()) ([Guid]::NewGuid().ToString())
    New-Item -ItemType Directory -Path $temp | Out-Null
    try {
        if ((Get-BYBEVersion 'bybe-v1.2.3') -ne [version]'1.2.3') { throw 'Version test failed' }
        $file = Join-Path $temp 'test.bin'
        [IO.File]::WriteAllText($file,'test')
        Assert-BYBEDigest $file ('sha256:' + (Get-FileHash $file -Algorithm SHA256).Hash)
        $rejected = $false
        try { Assert-BYBEDigest $file ('sha256:' + ('0' * 64)) } catch { $rejected = $true }
        if (!$rejected) { throw 'Tampered digest accepted' }
        $zip = Join-Path $temp 'bad.zip'
        $z = [IO.Compression.ZipFile]::Open($zip, [IO.Compression.ZipArchiveMode]::Create)
        try { $z.CreateEntry('../escape.exe') | Out-Null } finally { $z.Dispose() }
        $out = Join-Path $temp 'out'; New-Item -ItemType Directory -Path $out | Out-Null
        $rejected = $false
        try { Expand-BYBEVerifiedBundle $zip $out ('a' * 40) } catch { $rejected = $true }
        if (!$rejected -or (Test-Path (Join-Path $temp 'escape.exe'))) { throw 'Traversal accepted' }
        Write-Output 'BYBE updater offline self-test PASS'
    } finally { Remove-Item -LiteralPath $temp -Recurse -Force }
    return
}

$repo = 'enkhbat194/bybe-trader'
$headers = @{ Accept = 'application/vnd.github+json'; 'X-GitHub-Api-Version' = '2022-11-28' }
$release = Invoke-RestMethod -Uri "https://api.github.com/repos/$repo/releases/latest" -Headers $headers -TimeoutSec 30
if ($release.draft -or $release.prerelease -or $release.immutable -ne $true) { throw 'Only immutable, published stable BYBE releases are accepted' }
$version = Get-BYBEVersion $release.tag_name
if ($version -le [version]$CurrentVersion) { Write-Output 'No newer verified release'; return }
$asset = @($release.assets | Where-Object { $_.name -ceq 'BYBE-Trader-Windows-x64.zip' })
if ($asset.Count -ne 1 -or $asset[0].digest -notmatch '^sha256:[0-9a-fA-F]{64}$' -or $asset[0].size -gt 350MB) { throw 'No verified release asset' }
$tag = $release.tag_name
$expectedUrl = "https://github.com/$repo/releases/download/$tag/BYBE-Trader-Windows-x64.zip"
if ($asset[0].browser_download_url -cne $expectedUrl) { throw 'Unexpected asset URL' }
Write-Output "Verified release metadata: $tag"
if (!$Stage) { Write-Output 'Check only. Use -Stage to prepare a separate verified folder.'; return }
if (!$PSCmdlet.ShouldProcess($tag, 'Download and stage separate verified BYBE bundle')) { return }

$ref = Invoke-RestMethod -Uri "https://api.github.com/repos/$repo/git/ref/tags/$tag" -Headers $headers -TimeoutSec 30
$obj = $ref.object
for ($i=0; $obj.type -eq 'tag' -and $i -lt 4; $i++) {
    if ($obj.sha -notmatch '^[0-9a-f]{40}$') { throw 'Invalid tag object' }
    $obj = (Invoke-RestMethod -Uri "https://api.github.com/repos/$repo/git/tags/$($obj.sha)" -Headers $headers -TimeoutSec 30).object
}
if ($obj.type -ne 'commit' -or $obj.sha -notmatch '^[0-9a-f]{40}$') { throw 'Release source commit unresolved' }
New-Item -ItemType Directory -Path $StagingRoot -Force | Out-Null
$final = Join-Path $StagingRoot $tag
if (Test-Path -LiteralPath $final) { throw 'Version already staged; refusing overwrite' }
$temp = Join-Path $StagingRoot ('.staging-' + [Guid]::NewGuid().ToString())
New-Item -ItemType Directory -Path $temp | Out-Null
try {
    $zip = Join-Path $temp 'download.zip'
    Invoke-WebRequest -Uri $expectedUrl -OutFile $zip -TimeoutSec 300
    if ((Get-Item -LiteralPath $zip).Length -ne $asset[0].size) { throw 'Asset size mismatch' }
    Assert-BYBEDigest $zip $asset[0].digest
    $bundle = Join-Path $temp 'bundle'
    New-Item -ItemType Directory -Path $bundle | Out-Null
    Expand-BYBEVerifiedBundle $zip $bundle $obj.sha
    if ((Get-Content -LiteralPath (Join-Path $bundle 'BYBE_VERSION.txt') -Raw).Trim() -cne $tag) { throw 'Version mismatch' }
    Move-Item -LiteralPath $bundle -Destination $final
    Write-Output "Staged verified bundle: $final"
    Write-Output 'No existing files, settings, keys, or running process were modified. Stop the bot before any manual activation.'
} finally { Remove-Item -LiteralPath $temp -Recurse -Force }
