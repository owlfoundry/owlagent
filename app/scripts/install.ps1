# Bootstrap OwlAgent into a user-owned bin directory. HTTPS establishes initial trust.
[CmdletBinding()]
param(
    [ValidateSet('auto', 'mirror', 'github')][string]$Source = 'auto',
    [ValidatePattern('^app-v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?$')][string]$Version,
    [string]$BinDir = (Join-Path $env:LOCALAPPDATA 'OwlAgent\bin')
)
$ErrorActionPreference = 'Stop'
$mirror = 'https://dl.owlfoundry.org/owlagent'
$github = 'https://github.com/owlfoundry/owlagent/releases/download'
$api = 'https://api.github.com/repos/owlfoundry/owlagent/releases'
$stable = '^app-v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$'
$target = switch ([System.Runtime.InteropServices.RuntimeInformation]::OSArchitecture.ToString()) {
    'X64' { 'x86_64-pc-windows-msvc' }
    'Arm64' { 'aarch64-pc-windows-msvc' }
    default { throw 'OwlAgent requires Windows x64 or ARM64.' }
}
$temp = Join-Path ([System.IO.Path]::GetTempPath()) ("owlagent-" + [Guid]::NewGuid().ToString('N'))
$stage = $null
$old = $null
New-Item -ItemType Directory -Path $temp | Out-Null

function Get-StableGitHubTag {
    $best = $null
    for ($page = 1; $page -le 5; $page++) {
        $items = @(Invoke-RestMethod -Uri "${api}?per_page=100&page=$page" -UserAgent 'OwlAgent-Installer/1' -TimeoutSec 30)
        foreach ($entry in $items) {
            if (-not $entry.draft -and -not $entry.prerelease -and $entry.tag_name -cmatch $stable) {
                $parsed = [version]$entry.tag_name.Substring(5)
                if ($null -eq $best -or $parsed -gt $best) { $best = $parsed }
            }
        }
        if ($items.Count -lt 100) { break }
    }
    if ($null -eq $best) { throw 'No stable OwlAgent application release found.' }
    return "app-v$best"
}

function Get-OwlAgentRelease([string]$Origin) {
    $tag = $Version
    $fetch = @{ UseBasicParsing = $true; TimeoutSec = 180 }
    if ($Origin -eq 'mirror') {
        $base = $mirror
        $fetch.MaximumRedirection = 0
        if (-not $tag) {
            $latest = Join-Path $temp 'latest'
            Invoke-WebRequest @fetch -Uri "$base/latest" -OutFile $latest
            $pointer = [regex]::Match((Get-Content -Raw -LiteralPath $latest), '\A(app-v[0-9]+\.[0-9]+\.[0-9]+) [0-9a-f]{64}\n\z')
            if (-not $pointer.Success -or $pointer.Groups[1].Value -cnotmatch $stable) { throw 'Invalid R2 latest pointer.' }
            $tag = $pointer.Groups[1].Value
        }
    } else {
        $base = $github
        $fetch.MaximumRedirection = 4
        if (-not $tag) { $tag = Get-StableGitHubTag }
    }
    $sums = Join-Path $temp 'SHA256SUMS'
    Invoke-WebRequest @fetch -Uri "$base/$tag/SHA256SUMS" -OutFile $sums
    $name = "owlagent-$($tag.Substring(5))-$target.zip"
    $other = "owlagent-$tag-$target.zip"
    $pattern = '^([0-9a-fA-F]{64})\s+\*?(' + [regex]::Escape($name) + '|' + [regex]::Escape($other) + ')$'
    $entry = @(Get-Content -LiteralPath $sums | ForEach-Object { if ($_ -cmatch $pattern) { [pscustomobject]@{ Digest = $Matches[1]; Name = $Matches[2] } } })
    if ($entry.Count -ne 1) { throw 'Expected one SHA256SUMS entry for this target.' }
    $archive = Join-Path $temp 'release.zip'
    Invoke-WebRequest @fetch -Uri "$base/$tag/$($entry[0].Name)" -OutFile $archive
    if ((Get-FileHash -Algorithm SHA256 -LiteralPath $archive).Hash -ine $entry[0].Digest) { throw 'Artifact SHA-256 mismatch.' }
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    $zip = [IO.Compression.ZipFile]::OpenRead($archive)
    try {
        $exe = $zip.GetEntry('owlagent.exe')
        if ($null -eq $exe -or $exe.Length -le 0) { throw 'Archive has no owlagent.exe.' }
        [IO.Compression.ZipFileExtensions]::ExtractToFile($exe, (Join-Path $temp 'owlagent.exe'), $true)
    } finally { $zip.Dispose() }
    return $tag
}

try {
    if ($Source -eq 'auto') {
        try { $tag = Get-OwlAgentRelease 'mirror' }
        catch {
            Write-Warning 'Mirror unavailable or invalid; trying GitHub Releases.'
            $tag = Get-OwlAgentRelease 'github'
        }
    } else { $tag = Get-OwlAgentRelease $Source }
    $BinDir = (New-Item -ItemType Directory -Force -Path $BinDir).FullName
    $destination = Join-Path $BinDir 'owlagent.exe'
    $suffix = [Guid]::NewGuid().ToString('N')
    $stage = Join-Path $BinDir ".owlagent.install.$suffix.exe"
    Copy-Item -LiteralPath (Join-Path $temp 'owlagent.exe') -Destination $stage
    & $stage --version
    if ($LASTEXITCODE -ne 0) { throw "Staged executable failed --version ($LASTEXITCODE)" }
    & $stage __codeact-worker --self-test
    if ($LASTEXITCODE -ne 0) { throw "Staged executable failed worker self-test ($LASTEXITCODE)" }
    if (Test-Path -LiteralPath $destination) {
        $old = Join-Path $BinDir ".owlagent.old.$suffix.exe"
        # Windows can rename the running image aside without replacing it in place.
        [IO.File]::Move($destination, $old)
    }
    try { [IO.File]::Move($stage, $destination) }
    catch {
        if ($old -and -not (Test-Path -LiteralPath $destination)) { [IO.File]::Move($old, $destination) }
        throw
    }
    if ($old) {
        try { Remove-Item -LiteralPath $old -ErrorAction Stop }
        catch { Write-Warning "The previous executable is still at $old; remove it after the old process exits." }
    }
    Write-Output "Installed $tag at $destination"
} finally {
    if ($stage -and (Test-Path -LiteralPath $stage)) { Remove-Item -LiteralPath $stage }
    Remove-Item -Recurse -LiteralPath $temp
}
