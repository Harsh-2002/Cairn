#Requires -Version 7.0
[CmdletBinding()]
param(
    [string]$Version = 'latest',
    [string]$BinDir = (Join-Path ([Environment]::GetFolderPath('LocalApplicationData')) 'Cairn/bin')
)

$ErrorActionPreference = 'Stop'
if (-not $IsWindows) { throw 'Use install.sh --cli on Linux or macOS.' }

$repo = 'Harsh-2002/Cairn'
$identity = "https://github.com/$repo/.github/workflows/release.yml@refs/heads/main"
$issuer = 'https://token.actions.githubusercontent.com'
$arch = switch ([Runtime.InteropServices.RuntimeInformation]::OSArchitecture) {
    'X64' { 'amd64' }
    'Arm64' { 'arm64' }
    default { throw 'Cairn CLI supports x64 and ARM64 Windows.' }
}
if ($Version -eq 'latest') {
    $Version = (Invoke-RestMethod "https://api.github.com/repos/$repo/releases/latest").tag_name
}
if ($Version -cnotmatch '^v[0-9]{4}\.[0-9]{2}\.[0-9]{2}(\.[1-9][0-9]*)?$') {
    throw 'Invalid Cairn release tag.'
}
$base = "https://github.com/$repo/releases/download/$Version"
$asset = "cairn-cli-windows-$arch.exe"
$BinDir = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($BinDir)
[void][IO.Directory]::CreateDirectory($BinDir)

# Stage and verify on the destination volume so a failed verification cannot replace the CLI.
$stage = Join-Path $BinDir ".cairn-install-$([Guid]::NewGuid())"
[void][IO.Directory]::CreateDirectory($stage)
try {
    foreach ($name in @($asset, "$asset.cosign.bundle", 'SHA256SUMS', 'SHA256SUMS.cosign.bundle')) {
        Invoke-WebRequest "$base/$name" -OutFile (Join-Path $stage $name)
    }

    # The pinned x64 verifier also runs under the x64 emulation built into Windows 11 on Arm.
    $cosign = Join-Path $stage 'cosign.exe'
    Invoke-WebRequest 'https://github.com/sigstore/cosign/releases/download/v3.0.6/cosign-windows-amd64.exe' -OutFile $cosign
    if ((Get-FileHash -LiteralPath $cosign).Hash -ine '9b85a88ebff2d9dd30ff4984a6f61f2cedc232dd87d81fa7f2ff3c0ed96c241c') {
        throw 'Cosign checksum verification failed.'
    }

    $manifest = Join-Path $stage 'SHA256SUMS'
    & $cosign verify-blob --certificate-identity $identity --certificate-oidc-issuer $issuer --bundle "$manifest.cosign.bundle" $manifest
    if ($LASTEXITCODE -ne 0) { throw 'Release manifest signature verification failed.' }
    $entries = @(Get-Content -LiteralPath $manifest | Where-Object {
        $fields = $_.Trim() -split '\s+'
        $fields.Length -ge 2 -and $fields[1] -ceq $asset
    })
    if ($entries.Count -ne 1 -or $entries[0] -cnotmatch ('^([a-f0-9]{64})\s+' + [regex]::Escape($asset) + '$')) {
        throw "Missing, duplicate, or malformed checksum entry for $asset."
    }
    $expected = $Matches[1]
    $binary = Join-Path $stage $asset
    if ((Get-FileHash -LiteralPath $binary).Hash -ine $expected) { throw 'Cairn binary checksum verification failed.' }
    & $cosign verify-blob --certificate-identity $identity --certificate-oidc-issuer $issuer --bundle "$binary.cosign.bundle" $binary
    if ($LASTEXITCODE -ne 0) { throw 'Cairn binary signature verification failed.' }

    & $binary mcp --help | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'The verified CLI could not start on this machine.' }
    $destination = Join-Path $BinDir 'cairn.exe'
    [IO.File]::Move($binary, $destination, $true)
    Write-Output "Cairn CLI $Version installed at $destination"
    Write-Output "Add $BinDir to your user PATH if needed."
    Write-Output 'Set CAIRN_API_ENDPOINT and load CAIRN_ACCESS_KEY and CAIRN_SECRET_KEY into your environment.'
    Write-Output 'Run cairn bucket ls, or configure your MCP host to run cairn.exe mcp.'
} finally {
    Remove-Item -LiteralPath $stage -Recurse -Force
}
