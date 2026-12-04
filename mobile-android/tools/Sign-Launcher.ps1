[CmdletBinding()]
param(
    [Parameter(Mandatory)] [string] $UnsignedApk,
    [Parameter(Mandatory)] [string] $ApkSignerJar,
    [Parameter(Mandatory)] [string] $KeysDirectory,
    [Parameter(Mandatory)] [string] $OutputApk
)
$ErrorActionPreference = 'Stop'
$keystore = Join-Path $KeysDirectory 'catnmice-release.p12'
$access = Join-Path $KeysDirectory 'signer-access.dpapi'
$encrypted = [IO.File]::ReadAllBytes($access)
$clear = [Security.Cryptography.ProtectedData]::Unprotect(
    $encrypted, $null, [Security.Cryptography.DataProtectionScope]::CurrentUser)
$prior = $env:CATNMICE_RELEASE_PASSWORD
$env:CATNMICE_RELEASE_PASSWORD = [Text.Encoding]::UTF8.GetString($clear)
try {
    & java -jar $ApkSignerJar sign --ks $keystore --ks-key-alias catnmice `
        --ks-pass env:CATNMICE_RELEASE_PASSWORD --v4-signing-enabled false --out $OutputApk $UnsignedApk
    if ($LASTEXITCODE) { throw 'Android APK signing failed.' }
    & java -jar $ApkSignerJar verify --verbose --print-certs $OutputApk
    if ($LASTEXITCODE) { throw 'Android APK signature verification failed.' }
    Get-FileHash -Algorithm SHA256 -LiteralPath $OutputApk
} finally {
    [Array]::Clear($clear, 0, $clear.Length)
    $env:CATNMICE_RELEASE_PASSWORD = $prior
}
