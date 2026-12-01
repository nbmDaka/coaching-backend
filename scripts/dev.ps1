$ErrorActionPreference = 'Stop'
Set-Location (Split-Path $PSScriptRoot -Parent)
if (-not (Test-Path -LiteralPath '.env')) { throw 'Copy .env.example to .env first.' }
foreach ($line in Get-Content -LiteralPath '.env') {
    $line = $line.Trim()
    if ($line -eq '' -or $line.StartsWith('#')) { continue }
    $parts = $line.Split('=', 2)
    if ($parts.Length -ne 2 -or $parts[0] -notmatch '^[A-Z_][A-Z0-9_]*$') { throw 'Invalid .env entry' }
    [Environment]::SetEnvironmentVariable($parts[0], $parts[1], 'Process')
}
go run ./cmd/api
exit $LASTEXITCODE
