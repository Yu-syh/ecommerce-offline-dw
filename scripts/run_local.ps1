param(
    [string]$Dt = "2026-09-30",
    [switch]$SkipRerun
)

$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
$ArgsList = @("tools\local_pipeline.py", "--reset", "--dt", $Dt)
if ($SkipRerun) { $ArgsList += "--skip-rerun" }

Push-Location $Root
try {
    python @ArgsList
    exit $LASTEXITCODE
}
finally {
    Pop-Location
}