<#
.SYNOPSIS
    Runs the first-run pipeline for aqarmap_scraper.py, in order, from the repo root.

.DESCRIPTION
    probe --deep -> crawl -> reparse -> status -> validate -> export.
    If the probe fails, probe --diagnose runs and the script stops.
    The database and exports go to data/. Saved HTML goes to samples/.
    Nothing here deletes files. If the database already exists the steps run against it.

.PARAMETER DryRun
    Print the commands without running them.

.EXAMPLE
    .\scripts\run_full_pipeline.ps1 -DryRun

.EXAMPLE
    .\scripts\run_full_pipeline.ps1 -Governorate cairo -MaxPages 10
#>
[CmdletBinding()]
param(
    [switch]$DryRun,
    [string]$Python = "python",
    [string]$Db = "data/aqarmap.db",
    [string]$Governorate = "alexandria",
    [double]$Rps = 0.5,
    [int]$MaxPages = 3
)

$ErrorActionPreference = "Stop"

# All paths are relative to the repo root, whatever folder the script is started from.
$RepoRoot = Split-Path -Parent $PSScriptRoot
Set-Location $RepoRoot
if (-not $DryRun) { New-Item -ItemType Directory -Force -Path "data", "samples" | Out-Null }

function Invoke-Step {
    param(
        [string]$Name,
        [string[]]$StepArgs,
        [int[]]$AllowedExit = @(0)
    )
    Write-Host ""
    Write-Host "== $Name"
    Write-Host ("   $Python aqarmap_scraper.py " + ($StepArgs -join " "))
    if ($DryRun) { return }
    & $Python aqarmap_scraper.py @StepArgs
    $code = $LASTEXITCODE
    if ($AllowedExit -notcontains $code) {
        throw "Step '$Name' exited with code $code. See docs/RUNBOOK.md for what that code means."
    }
    Write-Host "   exit code $code"
}

$net = @("--rps", "$Rps", "--governorate", $Governorate)

# 1. The site is reachable, page 1 passes the schema canary, pagination depth and type coverage are reported.
try {
    Invoke-Step -Name "probe (deep)" -StepArgs (@("probe", "--deep") + $net)
} catch {
    Write-Host ""
    Write-Host "Probe failed. Comparing transports."
    & $Python aqarmap_scraper.py probe --diagnose
    throw
}

# 2. Rows land in the database. --max-pages stops early on purpose (exit 0, "cycle complete: NO").
#    Exit 7 is accepted so a network hiccup does not block the offline steps. Progress is saved either way.
Invoke-Step -Name "crawl results pages" -StepArgs (@("crawl", "--db", $Db, "--max-pages", "$MaxPages") + $net) -AllowedExit @(0, 7)

# 3-6. Offline.
Invoke-Step -Name "reparse" -StepArgs @("reparse", "--db", $Db)
Invoke-Step -Name "status" -StepArgs @("status", "--db", $Db)
Invoke-Step -Name "validate" -StepArgs @("validate", "--db", $Db, "--out", "data/flagged.csv")
Invoke-Step -Name "export to data/" -StepArgs @("export", "--db", $Db, "--format", "all", "--out", "data/listings")

Write-Host ""
if ($DryRun) { Write-Host "Dry run. Nothing was executed." } else { Write-Host "Pipeline finished. Output is in data/." }
