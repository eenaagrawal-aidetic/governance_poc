<#
  Point 2 - one-command deploy from a Windows laptop (PowerShell). Same steps as deploy.sh and the CI/CD pipelines.
      .\scripts\deploy.ps1                 # validate -> dev -> prod
      .\scripts\deploy.ps1 -Target dev     # dev only
      .\scripts\deploy.ps1 -DryRun         # validate + dev plan, changes nothing
  Needs: Databricks CLI >= 0.250, Python 3 with pyyaml, a CLI profile (default "poc").
#>
param(
  [string]$CliProfile = "poc",
  [ValidateSet("all", "dev", "prod")] [string]$Target = "all",
  [switch]$DryRun
)
$ErrorActionPreference = "Stop"
Set-Location (Split-Path $PSScriptRoot -Parent)
$P = @("-p", $CliProfile)
function Step($title, [scriptblock]$cmd) {
  Write-Host "`n=== $title ===" -ForegroundColor Cyan
  & $cmd
  if ($LASTEXITCODE -ne 0) { Write-Host "FAILED: $title" -ForegroundColor Red; exit $LASTEXITCODE }
}
Step "1. Offline governance rules"  { python validate_governance.py --render build/ }
Step "2. Bundle validate (dev)"     { databricks bundle validate -t dev @P }
Step "3. Deploy bundle (dev)"       { databricks bundle deploy   -t dev @P }
if ($DryRun) {
  Step "4. Plan on hxg_dev (dry run)" { databricks bundle run -t dev governance_deploy --params dry_run=true @P }
  Write-Host "`nDry run complete - nothing changed." -ForegroundColor Green; exit 0
}
if ($Target -in @("all", "dev")) {
  Step "4. Create / update hxg_dev"   { databricks bundle run -t dev governance_deploy @P }
}
if ($Target -in @("all", "prod")) {
  Step "5. Deploy bundle (prod)"      { databricks bundle deploy -t prod @P }
  Step "6. Plan on hxg_prod (dry run)" { databricks bundle run -t prod governance_deploy --params dry_run=true @P }
  Step "7. Create / update hxg_prod"  { databricks bundle run -t prod governance_deploy @P }
}
Write-Host "`nAll steps passed." -ForegroundColor Green
