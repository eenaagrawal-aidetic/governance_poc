#!/usr/bin/env bash
# Point 2 - one-command deploy (macOS / Linux / Git Bash). Same steps as scripts/deploy.ps1 and the CI/CD pipelines.
#   ./scripts/deploy.sh                 validate -> dev -> prod
#   TARGET=dev ./scripts/deploy.sh      dev only
#   DRY_RUN=1 ./scripts/deploy.sh       validate + dev plan, changes nothing
set -euo pipefail
cd "$(dirname "$0")/.."
PROFILE="${PROFILE:-poc}"; TARGET="${TARGET:-all}"
step() { echo; echo "=== $1 ==="; shift; "$@"; }

step "1. Offline governance rules"          python3 validate_governance.py --render build/
step "2. Bundle validate (dev)"             databricks bundle validate -t dev -p "$PROFILE"
step "3. Deploy bundle (dev)"               databricks bundle deploy   -t dev -p "$PROFILE"
if [[ "${DRY_RUN:-0}" == "1" ]]; then
  step "4. Plan on hxg_dev (dry run)"       databricks bundle run -t dev governance_deploy --params dry_run=true -p "$PROFILE"
  echo "Dry run complete - nothing changed."; exit 0
fi
if [[ "$TARGET" == "all" || "$TARGET" == "dev" ]]; then
  step "4. Create / update hxg_dev"         databricks bundle run -t dev governance_deploy -p "$PROFILE"
fi
if [[ "$TARGET" == "all" || "$TARGET" == "prod" ]]; then
  step "5. Deploy bundle (prod)"            databricks bundle deploy -t prod -p "$PROFILE"
  step "6. Plan on hxg_prod (dry run)"      databricks bundle run -t prod governance_deploy --params dry_run=true -p "$PROFILE"
  step "7. Create / update hxg_prod"        databricks bundle run -t prod governance_deploy -p "$PROFILE"
fi
echo "All steps passed."
