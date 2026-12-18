#!/usr/bin/env bash
# Convenience driver for the Genie ZeroOps demo (fallback path).
# Usage: ./run.sh {deploy|healthy|incident|recover|destroy}
#
# Requires DATABRICKS_CONFIG_PROFILE (a configured Databricks CLI profile). No profile is
# hardcoded here. Optional overrides go through the environment, e.g.:
#   BUNDLE_VAR_catalog=<your-catalog> ./run.sh deploy
set -euo pipefail
: "${DATABRICKS_CONFIG_PROFILE:?Set DATABRICKS_CONFIG_PROFILE to your Databricks CLI profile name}"
PROFILE="$DATABRICKS_CONFIG_PROFILE"
TARGET=zeroops_demo
JOB=network_ops_job
cd "$(dirname "$0")"

case "${1:-}" in
  deploy)
    databricks bundle validate --strict -t "$TARGET" --profile "$PROFILE"
    databricks bundle deploy -t "$TARGET" --profile "$PROFILE"
    ;;
  healthy|recover)
    databricks bundle run "$JOB" -t "$TARGET" --profile "$PROFILE" --params mode=healthy
    ;;
  incident)
    # Expected to FAIL at validate_kpi: that is the controlled incident. The exit code is
    # ignored on purpose; read the validate_kpi task output for the VALIDATION FAILED message.
    databricks bundle run "$JOB" -t "$TARGET" --profile "$PROFILE" --params mode=incident \
      || echo "Job failed as expected (validate_kpi gate). See the run output above."
    ;;
  destroy)
    echo "Drop the demo schema first if you have not already: run notebooks/99_cleanup.py with confirm=yes."
    databricks bundle destroy -t "$TARGET" --profile "$PROFILE" --auto-approve
    ;;
  *)
    echo "Usage: $0 {deploy|healthy|incident|recover|destroy}"; exit 1;;
esac
