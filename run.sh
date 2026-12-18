#!/usr/bin/env bash
# Convenience driver for the Genie ZeroOps demo (fallback path).
# Usage: ./run.sh {deploy|healthy|incident|recover|destroy}
set -euo pipefail
PROFILE=DEFAULT
TARGET=zeroops_demo
cd "$(dirname "$0")"

case "${1:-}" in
  deploy)
    databricks bundle validate --strict -t "$TARGET" --profile "$PROFILE"
    databricks bundle deploy -t "$TARGET" --profile "$PROFILE"
    ;;
  healthy|recover)
    databricks bundle run network_ops_job -t "$TARGET" --profile "$PROFILE"
    ;;
  incident)
    # Expected to FAIL at validate_kpi, that is the controlled incident.
    databricks bundle run network_ops_job -t "$TARGET" --profile "$PROFILE" -- --mode incident || true
    ;;
  destroy)
    echo "Run notebook 99_cleanup.py (confirm=yes) first to drop the demo schema, then:"
    databricks bundle destroy -t "$TARGET" --profile "$PROFILE"
    ;;
  *)
    echo "Usage: $0 {deploy|healthy|incident|recover|destroy}"; exit 1;;
esac
