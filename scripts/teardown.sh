#!/usr/bin/env bash
# Teardown for the Genie ZeroOps demo. Finds, stops and deletes only what this bundle deploys.
#
# Usage:
#   scripts/teardown.sh <profile> [target] [--dry-run | --stop-only] [--yes]
#
#   <profile>     Databricks CLI profile of the workspace the demo was deployed to.
#   [target]      Bundle target in databricks.yml (default: zeroops_demo).
#
#   --dry-run     Read-only. Lists each demo object that still exists and whether it bills while
#                 idle. Changes nothing. Exit 0: nothing bills now or while idle. Exit 2: something does.
#   --stop-only   Cancels active job runs, stops active pipeline updates and pauses schedules.
#                 Deletes nothing.
#   (no flag)     Shows the inventory, asks you to type DELETE (skip the prompt with --yes), runs
#                 bundle destroy, then deletes what is left: job, pipeline, tables, volume, schema
#                 and the bundle folder. Re-checks and exits 0 only if no demo object is left.
#
# What it touches: only names and paths taken from databricks.yml (job and pipeline names, the
# catalog and schema variables, the bundle root folder). The schema and everything in it are
# deleted only if the schema carries the demo marker comment that notebooks/00_setup_and_load.py
# sets. The catalog is never deleted. Jobs and pipelines that belong to another deployment of
# this demo (another user's dev prefix) are reported, never touched.
set -euo pipefail

DEMO_MARKER="Genie ZeroOps demo"
REPO_DIR="$(cd "$(dirname "$0")/.." && pwd)"

die() { echo "ERROR: $*" >&2; exit 1; }

PROFILE=""
TARGET="zeroops_demo"
MODE="delete"
ASSUME_YES=0
POSITIONAL=0

for arg in "$@"; do
  case "$arg" in
    --dry-run|--stop-only)
      if [[ "$MODE" != "delete" && "$MODE" != "${arg#--}" ]]; then
        die "use only one of --dry-run or --stop-only"
      fi
      MODE="${arg#--}" ;;
    --yes|-y) ASSUME_YES=1 ;;
    -h|--help) awk 'NR>1 && /^set -/ {exit} NR>1 {sub(/^# ?/, ""); print}' "$0"; exit 0 ;;
    -*) die "unknown option: $arg (try --help)" ;;
    *)
      POSITIONAL=$((POSITIONAL + 1))
      if [[ $POSITIONAL -eq 1 ]]; then PROFILE="$arg"; else TARGET="$arg"; fi ;;
  esac
done
[[ $POSITIONAL -ge 1 ]] || die "usage: scripts/teardown.sh <profile> [target] [--dry-run | --stop-only] [--yes]"
[[ $POSITIONAL -le 2 ]] || die "too many positional arguments: the profile, then an optional target"

command -v databricks >/dev/null 2>&1 || die "Databricks CLI not found on PATH"
command -v python3 >/dev/null 2>&1 || die "python3 not found (used to read CLI JSON output)"
if [[ -n "${DATABRICKS_HOST:-}" || -n "${DATABRICKS_TOKEN:-}" ]]; then
  die "DATABRICKS_HOST or DATABRICKS_TOKEN is set in this shell and can override the profile, which could point this script at another workspace. Unset them and run again."
fi

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
FINDINGS="$WORK/findings.tsv"
DONE_N=0; GONE_N=0; FAIL_N=0; SCHEMA_OWNED=0; OTHER_N=0; STEP_VERB="deleted"

# Helper for JSON parsing (stdlib only, isolated mode).
cat > "$WORK/h.py" <<'PY'
import json, re, sys

def load(path):
    raw = open(path).read().strip()
    return json.loads(raw) if raw else []

def strip_dev(name):
    return re.sub(r"^\[dev [^\]]*\] ", "", name)

def as_list(data, key):
    if isinstance(data, dict):
        return data.get(key) or next((v for v in data.values() if isinstance(v, list)), [])
    return data or []

cmd, args = sys.argv[1], sys.argv[2:]
if cmd == "config":
    d = json.load(open(args[0]))
    variables = d.get("variables") or {}
    def var(name):
        entry = variables.get(name) or {}
        return entry.get("value", entry.get("default"))
    print("\t".join(["catalog", str(var("catalog"))]))
    print("\t".join(["schema", str(var("schema"))]))
    print("\t".join(["target", str(d["bundle"]["target"])]))
    print("\t".join(["root", d["workspace"]["root_path"]]))
    resources = d.get("resources") or {}
    for kind in ("jobs", "pipelines"):
        for res in (resources.get(kind) or {}).values():
            print("\t".join([kind[:-1], res["name"], strip_dev(res["name"])]))
elif cmd == "jobs":
    bases = set(args[1].split(","))
    for job in as_list(load(args[0]), "jobs"):
        settings = job.get("settings") or {}
        name = settings.get("name", "")
        if strip_dev(name) not in bases:
            continue
        kinds, pause = [], {}
        for key in ("schedule", "trigger", "continuous"):
            obj = settings.get(key)
            if obj and obj.get("pause_status", "UNPAUSED") != "PAUSED":
                kinds.append(key)
                pause[key] = dict(obj, pause_status="PAUSED")
        body = json.dumps({"new_settings": pause}) if pause else "-"
        print("\t".join([str(job.get("job_id")), name, ",".join(kinds) or "none", body]))
elif cmd == "pipelines":
    bases = set(args[1].split(","))
    for p in as_list(load(args[0]), "statuses"):
        name, state = p.get("name", ""), p.get("state", "UNKNOWN")
        if state == "DELETED" or strip_dev(name) not in bases:
            continue
        print("\t".join([str(p.get("pipeline_id")), name, state]))
elif cmd == "continuous":
    spec = json.load(open(args[0])).get("spec") or {}
    print("continuous" if spec.get("continuous") else "triggered")
elif cmd == "count":
    print(len(as_list(load(args[0]), "items")))
elif cmd == "names":
    for item in as_list(load(args[0]), "items"):
        print(item.get("full_name", ""))
elif cmd == "field":
    print(json.load(open(args[0])).get(args[1]) or "")
PY

h() { python3 -I "$WORK/h.py" "$@"; }

# Read-only CLI call. Writes JSON to $1. Returns 0 if found, 1 if the object does not exist,
# exits on any other error, so a permission or auth problem is never read as "nothing there".
read_or_absent() {
  local out="$1"; shift
  local err="$WORK/read_err.txt"
  if databricks "$@" -p "$PROFILE" -o json > "$out" 2> "$err" < /dev/null; then
    return 0
  fi
  if grep -Eqi 'does not exist|doesn.t exist|not found|RESOURCE_DOES_NOT_EXIST|NOT_FOUND' "$err"; then
    return 1
  fi
  echo "ERROR: read failed for: databricks $*" >&2
  cat "$err" >&2
  exit 1
}

# Mutating CLI call with tolerance: an already-deleted object counts as done, not as a failure.
run_step() {
  local label="$1"; shift
  local err="$WORK/step_err.txt"
  if databricks "$@" -p "$PROFILE" > /dev/null 2> "$err" < /dev/null; then
    echo "  $STEP_VERB   $label"; DONE_N=$((DONE_N + 1))
  elif grep -Eqi 'does not exist|doesn.t exist|not found|RESOURCE_DOES_NOT_EXIST|NOT_FOUND' "$err"; then
    echo "  gone      $label (already deleted)"; GONE_N=$((GONE_N + 1))
  else
    echo "  FAILED    $label"; sed 's/^/            /' "$err"; FAIL_N=$((FAIL_N + 1))
  fi
}

add_row() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >> "$FINDINGS"; }
is_own() { grep -Fxq -- "$1" "$WORK/own_names.txt"; }
count_status() { awk -F'\t' -v s="$1" '$5==s' "$FINDINGS" | wc -l | tr -d ' '; }
count_billing() {
  awk -F'\t' '$5=="demo" && ($4 ~ /^YES/ || $4 ~ /^BILLING/)' "$FINDINGS" | wc -l | tr -d ' '
}

# ---- Config, from the bundle itself (same resolution as bundle deploy) -------------------------
cd "$REPO_DIR"
databricks bundle validate -t "$TARGET" -p "$PROFILE" -o json > "$WORK/validate.json" 2> "$WORK/validate.err" \
  || { cat "$WORK/validate.err" >&2; die "bundle validate failed for target '$TARGET' and profile '$PROFILE'"; }
h config "$WORK/validate.json" > "$WORK/config.tsv"

CATALOG="$(awk -F'\t' '$1=="catalog"{print $2}' "$WORK/config.tsv")"
SCHEMA="$(awk -F'\t' '$1=="schema"{print $2}' "$WORK/config.tsv")"
ROOT="$(awk -F'\t' '$1=="root"{print $2}' "$WORK/config.tsv")"
BASES="$(awk -F'\t' '$1=="job"||$1=="pipeline"{print $3}' "$WORK/config.tsv" | paste -sd, -)"
awk -F'\t' '$1=="job"||$1=="pipeline"{print $2}' "$WORK/config.tsv" > "$WORK/own_names.txt"
[[ -n "$CATALOG" && -n "$SCHEMA" ]] || die "could not read catalog and schema from databricks.yml"
[[ -n "$BASES" ]] || die "no job or pipeline found in the bundle config"
[[ "$ROOT" == */.bundle/* ]] || die "unexpected bundle root path; refusing to continue"
ROOT_SHORT="$(printf '%s' "$ROOT" | sed -E 's#^/Workspace/Users/[^/]+/#~/#')"

databricks current-user me -p "$PROFILE" -o json > "$WORK/me.json" || die "cannot authenticate with profile '$PROFILE'"
ME="$(h field "$WORK/me.json" userName)"

# ---- Inventory (read-only) -------------------------------------------------------------------
inventory() {
  : > "$FINDINGS"; : > "$WORK/jobs.tsv"; : > "$WORK/pipes.tsv"
  SCHEMA_OWNED=0; OTHER_N=0
  local f="$WORK/read.json" comment jid jname kinds body runs pid pname state mode bills detail t v n otype

  if read_or_absent "$f" catalogs get "$CATALOG"; then
    add_row catalog "$CATALOG" "kept: you create the catalog, this script never deletes it" "no" "kept"
  fi

  if read_or_absent "$f" schemas get "$CATALOG.$SCHEMA"; then
    comment="$(h field "$f" comment)"
    if [[ "$comment" == *"$DEMO_MARKER"* ]]; then
      SCHEMA_OWNED=1
      add_row schema "$CATALOG.$SCHEMA" "demo schema (marker present)" "no" "demo"
      if read_or_absent "$f" tables list "$CATALOG" "$SCHEMA"; then
        h names "$f" > "$WORK/tables.txt"
        while IFS= read -r t; do
          add_row table "$t" "in the demo schema, deleted with it" "storage only" "demo"
        done < "$WORK/tables.txt"
      fi
      if read_or_absent "$f" volumes list "$CATALOG" "$SCHEMA"; then
        h names "$f" > "$WORK/volumes.txt"
        while IFS= read -r v; do
          add_row volume "$v" "landing volume (JSON files)" "storage only" "demo"
        done < "$WORK/volumes.txt"
      fi
    else
      add_row schema "$CATALOG.$SCHEMA" "kept: exists without the demo marker, so this demo did not create it" "no" "kept"
    fi
  fi

  if read_or_absent "$f" jobs list; then
    h jobs "$f" "$BASES" > "$WORK/jobs_raw.tsv"
    while IFS=$'\t' read -r jid jname kinds body; do
      runs=0
      if read_or_absent "$WORK/runs.json" jobs list-runs --job-id "$jid" --active-only; then
        runs="$(h count "$WORK/runs.json")"
      fi
      if [[ "$runs" -gt 0 ]]; then
        bills="BILLING NOW (active run)"
      elif [[ "$kinds" != "none" ]]; then
        bills="YES (automatic runs: $kinds)"
      else
        bills="NO (manual runs only)"
      fi
      if is_own "$jname"; then detail="job $jid, this bundle"; else detail="job $jid, other deployment: not touched"; OTHER_N=$((OTHER_N + 1)); fi
      printf '%s\t%s\t%s\t%s\t%s\n' "$jid" "$jname" "$kinds" "$body" "$runs" >> "$WORK/jobs.tsv"
      add_row job "$jname" "$detail" "$bills" "demo"
    done < "$WORK/jobs_raw.tsv"
  fi

  if read_or_absent "$f" pipelines list-pipelines; then
    h pipelines "$f" "$BASES" > "$WORK/pipes_raw.tsv"
    while IFS=$'\t' read -r pid pname state; do
      read_or_absent "$WORK/pipe.json" pipelines get "$pid" || die "could not read pipeline $pid"
      mode="$(h continuous "$WORK/pipe.json")"
      if [[ "$state" =~ ^(RUNNING|STARTING|STOPPING|RECOVERING|RESETTING)$ ]]; then
        bills="BILLING NOW (update running)"
      elif [[ "$mode" == "continuous" ]]; then
        bills="YES (continuous)"
      else
        bills="NO (triggered, idle now)"
      fi
      if is_own "$pname"; then detail="pipeline $pid, state $state, this bundle"; else detail="pipeline $pid, other deployment: not touched"; OTHER_N=$((OTHER_N + 1)); fi
      printf '%s\t%s\t%s\t%s\n' "$pid" "$pname" "$state" "$mode" >> "$WORK/pipes.tsv"
      add_row pipeline "$pname" "$detail" "$bills" "demo"
    done < "$WORK/pipes_raw.tsv"
  fi

  if read_or_absent "$f" workspace get-status "$ROOT"; then
    otype="$(h field "$f" object_type)"
    if [[ "$otype" == "DIRECTORY" ]]; then
      if read_or_absent "$WORK/ls.json" workspace list "$ROOT"; then n="$(h count "$WORK/ls.json")"; else n=0; fi
      add_row folder "$ROOT_SHORT" "bundle files folder, $n item(s), no compute" "no" "demo"
    fi
  fi
}

print_inventory() {
  if [[ ! -s "$FINDINGS" ]]; then
    echo "  no demo objects found"
    return 0
  fi
  awk -F'\t' 'BEGIN { printf "  %-9s %-62s %-30s %s\n", "KIND", "NAME", "BILLS WHILE IDLE?", "DETAIL" }
              { printf "  %-9s %-62s %-30s %s\n", $1, $2, $4, $3 }' "$FINDINGS"
}

report() {
  local left bill
  left="$(count_status demo)"; bill="$(count_billing)"
  if [[ "$left" -eq 0 ]]; then
    echo "Result: no demo object is left in this workspace. Nothing bills."
  elif [[ "$bill" -eq 0 ]]; then
    echo "Result: $left demo object(s) left. None of them bills compute while idle."
  else
    echo "Result: $left demo object(s) left, $bill of them bill now or while idle."
  fi
}

# ---- Actions ---------------------------------------------------------------------------------
stop_own() {
  STEP_VERB="done"
  while IFS=$'\t' read -r jid jname kinds body runs; do
    is_own "$jname" || continue
    if [[ "$runs" -gt 0 ]]; then
      run_step "cancel active runs of $jname" jobs cancel-all-runs --job-id "$jid"
    fi
    if [[ "$body" != "-" ]]; then
      run_step "pause schedule of $jname" jobs update "$jid" --json "$body"
    fi
  done < "$WORK/jobs.tsv"
  while IFS=$'\t' read -r pid pname state mode; do
    is_own "$pname" || continue
    if [[ "$state" =~ ^(RUNNING|STARTING|STOPPING|RECOVERING|RESETTING)$ ]]; then
      run_step "stop active update of $pname" pipelines stop "$pid"
    fi
  done < "$WORK/pipes.tsv"
}

delete_own() {
  STEP_VERB="deleted"
  echo "  bundle destroy (job, pipeline, bundle files folder)"
  if databricks bundle destroy -t "$TARGET" -p "$PROFILE" --auto-approve < /dev/null; then
    echo "    ok"
  else
    echo "    FAILED: continuing with explicit deletes"; FAIL_N=$((FAIL_N + 1))
  fi

  # Anything this bundle still has after destroy (destroy failed, or state was missing).
  while IFS=$'\t' read -r jid jname kinds body runs; do
    is_own "$jname" || continue
    run_step "job $jname" jobs delete "$jid"
  done < "$WORK/jobs.tsv"
  while IFS=$'\t' read -r pid pname state mode; do
    is_own "$pname" || continue
    run_step "pipeline $pname (with its datasets)" pipelines delete "$pid" --cascade
  done < "$WORK/pipes.tsv"

  # Data: tables and volume first, then the schema (a schema can only be deleted when empty).
  if [[ "$SCHEMA_OWNED" -ne 1 ]]; then
    echo "  schema: not deleted (no demo marker on it)"
  elif [[ "$OTHER_N" -gt 0 ]]; then
    echo "  schema: NOT deleted, another deployment of this demo still uses it"
  else
    if read_or_absent "$WORK/tables.json" tables list "$CATALOG" "$SCHEMA"; then
      h names "$WORK/tables.json" > "$WORK/tables.txt"
      while IFS= read -r t; do run_step "table $t" tables delete "$t"; done < "$WORK/tables.txt"
    fi
    if read_or_absent "$WORK/volumes.json" volumes list "$CATALOG" "$SCHEMA"; then
      h names "$WORK/volumes.json" > "$WORK/volumes.txt"
      while IFS= read -r v; do run_step "volume $v" volumes delete "$v"; done < "$WORK/volumes.txt"
    fi
    run_step "schema $CATALOG.$SCHEMA" schemas delete "$CATALOG.$SCHEMA"
  fi

  if read_or_absent "$WORK/root.json" workspace get-status "$ROOT"; then
    run_step "bundle folder $ROOT_SHORT" workspace delete "$ROOT" --recursive
  fi
}

confirm_delete() {
  echo
  echo "This permanently deletes the demo objects listed above, including the tables, the landing"
  echo "volume and the event log. The catalog is kept."
  if [[ "$ASSUME_YES" -eq 1 ]]; then
    echo "--yes given: not asking."
    return 0
  fi
  [[ -t 0 ]] || die "no terminal to ask on. Re-run with --yes to delete without the prompt, or use --dry-run."
  printf 'Type DELETE to continue: '
  local answer=""
  read -r answer || true
  if [[ "$answer" != "DELETE" ]]; then
    echo "Aborted. Nothing was changed."
    exit 1
  fi
}

# ---- Main ------------------------------------------------------------------------------------
echo "Genie ZeroOps demo teardown, mode: $MODE"
echo "  profile: $PROFILE (signed in as $ME)"
echo "  target: $TARGET   schema: $CATALOG.$SCHEMA (catalog kept)   bundle folder: $ROOT_SHORT"
echo
echo "Inventory (read-only):"
inventory
print_inventory
echo
report
LEFT="$(count_status demo)"

case "$MODE" in
  dry-run)
    if [[ "$(count_billing)" -eq 0 ]]; then exit 0; else exit 2; fi
    ;;
  stop-only)
    if [[ "$LEFT" -eq 0 ]]; then exit 0; fi
    echo
    echo "Stopping active work of this bundle (nothing is deleted):"
    stop_own
    echo
    echo "After stop (read-only):"
    inventory
    print_inventory
    echo
    report
    if [[ "$(count_billing)" -eq 0 ]]; then exit 0; else exit 2; fi
    ;;
  delete)
    if [[ "$LEFT" -eq 0 ]]; then
      echo "Nothing to delete."
      exit 0
    fi
    confirm_delete
    echo
    echo "Deleting:"
    stop_own
    delete_own
    echo
    echo "Summary: deleted $DONE_N, already gone $GONE_N, failed $FAIL_N"
    echo
    echo "Re-check (read-only, proves what is left):"
    inventory
    print_inventory
    echo
    report
    if [[ "$(count_status demo)" -gt 0 ]]; then
      echo "Teardown incomplete: demo objects remain (listed above). Re-run to retry, or remove them by hand."
      exit 2
    fi
    if [[ "$FAIL_N" -gt 0 ]]; then
      echo "Teardown finished with $FAIL_N failed step(s), but the re-check finds nothing left. Check the failed steps above."
      exit 2
    fi
    echo "Teardown complete."
    exit 0
    ;;
esac
