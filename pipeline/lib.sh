# Shared helpers for the pipeline scripts. Sourced, not run.
#
# Settings come from the repo's .env (RC_* keys; see .env.example). Only RC_* keys are exported to the shell; the
# Atlas connection strings stay in .env and are read by the Python scripts themselves, never printed.

set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE="${RC_ENV_FILE:-$REPO/.env}"
DRY_RUN="${DRY_RUN:-0}"
LOG_DIR="${RC_LOG_DIR:-$HOME/rc_logs}"

die() { echo "ERROR: $*" >&2; exit 1; }
say() { echo; echo "== $*"; }

load_env() {
  [ -f "$ENV_FILE" ] || die "missing $ENV_FILE (copy .env.example to .env and fill it in)"
  python3 -c "import dotenv" 2>/dev/null || die "python-dotenv missing: pip install -r requirements.txt"
  # parse with python-dotenv (values such as connection strings contain & and ? and must not be sourced by bash)
  eval "$(python3 - "$ENV_FILE" <<'PY'
import shlex, sys
from dotenv import dotenv_values
for k, v in dotenv_values(sys.argv[1]).items():
    if k.startswith("RC_") and v is not None:
        print(f"export {k}={shlex.quote(v)}")
PY
)"
  : "${RC_BUCKET:?set RC_BUCKET in .env, e.g. gs://my-restaurant-closure}"
  RC_BUCKET="${RC_BUCKET%/}"
  RC_REGION="${RC_REGION:-us-central1}"
  RC_ZONE="${RC_ZONE:-us-central1-a}"
  RC_CLUSTER="${RC_CLUSTER:-rc-spark}"
  RC_WORKERS="${RC_WORKERS:-4}"
  RC_MACHINE="${RC_MACHINE:-n2-standard-2}"
  RC_STATES="${RC_STATES:-IL:Illinois WI:Wisconsin IN:Indiana MI:Michigan OH:Ohio}"
  RC_MATCH_QC_BACKEND="${RC_MATCH_QC_BACKEND:-claude-code}"
  RC_SECRET="${RC_SECRET:-rc-mongo-reader}"
  RC_SERVICE="${RC_SERVICE:-rc-dashboard}"
  B="$RC_BUCKET"
  mkdir -p "$LOG_DIR"
  [ -n "${RC_PROJECT:-}" ] && [ "$DRY_RUN" != 1 ] && gcloud config set project "$RC_PROJECT" >/dev/null 2>&1 || true
}

# run <command...>: print it, then run it (or only print it with DRY_RUN=1). Output also goes to $LOG_DIR/run.log.
run() {
  printf '+ %s\n' "$(printf '%q ' "$@")"
  [ "$DRY_RUN" = 1 ] && return 0
  "$@" 2>&1 | tee -a "$LOG_DIR/run.log"
}

# exists <gs://path>: true if the object or folder exists
exists() { [ "$DRY_RUN" != 1 ] && gcloud storage ls "$1" >/dev/null 2>&1; }

# submit <job.py> [gcloud flags ...] -- [job arguments ...]
# Runs a Spark job on the cluster and waits; a failed job (including a failed hard check) stops the script.
submit() {
  local job="$1"; shift
  local flags=()
  while [ $# -gt 0 ] && [ "$1" != "--" ]; do flags+=("$1"); shift; done
  [ "${1:-}" = "--" ] && shift
  run gcloud dataproc jobs submit pyspark "$B/code/$job" --cluster "$RC_CLUSTER" --region "$RC_REGION" \
    ${flags[@]+"${flags[@]}"} -- "$@"
}
