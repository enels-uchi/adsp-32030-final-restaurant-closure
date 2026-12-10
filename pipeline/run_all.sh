#!/usr/bin/env bash
# run_all.sh: the whole pipeline, end to end: bronze (01_land) -> Spark on Dataproc (02_spark) -> Atlas (03_serve).
#
#   bash pipeline/run_all.sh              # run everything (about 1.5-2 hours, mostly Spark)
#   bash pipeline/run_all.sh --dry-run    # print every command without running anything
#   bash pipeline/run_all.sh --deploy     # also deploy the dashboard to Cloud Run at the end
#
# Each script stops at the first failure; rerunning skips files that are already in the bucket (01) and can resume
# from a step (02_spark.sh --from <step>).
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
DEPLOY=()
for a in "$@"; do
  case "$a" in
    --dry-run) export DRY_RUN=1 ;;
    --deploy) DEPLOY=(--deploy) ;;
    *) echo "unknown option $a" >&2; exit 1 ;;
  esac
done
bash "$HERE/01_land.sh"
bash "$HERE/02_spark.sh"
bash "$HERE/03_serve.sh" ${DEPLOY[@]+"${DEPLOY[@]}"}
echo; echo "Pipeline finished. Start Claude over the database with: bash agents/atlas_analyst/start.sh"
