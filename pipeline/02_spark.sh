#!/usr/bin/env bash
# 02_spark.sh: silver -> gold -> serving on Dataproc. Creates the cluster, runs the jobs in order, stops at the first
# failed job (every job ends with hard checks that fail the run), and deletes the cluster at the end.
#
#   bash pipeline/02_spark.sh                      # every step
#   bash pipeline/02_spark.sh --only serving       # one or more steps, comma separated
#   bash pipeline/02_spark.sh --from tiers         # a step and everything after it
#   KEEP_CLUSTER=1 bash pipeline/02_spark.sh ...   # leave the cluster running afterwards
#   DRY_RUN=1 bash pipeline/02_spark.sh            # print the commands only
#
# Steps: parse business_month silver match_qc silver_agent gold_inspections model_table train compare distribution
#        tiers serving
source "$(dirname "$0")/lib.sh"
load_env
STEPS=(parse business_month silver match_qc silver_agent gold_inspections model_table train compare distribution tiers serving)
ONLY=""; FROM=""
while [ $# -gt 0 ]; do
  case "$1" in
    --only) ONLY=",$2,"; shift 2 ;;
    --from) FROM="$2"; shift 2 ;;
    *) die "unknown option $1" ;;
  esac
done
for s in ${ONLY//,/ } $FROM; do [[ " ${STEPS[*]} " == *" $s "* ]] || die "unknown step '$s' (steps: ${STEPS[*]})"; done
started=0; [ -z "$FROM" ] && started=1
want() {                                   # should step $1 run?
  [ "$1" = "$FROM" ] && started=1
  if [ -n "$ONLY" ]; then [[ "$ONLY" == *",$1,"* ]]; else [ "$started" = 1 ]; fi
}
PY_COMMON="--py-files=$B/code/model_common.py"
STATE_LIST=$(for S in $RC_STATES; do printf '%s,' "${S%%:*}"; done); STATE_LIST="${STATE_LIST%,}"

say "upload job code"
run gcloud storage cp "$REPO"/jobs/*.py "$B/code/"

say "cluster $RC_CLUSTER ($RC_WORKERS x $RC_MACHINE)"
if [ "$DRY_RUN" = 1 ] || ! gcloud dataproc clusters describe "$RC_CLUSTER" --region "$RC_REGION" >/dev/null 2>&1; then
  run gcloud dataproc clusters create "$RC_CLUSTER" --region "$RC_REGION" --zone "$RC_ZONE" \
    --image-version 2.2-debian12 --master-machine-type "$RC_MACHINE" --worker-machine-type "$RC_MACHINE" \
    --num-workers "$RC_WORKERS" --master-boot-disk-size 50 --worker-boot-disk-size 100 --max-idle 1h
fi
cleanup() {
  if [ "${KEEP_CLUSTER:-0}" != 1 ]; then
    say "delete cluster $RC_CLUSTER"
    run gcloud dataproc clusters delete "$RC_CLUSTER" --region "$RC_REGION" --quiet || true
  else
    echo "cluster $RC_CLUSTER left running (it stops itself after 1 hour idle)"
  fi
}
trap cleanup EXIT

INSP=""
inspections_file() {                       # newest bronze pull of the Chicago food inspections
  if [ "$DRY_RUN" = 1 ]; then echo "$B/bronze/food_inspections/city=chicago/food_inspections_YYYY-MM-DD.json.gz"; return; fi
  gcloud storage ls "$B/bronze/food_inspections/city=chicago/food_inspections_*.json.gz" | sort | tail -1
}

if want parse; then
  say "parse: bronze JSON -> silver Parquet, one state per job"
  for S in $RC_STATES; do
    ST="${S%%:*}"; NAME="${S#*:}"
    submit parse_raw.py -- --reviews "$B/bronze/google/review/review-$NAME.json.gz" \
      --meta "$B/bronze/google/meta/meta-$NAME.json.gz" --state "$ST" --out "$B/silver" \
      --report-out "$B/validation" --salt-file "$B/secrets/reviewer_salt"
  done
fi
if want business_month; then
  say "business_month: restaurant x month signals"
  submit business_month.py -- --silver "$B/silver" --gold "$B/gold" --report-out "$B/validation"
fi
if want silver; then
  say "silver_inspections: clean inspections, link them to Google restaurants"
  INSP=$(inspections_file)
  submit silver_inspections.py -- --inspections "$INSP" --silver "$B/silver" --report-out "$B/validation"
fi
if want match_qc; then
  say "match QC agent: Claude decides the uncertain pairs (runs here, not on the cluster; answers are cached)"
  run python3 "$REPO/agents/match_qc/match_qc.py" --input "$B/silver/link_review_candidates/city=chicago" \
    --out "$B/silver/link_review/city=chicago" --backend "$RC_MATCH_QC_BACKEND"
fi
if want silver_agent; then
  say "silver_inspections again, with the agent's accepted links"
  INSP=${INSP:-$(inspections_file)}
  submit silver_inspections.py -- --inspections "$INSP" --silver "$B/silver" --report-out "$B/validation" \
    --agent-review "$B/silver/link_review/city=chicago/link_review.parquet" --agent-min-confidence 0.75
fi
if want gold_inspections; then
  say "gold_inspections: inspection features, Google vs city closure check"
  submit gold_inspections.py -- --silver "$B/silver" --gold "$B/gold" --report-out "$B/validation"
fi
if want model_table; then
  say "gold_model_table: features + label + split per restaurant-quarter"
  submit gold_model_table.py -- --gold "$B/gold" --silver "$B/silver" --report-out "$B/validation" --state "$STATE_LIST"
fi
if want train; then
  say "train: logistic regression (Chicago with inspections, Chicago reviews only, all states reviews only)"
  submit train_lr.py "$PY_COMMON" -- --gold "$B/gold" --features reviews_insp --population chicago --report-out "$B/validation"
  submit train_lr.py "$PY_COMMON" -- --gold "$B/gold" --features reviews --population chicago --report-out "$B/validation"
  submit train_lr.py "$PY_COMMON" -- --gold "$B/gold" --features reviews --population all --report-out "$B/validation"
  if [ "${RC_TRAIN_GBT:-0}" = 1 ]; then          # optional comparison; slower and not used for serving
    submit train_gbt.py "$PY_COMMON" -- --gold "$B/gold" --features reviews_insp --population chicago --report-out "$B/validation"
  fi
fi
if want compare; then
  say "compare_models: ROC-AUC table"
  submit compare_models.py -- --gold "$B/gold" --report-out "$B/validation"
fi
if want distribution; then
  say "score_distribution: decile lift (evidence for the tier cut-offs)"
  submit score_distribution.py -- --gold "$B/gold" --model lr_reviews_insp_chicago --model lr_reviews_all \
    --report-out "$B/validation"
fi
if want tiers; then
  say "score_tiers: tiers ranked within each month + back-test"
  for M in lr_reviews_insp_chicago lr_reviews_all; do
    submit score_tiers.py "$PY_COMMON" -- --gold "$B/gold" --model "$M" --report-out "$B/validation"
  done
fi
if want serving; then
  say "gold_serving: the six Chicago serving tables"
  submit gold_serving.py "--py-files=$B/code/model_common.py,$B/code/train_lr.py" -- --gold "$B/gold" \
    --silver "$B/silver" --validation "$B/validation" --report-out "$B/validation"
fi
echo; echo "Spark steps done. Reports: $B/validation/   Log: $LOG_DIR/run.log"
