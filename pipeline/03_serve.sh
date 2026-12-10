#!/usr/bin/env bash
# 03_serve.sh: serving. Copy gold/serving locally, load MongoDB Atlas (size checked before writing, counts after),
# create the Atlas Search index if it's missing, and optionally deploy the dashboard to Cloud Run.
#
#   bash pipeline/03_serve.sh                 # load Atlas
#   bash pipeline/03_serve.sh --check         # build the documents and report sizes; write nothing to Atlas
#   bash pipeline/03_serve.sh --deploy        # load Atlas, then deploy the dashboard
#   DRY_RUN=1 bash pipeline/03_serve.sh       # print the commands only
source "$(dirname "$0")/lib.sh"
load_env
CHECK=0; DEPLOY=0
for a in "$@"; do case "$a" in --check) CHECK=1 ;; --deploy) DEPLOY=1 ;; *) die "unknown option $a" ;; esac; done
CACHE="${RC_SERVING_CACHE:-$HOME/serving_cache}"
CA_LOCAL="$CACHE/community_areas.geojson"

say "copy gold/serving to $CACHE"
run mkdir -p "$CACHE"
run gcloud storage rsync -r --delete-unmatched-destination-objects "$B/gold/serving" "$CACHE"
if exists "$B/bronze/community_areas/community_areas.geojson" || [ "$DRY_RUN" = 1 ]; then
  run gcloud storage cp "$B/bronze/community_areas/community_areas.geojson" "$CA_LOCAL"
  CA_ARGS=(--community-areas "$CA_LOCAL")
else
  echo "no community areas file in bronze (run 01_land.sh); restaurants get ZIP codes only"
  CA_ARGS=()
fi

say "load MongoDB Atlas (loader user from .env)"
EXTRA=(); [ "$CHECK" = 1 ] && EXTRA=(--dry-run)
run python3 "$REPO/scripts/load_atlas.py" --serving "$CACHE" --env-file "$ENV_FILE" \
  ${CA_ARGS[@]+"${CA_ARGS[@]}"} ${EXTRA[@]+"${EXTRA[@]}"}
if [ "$CHECK" = 0 ]; then
  say "Atlas Search index reviews_text"
  run python3 "$REPO/scripts/create_search_index.py" --env-file "$ENV_FILE"
fi

if [ "$DEPLOY" = 1 ]; then
  say "dashboard on Cloud Run (read-only connection string from Secret Manager)"
  if [ "$DRY_RUN" = 1 ] || ! gcloud secrets describe "$RC_SECRET" >/dev/null 2>&1; then
    # the value goes from .env straight into Secret Manager; it is never printed
    printf '+ (MONGODB_URI_READER from .env) | gcloud secrets create %s --data-file=-\n' "$RC_SECRET"
    if [ "$DRY_RUN" != 1 ]; then
      python3 -c "import sys, dotenv; sys.stdout.write(dotenv.dotenv_values(sys.argv[1])['MONGODB_URI_READER'])" "$ENV_FILE" \
        | gcloud secrets create "$RC_SECRET" --data-file=- --replication-policy=automatic
    fi
  fi
  run gcloud run deploy "$RC_SERVICE" --source "$REPO/app" --region "$RC_REGION" \
    --set-secrets "MONGODB_URI=$RC_SECRET:latest" --max-instances 2 --allow-unauthenticated
fi
echo; echo "Serving done. Check the counts printed above against the gold_serving report in $B/validation/."
