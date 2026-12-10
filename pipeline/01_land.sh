#!/usr/bin/env bash
# 01_land.sh: bronze. Create the bucket and the reviewer salt if missing, download the Google Local files (verified by
# size and gzip test), pull Chicago food inspections and community areas, and upload the job code.
#
#   bash pipeline/01_land.sh [--refresh-chicago]        (DRY_RUN=1 prints the commands only)
#
# Files that are already in the bucket are skipped, so the script can be rerun after an interruption.
source "$(dirname "$0")/lib.sh"
load_env
REFRESH=0; [ "${1:-}" = "--refresh-chicago" ] && REFRESH=1
GL_BASE="${RC_GOOGLE_LOCAL_URL:-https://mcauleylab.ucsd.edu/public_datasets/gdrive/googlelocal}"
TMP="${RC_TMP:-/tmp/rc_bronze}"; mkdir -p "$TMP"

say "bucket and salt"
exists "$B" || run gcloud storage buckets create "$B" --location="$RC_REGION"
if ! exists "$B/secrets/reviewer_salt"; then
  # random salt for hashing reviewer ids; stays in the bucket, never in the repo, never printed
  [ "$DRY_RUN" = 1 ] && echo "+ (create a random salt) | gcloud storage cp - $B/secrets/reviewer_salt" \
    || python3 -c "import secrets; print(secrets.token_hex(32))" | gcloud storage cp - "$B/secrets/reviewer_salt" -q
fi

say "Google Local reviews + metadata (one review and one meta file per state)"
for S in $RC_STATES; do
  NAME="${S#*:}"
  for T in review meta; do
    F="$T-$NAME.json.gz"; DEST="$B/bronze/google/$T/$F"
    if exists "$DEST"; then echo "already in the bucket: $DEST"; continue; fi
    if [ "$DRY_RUN" = 1 ]; then echo "+ curl -fL -C - -o $TMP/$F $GL_BASE/$F; check size + gunzip -t; gcloud storage cp $TMP/$F $DEST"; continue; fi
    WANT=$(curl -sIL "$GL_BASE/$F" | tr -d '\r' | awk 'tolower($1)=="content-length:"{n=$2} END{print n}')
    [ -n "$WANT" ] || die "can't read the size of $GL_BASE/$F"
    for TRY in 1 2 3 4 5; do                                   # the server drops long downloads: resume
      curl -fL -C - -o "$TMP/$F" "$GL_BASE/$F" && break || { echo "retry $TRY"; sleep 5; }
    done
    GOT=$(stat -c %s "$TMP/$F")
    [ "$GOT" = "$WANT" ] || die "$F is $GOT bytes, expected $WANT (truncated download)"
    gunzip -t "$TMP/$F" || die "$F fails the gzip test"
    run gcloud storage cp "$TMP/$F" "$DEST"
    rm -f "$TMP/$F"                                            # one file at a time (Cloud Shell disk is small)
  done
done

say "Chicago food inspections (SODA API)"
if [ "$REFRESH" = 0 ] && exists "$B/bronze/food_inspections/city=chicago/food_inspections_*.json.gz"; then
  echo "already in the bucket (use --refresh-chicago for a new pull)"
else
  run python3 "$REPO/scripts/ingest_chicago.py" --dataset food_inspections --out-dir "$TMP"
  run gcloud storage cp "$TMP"/food_inspections_* "$B/bronze/food_inspections/city=chicago/"
fi

say "Chicago community areas (GeoJSON, used when loading Atlas)"
CA="$B/bronze/community_areas/community_areas.geojson"
if exists "$CA"; then echo "already in the bucket: $CA"
elif [ "$DRY_RUN" = 1 ]; then echo "+ curl Chicago community areas (igwz-8jzy) GeoJSON | gcloud storage cp - $CA"
else
  for URL in "https://data.cityofchicago.org/resource/igwz-8jzy.geojson?\$limit=200" \
             "https://data.cityofchicago.org/api/geospatial/igwz-8jzy?method=export&format=GeoJSON"; do
    curl -fsSL "$URL" -o "$TMP/community_areas.geojson" && \
      python3 -c "import json,sys; n=len(json.load(open(sys.argv[1]))['features']); assert n == 77, n" \
        "$TMP/community_areas.geojson" && break
    rm -f "$TMP/community_areas.geojson"
  done
  [ -f "$TMP/community_areas.geojson" ] || die "community areas download failed; download dataset igwz-8jzy as GeoJSON from data.cityofchicago.org and upload it to $CA"
  run gcloud storage cp "$TMP/community_areas.geojson" "$CA"
fi

say "job code"
run gcloud storage cp "$REPO"/jobs/*.py "$B/code/"
echo; echo "bronze ready in $B/bronze"
