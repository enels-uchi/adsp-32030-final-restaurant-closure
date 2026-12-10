"""
create_search_index.py: create the Atlas Search index `reviews_text` on `reviews` if it doesn't exist yet.

    python scripts/create_search_index.py [--env-file .env]

Uses the loader user (MONGODB_URI_LOADER from .env). If the cluster or the user can't manage search indexes from a
driver, the script prints the definition to paste into the Atlas UI (Atlas Search -> Create Search Index -> JSON
Editor) instead of failing. Loading data again never removes the index (load_atlas.py empties collections, it doesn't
drop them).
"""

import argparse
import json
import os
import sys

INDEX = "reviews_text"
DEFINITION = {"mappings": {"dynamic": False, "fields": {      # English stemming, as the dashboard's search expects
    "text": {"type": "string", "analyzer": "lucene.english"},
    "resp_text": {"type": "string", "analyzer": "lucene.english"},
    "restaurant_name": {"type": "string"},
}}}


def main(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument("--env-file", default=".env")
    a = p.parse_args(argv)
    from dotenv import load_dotenv
    import pymongo
    from pymongo.operations import SearchIndexModel
    load_dotenv(a.env_file)
    client = pymongo.MongoClient(os.environ["MONGODB_URI_LOADER"], serverSelectionTimeoutMS=15000)
    reviews = client[os.environ.get("MONGODB_DB", "restaurant_closure")]["reviews"]
    manual = (f"Create it in the Atlas UI: database {reviews.database.name}, collection reviews, index name {INDEX}, "
              f"JSON definition:\n{json.dumps(DEFINITION, indent=2)}")
    try:
        names = [ix["name"] for ix in reviews.list_search_indexes()]
        if INDEX in names:
            print(f"search index {INDEX} already exists")
            return 0
        reviews.create_search_index(SearchIndexModel(definition=DEFINITION, name=INDEX))
        print(f"search index {INDEX} created; it takes a minute or two to become READY")
    except Exception as e:                      # noqa: BLE001 (M0 tiers and roles vary; fall back to the UI)
        print(f"could not manage search indexes from the driver ({type(e).__name__}: {e}).\n{manual}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
