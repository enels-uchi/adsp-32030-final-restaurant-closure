#!/usr/bin/env bash
# Start Claude Code with the MongoDB MCP server (read-only user). Run from anywhere:  bash agents/atlas_analyst/start.sh
# The connection string is read from the repo's .env (MONGODB_URI_READER) into this process only; it is never written
# to a config file or printed.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
ENV_FILE="$HERE/../../.env"
[ -f "$ENV_FILE" ] || { echo "missing $ENV_FILE (copy .env.example to .env)"; exit 1; }
MDB_MCP_CONNECTION_STRING="$(python3 -c "import sys, dotenv; print(dotenv.dotenv_values(sys.argv[1])['MONGODB_URI_READER'])" "$ENV_FILE")"
export MDB_MCP_CONNECTION_STRING
cd "$HERE"
exec claude "$@"
