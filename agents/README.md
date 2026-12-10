# Claude agents

Two agents, with different jobs and different controls.

| | Match QC agent (`match_qc/`) | Atlas analyst (`atlas_analyst/`) |
|---|---|---|
| Where it runs | Inside the pipeline, between two runs of `jobs/silver_inspections.py` | On top of the serving database, for questions in plain English |
| What it does | Decides whether an uncertain Google restaurant and a city inspection record are the same business: yes / no, a confidence and a reason | Answers questions over MongoDB Atlas through the MongoDB MCP server and shows the query it ran |
| How it's called | `match_qc.py` calls Claude Code non-interactively (`claude -p`), 50 pairs per call; an Anthropic API backend is the production path | `start.sh` starts Claude Code with the MCP server defined in `.mcp.json` |
| Instructions | `SKILL.md` (fixed decision rules) and `schema.json` (enforced JSON answer) | `CLAUDE.md`: schema, facts it must not guess, how to answer, the City disclaimer |
| Controls | No tools; never sees the rules' score or reason code; every answer cached by a hash of prompt version, model and pair, so reruns are repeatable; only "same business" answers with confidence ≥ 0.75 become links; the 121 low-confidence answers are left for manual review | Read-only at three layers: instructions, the MCP server's `--readOnly` flag, and a read-only database user (writes are refused: "not allowed to do action [update]"). The connection string is read from `.env` into the process only |
| How it was checked | 50 hand-labeled pairs: 49 agree (98%) after re-checking the labels; re-checked 100 random links the rules had made: 100 confirmed. Added 349 links (+189 restaurants, 5,953 linked = 87.9% of Chicago) | "Ask it twice": its answer matches DuckDB on the serving Parquet (187 = 187); every result in `prompts.md` lists what was checked |
| Files | `match_qc.py`, `SKILL.md`, `schema.json`, `label_sheet_50_filled_manual.csv` (blind labels), `label_sheet_50_adjudicated.csv` (after review) | `.mcp.json`, `CLAUDE.md`, `start.sh`, `prompts.md`, `transcript_2026-12-07_demo_example_checks.txt` |
