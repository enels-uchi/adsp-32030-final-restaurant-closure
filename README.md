# Early Warning Signals of Restaurant Closure

Flagging at-risk restaurants **one to two years ahead** from public Google reviews and Chicago food inspection data.
Spark on Dataproc builds the signals and the model, MongoDB Atlas serves them, and Claude reads them through the
MongoDB MCP server.

ADSP 32030 Scalable Data Systems & AI Pipelines · final project · Eric Nelson

**Live dashboard:** https://rc-dashboard-708218020868.us-central1.run.app (read-only; data as of April 2021)
Live through December 2026 (hosted on a Google Cloud trial).

---

## The problem

Operations and finance leaders at multi-unit restaurant groups see trouble late: financial reports lag, while
customers signal it earlier in public reviews that no one reads at scale. In Illinois, **18.2%** of restaurants with
a known status are permanently closed.

**Question:** which review signals warn that a restaurant is at risk of closing, and how early? A good answer lets an
operator review at-risk locations while a turnaround is still possible and make better invest-or-exit decisions.

**Answer (2017 back-test):** restaurants ranked **At risk** (riskiest 20%) closed 13–24 months later at **16.9%**,
versus **3.2%** for **Successful** ones, about **5×**. City inspection data adds a small, consistent lift on top of
reviews.

## Architecture

```mermaid
flowchart LR
  subgraph SRC[Sources]
    GL[Google Local<br/>10 gz JSON files, 5 states]
    SODA[Chicago Data Portal<br/>SODA API]
  end
  subgraph GCS["Cloud Storage bucket"]
    B[(bronze<br/>raw files)]
    S[(silver<br/>Parquet)]
    G[(gold<br/>Parquet)]
    SV[(serving<br/>6 Chicago tables)]
  end
  subgraph DP[Spark on Dataproc]
    P[parse_raw]
    SI[silver_inspections]
    BM[business_month]
    GI[gold_inspections]
    MT[gold_model_table → train_lr → score_tiers]
    GS[gold_serving]
  end
  AG{{Claude match QC agent}}
  ATLAS[(MongoDB Atlas<br/>+ Atlas Search)]
  DUCK[(DuckDB)]
  APP[Streamlit on Cloud Run]
  MCP[Claude Code + MongoDB MCP<br/>read-only]

  GL --> B
  SODA -->|ingest_chicago.py| B
  B --> P --> S
  B --> SI --> S
  SI <--> AG
  S --> BM --> G
  S --> GI --> G
  G --> MT --> G
  G --> GS --> SV
  SV -->|load_atlas.py| ATLAS
  SV --> DUCK
  ATLAS --> APP
  ATLAS --> MCP
  DUCK -. ask it twice .- MCP
```

| Layer | Tool | Job | Why this tool |
|---|---|---|---|
| Ingest + land | Cloud Storage (GCS) | Raw files exactly as delivered (bronze), checked by byte size and gzip test | Cheap, durable object store; every layer lives in one bucket |
| Transform | **Spark** on Dataproc 2.2 | Parse 89M reviews, clean and link inspections, monthly signals, model table, logistic regression, tiers, serving tables | 27 GB of JSON doesn't fit in one machine's memory; per-restaurant window functions over 2016–2021 |
| AI step | **Claude** (match QC agent) | Decides the 2,164 Google ↔ inspection pairs the matching rules can't | Reads names and addresses like a person would; checked against hand labels |
| Serve | **MongoDB Atlas** + Atlas Search | One document per Chicago restaurant, its inspections and recent reviews; full-text search on reviews | Documents fit the per-restaurant access pattern; search over review text |
| Check | **DuckDB** | SQL over the same serving Parquet | Independent engine for "ask it twice" checks |
| Use | Streamlit (Cloud Run), **Claude + MongoDB MCP** | Dashboard; questions in plain English over the database | Both read-only; Claude shows the query it ran |

Every Spark job ends with **hard checks that fail the run** (row conservation, unique keys, value ranges, no labels
after the cut-off, counts after the Atlas load). Reports go to `validation/` in the bucket.

## Data sources

The data isn't in this repository. Download it from the sources below.

| Source | Size | How it's obtained | Terms |
|---|---|---|---|
| **Google Local reviews + metadata** (McAuley Lab, UC San Diego, 2021): Illinois, Wisconsin, Indiana, Michigan, Ohio | ~90M reviews (89M after de-duplication), 704K businesses; 10 gzipped JSON files, 6.9 GB (~27 GB uncompressed) | Public download from mcauleylab.ucsd.edu/public_datasets/gdrive/googlelocal, verified by byte size and gzip test | Research use. Reviewer names are dropped and IDs replaced by a salted hash at parse time |
| **Chicago Food Inspections** (City of Chicago Data Portal, `4ijn-s7e5`) | 319,105 inspections, 2010–2026 | SODA API, `scripts/ingest_chicago.py` (no key needed) | City of Chicago Data Portal terms; disclaimer below |
| **Chicago Community Areas** (City of Chicago Data Portal, `igwz-8jzy`) | 77 boundaries (GeoJSON) | Portal download, used by `scripts/load_atlas.py --community-areas` | City of Chicago Data Portal terms |

Google Local data is cited as the dataset requests:
Jiacheng Li, Jingbo Shang and Julian McAuley, "UCTopic: Unsupervised Contrastive Learning for Phrase Representations
and Topic Mining", ACL 2022; An Yan, Zhankui He, Jiacheng Li, Tianyang Zhang and Julian McAuley, "Personalized
Showcases: Generating Multi-Modal Explanations for Recommendations", SIGIR 2023.

**What makes the data hard:**
- A silently truncated download.
- Google statuses mixed with opening hours.
- No closure date, so the last review month is used (73% confirmed by the city's "Out of Business" record, median 4 months later).
- Collection tails off after April 2021.
- Google and city records share no key, so they're matched by address + 75 m rules and then the Claude agent (87.9% of Chicago restaurants linked).
- The city changed its inspection procedure in July 2018.
- Google usage grew 3.5× in 2017 (drift).

## Method and results

- **Unit:** restaurant × quarterly scoring month (1.79M rows, 5 states); features use data up to that month only.
- **Target:** the restaurant closes **13–24 months** after the scoring month (signals turn 12–18 months out; the final
  year is too late to act).
- **Features:** 21 review features (3/6/12-month volume and ratings, 1–2★ share, owner responses, volume vs similar
  restaurants) + 9 inspection features (fail rate, complaint inspections, No Entry, recency), Chicago only.
- **Split by time:** train ≤ 2015, validation 2016 (purged), test 2017, all before COVID.
- **Model:** logistic regression (Spark MLlib). Gradient-boosted trees were tried and scored lower on test.

| Model | Test ROC-AUC (2017) |
|---|---|
| Chicago, reviews + inspections | **0.696** |
| Chicago, reviews only | 0.682 |
| 5 states, reviews only | 0.644 |

- **Tiers:** ranked within each month (scores drift up as Google usage grows): At risk = riskiest 20%, OK = next 40%,
  Successful = remaining 40%. The cut-offs are where the validation-year closure rate jumps.
- **Back-test (2017, never used for tuning):** At risk 16.9% closed, OK 7.8%, Successful 3.2%; the top 20% catches
  40% of closures.

## Repository layout

| Path | What it holds |
|---|---|
| `jobs/` | Spark jobs, run in order on Dataproc (each file's docstring has its exact command) |
| `agents/match_qc/` | Claude match QC agent: instructions (`SKILL.md`), output schema, hand-label sheets |
| `agents/atlas_analyst/` | Claude Code + MongoDB MCP setup (read-only), its instructions (`CLAUDE.md`) and prompts |
| `queries/` | Six queries (Spark SQL, DuckDB SQL, MQL, Atlas Search) with results and checks; see `queries/README.md` |
| `pipeline/` | End-to-end run scripts: `01_land.sh`, `02_spark.sh`, `03_serve.sh`, `run_all.sh` (settings from `.env`) |
| `scripts/` | Ingest from the city portal, portal metadata check, Atlas load and search index, demo helpers |
| `app/` | Streamlit dashboard and Dockerfile for Cloud Run |
| `notebooks/` | EDA: Illinois reviews, first result, Chicago inspections (`.ipynb` with HTML exports) |
| `tests/` | pytest suite: local Spark on synthetic data, DuckDB, mongomock, Streamlit AppTest, pipeline dry runs |

## How to run

The whole pipeline runs from three scripts in `pipeline/`, chained by `run_all.sh`. Every step stops at the first
failure, and every Spark job ends with hard checks that fail the run.

```bash
pip install -r requirements.txt
cp .env.example .env                  # fill in your accounts (see "Set up your own accounts" below)
pytest -q                             # local test suite, no cloud access (Spark tests need Java 17)
bash pipeline/run_all.sh --dry-run    # print every command first
bash pipeline/run_all.sh              # run it: about 1.5-2 hours, mostly Spark
```

| Script | What it does |
|---|---|
| `pipeline/01_land.sh` | Bronze: creates the bucket and a private reviewer salt if missing; downloads the 10 Google Local files (resumed, checked by size and gzip test); pulls Chicago inspections and community areas; uploads the job code. Files already in the bucket are skipped |
| `pipeline/02_spark.sh` | Creates the Dataproc cluster, runs the jobs in order, and deletes the cluster at the end: `parse` (one job per state) → `business_month` → `silver` (inspections + links) → `match_qc` (Claude agent, runs locally) → `silver_agent` (adds the agent's links) → `gold_inspections` → `model_table` → `train` → `compare` → `distribution` → `tiers` → `serving`. Run part of it with `--only <step,...>` or `--from <step>` |
| `pipeline/03_serve.sh` | Copies the serving tables, loads MongoDB Atlas (size checked before writing, counts after), creates the Atlas Search index if it's missing. `--check` builds the documents without writing; `--deploy` also deploys the dashboard to Cloud Run |

Each job's docstring in `jobs/` documents its inputs, outputs and checks.

**Afterwards:**

```bash
bash agents/atlas_analyst/start.sh                    # Claude Code + MongoDB MCP server, read-only
python queries/run_duckdb.py                          # DuckDB queries (see queries/README.md)
streamlit run app/streamlit_app.py                    # dashboard locally
```

### Set up your own accounts

**Google Cloud.**
1. Create a project. Free trial credits are enough; don't upgrade to a paid billing account.
2. Enable the APIs: `gcloud services enable dataproc.googleapis.com storage.googleapis.com run.googleapis.com cloudbuild.googleapis.com artifactregistry.googleapis.com secretmanager.googleapis.com`.
3. Put the project ID and a new bucket name (`gs://...`) in `.env` as `RC_PROJECT` and `RC_BUCKET`. `01_land.sh` creates the bucket.
4. Cloud Shell works well: `gcloud` is already signed in, and `curl`, Python and Java are available.
5. If the dashboard deploy fails at the image push, grant the default compute service account `roles/artifactregistry.writer` and `roles/logging.logWriter`.

**MongoDB Atlas** (free M0 cluster, 512 MB).
1. Create a cluster.
2. Under Database Access, add two users:
   - `rc_loader`: role *readWrite* on database `restaurant_closure`.
   - `rc_reader`: role *read* on `restaurant_closure`.
3. Under Network Access, allow the IP you load from. The Cloud Run dashboard needs `0.0.0.0/0` because its address changes.
4. Copy both connection strings (Connect → Drivers) into `.env` as `MONGODB_URI_LOADER` and `MONGODB_URI_READER`.
5. `03_serve.sh` creates the Atlas Search index `reviews_text`. If your cluster doesn't allow that from a driver, it prints the JSON definition to paste into Atlas Search → Create Search Index.

**Claude** (for the match QC agent and the MCP analyst).
- Install Claude Code and sign in once (`claude`). The agent runs headless under that login (`RC_MATCH_QC_BACKEND=claude-code`).
- The alternative is the Anthropic API: set `RC_MATCH_QC_BACKEND=api` and export `ANTHROPIC_API_KEY` in your shell. Never write the key to a file.
- The agent's answers are cached, so a rerun only sends new pairs (about 2,100 pairs the first time).
- The MCP analyst needs Node.js for `npx mongodb-mcp-server`.

**Costs.**
- The cluster is deleted after every run and stops itself after an hour idle.
- Cloud Run scales to zero.
- Atlas M0 is free.
- One full run uses a small part of the trial credits.

## Controls and privacy

- No keys, passwords or connection strings in the repo: `.env` is git-ignored; the reviewer salt stays in a private
  bucket path; the dashboard reads its connection string from Secret Manager.
- The dashboard and Claude use a **read-only** database user. The MCP server runs with `--readOnly`, and writes are
  refused at the database ("not allowed to do action [update]").
- No reviewer names or IDs anywhere (salted hashes only). Scores are statistical estimates for research, not
  judgments about any business.

## City of Chicago disclaimer

This site provides applications using data that has been modified for use from its original source,
www.cityofchicago.org, the official website of the City of Chicago. The City of Chicago makes no claims as to the
content, accuracy, timeliness, or completeness of any of the data provided at this site. The data provided at this site
is subject to change at any time. It is understood that the data provided at this site is being used at one's own risk.

## License

Code: MIT (see `LICENSE`). The data is not covered by this license; it stays under its sources' terms.
