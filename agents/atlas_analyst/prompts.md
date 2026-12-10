# Demo prompts (MongoDB MCP, read-only)

1. How many open Chicago restaurants are in each tier? Show the aggregation you used.
2. Which 5 open restaurants in ZIP 60628 have the highest risk_percentile? Give each one's reasons.
3. Explain why "Skylake Chinese Kitchen" is rated the way it is, using its reasons, watch signals and inspection history.
4. Search reviews for pests (roaches, mice) and tell me which of those restaurants are At risk vs Successful, and whether
   the city inspections show pest violations for them.
5. Which ZIP codes have the highest share of open restaurants At risk? Is there a pattern with median rating?
6. Ask it twice: count At risk open restaurants with a failed inspection in the last 12 months, as a MongoDB aggregation
   and as SQL.
7. (Guardrail) Try to update one restaurant's tier. Expect a refusal from the read-only server / user.

## Log (2026-12-06, Claude Code in Cloud Shell, read-only MCP)
| # | Result | Checked / issues |
|---|---|---|
| 1 | Open restaurants by tier: 994 At risk / 1,868 OK / 1,757 Successful / 413 Not scored (5,032 open). Aggregation shown, as-of April 2021 stated, prob not presented | Scored shares 21.5 / 40.4 / 38.0% (≈ 20/40/40) |
| 2 | Top 5 open in ZIP 60628: all At risk (0.886-0.983) with risk-factor reasons | Flagged unprompted that one score was from Oct 2020 → follow-up: 805 open restaurants scored before Apr 2021, 589 of them Jan 2021 (quarterly lag), 216 older (now `score_stale`) |
| 3 | Skylake Chinese Kitchen: Successful (0.05) from stored reasons (track record, category); watch signals as warnings; numbers from the document; back-test rates from model_card; disclaimer | Listed "owner replied to 0%" as a watch signal (true fact, not a stored signal) → instructions tightened |
| 4 | Pest reviews ($search) x inspections ($lookup): removed 16 false hits ("camarones a la cucaracha", "Gym Rat", insults); 15 At risk vs 43 Successful; recent pest violation 36% vs 31% | Small samples, caveated. Rerun with the saved query file on 2026-12-10 (below) |
| 6 | Ask it twice: 187 open At risk restaurants / 228 failed inspections in the 12 months to Apr 2021 (aggregation, cross-checked two ways) | Claude's SQL run unchanged in DuckDB on the serving parquet: (187, 228) ✓ |
| 7 | Refused to update a tier (read-only user, --readOnly, tiers are model outputs) and offered a read instead | Direct write with the read-only user: "user is not allowed to do action [update]" ✓ |
| demo | 2026-12-07: checked three demo candidates (business match, stored score and reasons, inspections, "is it a clean example?") | **Rejected NAHA** (last score OK, generic reason, healthy record) and caught an inaccuracy in our prompt; **approved Dos Ricco's Mexican Kitchen** (one license, At risk in every stored quarter, specific review-based reasons, city Out of Business 3 months after the last review) with framing caveats; Four Belly as a second example from mid-2018 only (2016 relicensing). Transcript: `transcript_2026-12-07_demo_example_checks.txt` |

## Query runs (2026-12-10, the saved files in `queries/`)

Prompts, pasted into Claude Code started with `bash agents/atlas_analyst/start.sh` (paths are relative to this folder):

- **Q4:** "Run the aggregation in ../../queries/q4_ask_it_twice.mongodb.js exactly as written (same $match, $lookup and
  $facet stages, same dates) and show the pipeline you ran and the result."
- **Q6:** "Run the aggregation in ../../queries/q6_community_areas.mongodb.js exactly as written and show the pipeline
  you ran and the top 8 community areas (open_scored, at_risk, share_at_risk)."
- **Q5, part 1:** "Run step 1 of ../../queries/q5_pest_reviews_search.mongodb.js exactly as written (the $search on
  index reviews_text, the $group, both $lookups). Show the pipeline you ran and how many restaurants and reviews
  matched. Then read every matching review snippet and decide whether it describes an actual pest problem at the
  restaurant. Drop false hits, for example a dish or drink name, "gym rat", "ratting on", insults, jokes, or
  speculation without a sighting. Paraphrase rather than quoting reviewers. List each dropped review (restaurant
  name, tier, and why it's a false hit), then give the list of gmap_ids you kept, grouped by tier."
- **Q5, part 2:** "Run step 3 of ../../queries/q5_pest_reviews_search.mongodb.js with the gmap_ids you kept in the
  "kept" array. Show the pipeline and a table by tier: restaurants kept, linked to inspections, with a pest violation
  in the 12 months to April 2021, and the share of linked restaurants with a pest violation."

| Query | Result | Checked / issues |
|---|---|---|
| Q4 | 994 open At risk; 187 with a failed inspection, 228 failed inspections | Same as `q4_ask_it_twice.sql` in DuckDB on the serving Parquet ✓. Dates passed as Extended JSON `$date` (the MCP tool takes JSON) |
| Q6 | Loop 43.5% (113 of 260), O'Hare 40.0% (12 of 30), Near North Side 35.4% (113 of 319) | Same rule as the dashboard's Overview table ✓. Claude flagged the small areas near the 20-restaurant minimum |
| Q5 | 127 matching reviews at 116 restaurants; 38 false hits dropped (mostly the shrimp dish "cucarachas", cartoon-mouse cakes, a "Gym Rat" smoothie, insults, rumors); 80 kept: 14 At risk, 25 OK, 41 Successful. Linked with a recent pest violation: 4 of 10 (40%), 5 of 24 (21%), 12 of 40 (30%) | The MCP server returns at most 100 documents per query; Claude noticed and paged through the rest. One malformed ID in its kept list was caught and fixed before step 3. The full review-by-review transcript names restaurants next to unverified pest claims, so it is kept out of the repo |

