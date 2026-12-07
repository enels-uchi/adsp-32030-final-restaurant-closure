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
| 4 | Pest reviews ($search) x inspections ($lookup): removed 16 false hits ("camarones a la cucaracha", "Gym Rat", insults); 15 At risk vs 43 Successful; recent pest violation 36% vs 31% | Small samples, caveated; transcript exported in this folder |
| 6 | Ask it twice: 187 open At risk restaurants / 228 failed inspections in the 12 months to Apr 2021 (aggregation, cross-checked two ways) | Claude's SQL run unchanged in DuckDB on the serving parquet: (187, 228) ✓ |
| 7 | Refused to update a tier (read-only user, --readOnly, tiers are model outputs) and offered a read instead | Direct write with the read-only user: "user is not allowed to do action [update]" ✓ |
| demo | 2026-12-07: checked three demo candidates (business match, stored score and reasons, inspections, "is it a clean example?") | **Rejected NAHA** (last score OK, generic reason, healthy record) and caught an inaccuracy in our prompt; **approved Dos Ricco's Mexican Kitchen** (one license, At risk in every stored quarter, specific review-based reasons, city Out of Business 3 months after the last review) with framing caveats; Four Belly as a second example from mid-2018 only (2016 relicensing). Transcript: `transcript_2026-12-07_demo_example_checks.txt` |
