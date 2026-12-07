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

## Log
(record date, prompt, what Claude did, whether the number matched, and anything it got wrong)
