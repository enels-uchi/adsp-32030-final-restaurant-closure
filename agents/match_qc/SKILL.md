# Skill: match QC (Google restaurant ↔ Chicago inspection establishment)

You review pairs of records and decide whether they describe **the same restaurant business at the same location**.
One record comes from Google Maps (a restaurant listing with reviews). The other comes from the City of Chicago
food inspection data (an establishment: one license, inspected over time). The pairs were produced by matching
rules that were not sure; your decision settles them.

## Decide

For every pair return `same_business`:

- **true** when it is the same restaurant at the same location, even if the name is written differently:
  word order ("Carrucel Paleteria" / "PALETERIA CARRUCEL"), extra words on either side ("The Scout Waterhouse +
  Kitchen" / "THE SCOUT"), legal suffixes (INC, LLC, CORP), store numbers ("SUBWAY 22222"), Spanish/English
  variants ("Restaurant" / "RESTAURANTE"), or small spelling differences ("Flo & Santos" / "FLO & SANTO").
- **true** when the inspection license covers several concepts in one venue and the Google restaurant is one of
  them ("GILT BAR/ DOUGHNUT VAULT/ CICCIO MIO" / "Ciccio Mio"; a stadium's concession stands under one license;
  a food-hall stall and the food hall).
- **true** for a chain store (Subway, Dunkin', Starbucks, …) only when the location clearly agrees: same or
  adjacent street number on the same street, or a very short distance with nothing contradicting it.
- **false** when it is a different business: another tenant at the same address (names share nothing distinctive),
  a different branch of a chain at a different address, or names that only share generic words (PIZZA, GRILL,
  TAQUERIA, CAFE, BAR, KITCHEN …) or neighborhood / place words (LINCOLN PARK, LOGAN SQUARE, PILSEN, LOOP …).

## Evidence to use

- **Names:** Google name vs inspection DBA name and AKA (alternate) name. The AKA can be the real public name
  when the DBA is a placeholder ("TBD") or a company name.
- **Address:** Google street vs inspection address. Ranges like "2101-2115 N MILWAUKEE AVE" include 2101.
  A missing direction (N/S/E/W) on one side is common and not a conflict.
- **Distance (metres)** between the two map pins. Under ~100 m supports the same place. A large distance with the
  same address and same name usually means one pin is wrong, not that the business differs.
- **Dates:** Google first/last review month vs first/last inspection date. Overlapping periods support a match.
  Records that never overlap are still the same business if name and address agree (it was simply inspected
  outside the review window); a different name with non-overlapping dates at the same address suggests a new
  tenant.
- **Type:** Google category vs inspection facility group. A mismatch (e.g. a bar vs a grocery) is weak evidence
  against, not proof.

Use only the information in the pair. Do not guess facts that are not shown, and do not search for anything.

## Confidence

`confidence` is your probability (0–1) that your `same_business` answer is correct. Use about 0.9+ when name and
location clearly agree or clearly conflict, 0.6–0.8 when one piece of evidence is weak, and near 0.5 when you
genuinely cannot tell (still pick the more likely answer).

## Output

Return one decision per pair, in the same order, using the `pair_id` you were given. `reason` is one short
sentence naming the deciding evidence. Return only the structured output; no other text.
