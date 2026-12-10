// Q5 · Atlas Search + $lookup: reviews that mention pests, joined to the city's pest violations, by tier.
//
// Step 1 (this file): full-text search over the last 12 months of reviews (index "reviews_text"), one row per
//   restaurant with its tier, the matching reviews and whether a city inspection in the same 12 months recorded a
//   pest violation (inspection tag "pests", parsed from the violation text in jobs/gold_serving.py).
// Step 2 (Claude, via the MongoDB MCP server): read the matching review snippets and drop false hits that keyword
//   search can't tell apart (e.g. a dish named after a cockroach, "gym rat", "ratting on", insults). Claude lists
//   each dropped review and why.
// Step 3: count the remaining restaurants by tier and the share with a recent pest violation.
// Run in mongosh with the read-only user:  mongosh "$MONGODB_URI_READER" --file queries/q5_pest_reviews_search.mongodb.js
// Result: the search matched 127 reviews at 116 restaurants. Claude dropped 38 false hits (mostly the shrimp dish
//   "cucarachas", Mickey / Minnie Mouse cakes, a "Gym Rat" smoothie, insults, rumors and second-hand reports), keeping
//   80 restaurants: 14 At risk, 25 OK, 41 Successful. Linked restaurants with a city pest violation in the 12 months
//   to April 2021: At risk 4 of 10 (40%), OK 5 of 24 (21%), Successful 12 of 40 (30%). Small groups: pest complaints
//   don't track the tier, which is driven by review volume and rating trends.
// Note: the MongoDB MCP server returns at most 100 documents per query; with more matches, page through the results
//   (e.g. add a $match on tier) so every restaurant is reviewed.

const rc = db.getSiblingDB("restaurant_closure");

const hits = rc.reviews.aggregate([
  { $search: {
      index: "reviews_text",
      text: { query: ["roach", "roaches", "cockroach", "cockroaches", "mouse", "mice", "rat", "rats",
                      "rodent", "rodents", "vermin", "infestation"],
              path: ["text", "resp_text"] } } },
  { $project: { gmap_id: 1, restaurant_name: 1, restaurant_tier: 1, rating: 1, review_ts: 1,
                snippet: { $substrCP: [{ $ifNull: ["$text", ""] }, 0, 240] },
                score: { $meta: "searchScore" } } },
  { $group: { _id: "$gmap_id",
              restaurant_name: { $first: "$restaurant_name" },
              tier: { $first: "$restaurant_tier" },
              pest_reviews: { $sum: 1 },
              reviews: { $push: { _id: "$_id", rating: "$rating", review_ts: "$review_ts", snippet: "$snippet" } } } },
  { $lookup: {
      from: "inspections",
      let: { g: "$_id" },
      pipeline: [
        { $match: { $expr: { $eq: ["$gmap_id", "$$g"] }, tags: "pests",
                    inspection_date: { $gt: ISODate("2020-04-01"), $lte: ISODate("2021-04-01") } } },
        { $project: { _id: 0, inspection_date: 1, results: 1 } }
      ],
      as: "pest_inspections" } },
  { $lookup: { from: "restaurants", localField: "_id", foreignField: "_id",
               pipeline: [{ $project: { _id: 0, linked_to_inspections: 1 } }], as: "r" } },
  { $set: { linked_to_inspections: { $first: "$r.linked_to_inspections" },
            pest_violation_12m: { $gt: [{ $size: "$pest_inspections" }, 0] } } },
  { $project: { r: 0 } },
  { $sort: { tier: 1, pest_reviews: -1 } }
]).toArray();

printjson(hits);   // Step 2: Claude reviews these snippets and returns the gmap_ids to keep

// Step 3: paste the kept ids here (from Claude's review) and count by tier
const kept = [ /* "gmap_id", ... */ ];
printjson(rc.restaurants.aggregate([
  { $match: { _id: { $in: kept } } },
  { $lookup: { from: "inspections", let: { g: "$_id" },
               pipeline: [{ $match: { $expr: { $eq: ["$gmap_id", "$$g"] }, tags: "pests",
                                      inspection_date: { $gt: ISODate("2020-04-01"), $lte: ISODate("2021-04-01") } } }],
               as: "pest_inspections" } },
  { $group: { _id: "$tier",
              restaurants: { $sum: 1 },
              linked: { $sum: { $cond: ["$linked_to_inspections", 1, 0] } },
              with_pest_violation: { $sum: { $cond: [{ $gt: [{ $size: "$pest_inspections" }, 0] }, 1, 0] } } } },
  { $sort: { _id: 1 } }
]).toArray());
