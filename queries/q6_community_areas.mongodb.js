// Q6 · MQL aggregation: Chicago community areas with the highest share of open restaurants At risk.
//
// The same numbers as the dashboard's Overview table "Neighborhoods with the most At risk restaurants"
// (app/streamlit_app.py): open restaurants with a tier, grouped by official community area (assigned in
// scripts/load_atlas.py from the City's boundaries, dataset igwz-8jzy), areas with at least 20 such restaurants.
// Run in mongosh with the read-only user:  mongosh "$MONGODB_URI_READER" --file queries/q6_community_areas.mongodb.js
// Result: Loop 43.5% (113 of 260), O'Hare 40.0% (12 of 30; the area that includes the airport), Near North Side 35.4%
// (113 of 319). Downtown areas rank high partly because their restaurants lost most of their reviews during COVID
// (scores are as of April 2021); small areas near the 20-restaurant minimum move a lot with one or two restaurants.

const rc = db.getSiblingDB("restaurant_closure");

printjson(rc.restaurants.aggregate([
  { $match: { status: "Open (Google)",
              tier: { $in: ["At risk", "OK", "Successful"] },
              community_area: { $nin: [null, ""] } } },
  { $group: { _id: "$community_area",
              open_scored: { $sum: 1 },
              at_risk: { $sum: { $cond: [{ $eq: ["$tier", "At risk"] }, 1, 0] } } } },
  { $match: { open_scored: { $gte: 20 } } },
  { $set: { share_at_risk: { $round: [{ $divide: ["$at_risk", "$open_scored"] }, 3] } } },
  { $sort: { share_at_risk: -1, at_risk: -1 } },
  { $limit: 8 }
]).toArray());
