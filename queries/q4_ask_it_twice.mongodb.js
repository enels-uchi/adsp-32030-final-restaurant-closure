// Q4 · Ask it twice, MongoDB side (MQL aggregation on Atlas, database restaurant_closure).
//
// Question: how many OPEN At risk restaurants had a FAILED city inspection in the 12 months to April 2021,
// and how many failed inspections was that? The SQL side is q4_ask_it_twice.sql (DuckDB over the serving Parquet).
// Run in mongosh with the read-only user:  mongosh "$MONGODB_URI_READER" --file queries/q4_ask_it_twice.mongodb.js
// or paste the pipeline into Claude via the MongoDB MCP server (read-only).
// Recorded result: { restaurants: 187, failed_inspections: 228 }, out of 994 open At risk restaurants.

const rc = db.getSiblingDB("restaurant_closure");

const result = rc.restaurants.aggregate([
  { $match: { status: "Open (Google)", tier: "At risk" } },
  { $lookup: {
      from: "inspections",
      let: { g: "$_id" },
      pipeline: [
        { $match: { $expr: { $eq: ["$gmap_id", "$$g"] },
                    results: "Fail",
                    inspection_date: { $gt: ISODate("2020-04-01"), $lte: ISODate("2021-04-01") } } },
        { $project: { _id: 1 } }
      ],
      as: "fails" } },
  { $facet: {
      open_at_risk: [ { $count: "n" } ],
      with_failed_inspection: [
        { $match: { "fails.0": { $exists: true } } },
        { $group: { _id: null, restaurants: { $sum: 1 }, failed_inspections: { $sum: { $size: "$fails" } } } },
        { $project: { _id: 0 } }
      ] } }
]).toArray();

printjson(result);
