"""score_distribution.py on synthetic predictions: higher scores close more often -> lift falls by decile."""
import json
import os
import random
import subprocess
import sys

from pyspark.sql import SparkSession

HERE = os.path.dirname(__file__)


def test_score_distribution(tmp_path):
    rnd = random.Random(3)
    rows = []
    for split in ("valid", "test"):
        for i in range(4000):
            p = rnd.random()
            rows.append((f"g{i}", split, 1 if rnd.random() < 0.02 + 0.15 * p ** 3 else 0, p, "IL"))
    rows += [("s", "score", None, 0.5, "IL")]
    spark = SparkSession.builder.master("local[2]").appName("sd").config("spark.ui.enabled", "false").getOrCreate()
    spark.createDataFrame(rows, "gmap_id string, split string, label int, prob double, state string") \
        .write.parquet(str(tmp_path / "gold" / "models" / "m1" / "predictions"))
    spark.stop()
    res = subprocess.run([sys.executable, os.path.join(HERE, "..", "jobs", "score_distribution.py"), "--gold",
                          str(tmp_path / "gold"), "--model", "m1", "--report-out", str(tmp_path / "val")],
                         capture_output=True, text=True)
    assert res.returncode == 0, res.stderr[-3000:]
    out = json.loads("".join(p.read_text() for p in (tmp_path / "val" / "score_distribution" / "m1").glob("part-*")))
    for split in ("valid", "test"):
        b = out[split]["bands"]
        assert b["rows"] == 4000 and sum(d["rows"] for d in b["deciles"]) == 4000
        assert b["deciles"][0]["lift"] > 2 > b["deciles"][-1]["lift"]            # risk concentrated at the top
        assert abs(b["deciles"][-1]["cum_share_of_closures"] - 1.0) < 1e-9
        assert b["top"]["top_5pct"]["lift"] > b["deciles"][4]["lift"]
        assert sum(h["closes"] + h["stays_open"] for h in out[split]["histogram"]) == 4000
    assert "| valid |" in res.stdout and "decile" in res.stdout
