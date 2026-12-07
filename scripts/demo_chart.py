"""
demo_chart.py: quarterly risk percentile of the demo restaurants from the pipeline's full score history (GCS), for the
deck. Writes a PNG and a CSV.

    python scripts/demo_chart.py --cache ~/demo_cache --out ~/deck_data
"""

import argparse
import os

import duckdb
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import PercentFormatter
import pandas as pd

DEMO = {"Dos Ricco's Mexican Kitchen": ("0x880fcf3e5577d03f:0xe70da29f5132dbf8", "2019-06-01", "2019-09-04"),
        "Four Belly Asian Street Food": ("0x880fd3aed1701c35:0x1f75fa33eb983d72", "2019-03-01", "2019-08-19")}
NOTES = {"Dos Ricco's Mexican Kitchen": [("2015-06-01", "first Google review")],
         "Four Belly Asian Street Food": [("2016-03-29", "city relicensed\n(new owner/concept?)")]}
COLORS = {"At risk": "#B85042", "OK": "#D9A441", "Successful": "#5E8C6A"}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--cache", default="~/demo_cache")
    p.add_argument("--out", default="~/deck_data")
    a = p.parse_args()
    c, out = os.path.expanduser(a.cache), os.path.expanduser(a.out)
    os.makedirs(out, exist_ok=True)
    con = duckdb.connect()
    ids = ", ".join(f"'{g}'" for g, _, _ in DEMO.values())
    df = con.execute(f"""SELECT gmap_id, month, tier, 1 - risk_pct AS risk_percentile, split, label
                         FROM read_parquet('{c}/restaurant_risk/model=lr_reviews_insp_chicago/**/*.parquet')
                         WHERE gmap_id IN ({ids}) ORDER BY gmap_id, month""").df()
    name = {g: n for n, (g, _, _) in DEMO.items()}
    df["restaurant"] = df["gmap_id"].map(name)
    df.to_csv(os.path.join(out, "demo_risk_history.csv"), index=False)
    fig, axes = plt.subplots(len(DEMO), 1, figsize=(10, 3.2 * len(DEMO)), sharex=True)
    for ax, (n, (g, closed, oob)) in zip(axes, DEMO.items()):
        d = df[df["gmap_id"] == g]
        ax.axhspan(0.8, 1.0, color="#F6E1DD", zorder=0)
        ax.axvspan(pd.Timestamp("2017-01-01"), pd.Timestamp("2017-12-31"), color="#EEF1F3", zorder=0)
        ax.plot(pd.to_datetime(d["month"]), d["risk_percentile"], color="#4A5560", lw=1.5, zorder=2)
        ax.scatter(pd.to_datetime(d["month"]), d["risk_percentile"], c=d["tier"].map(COLORS), s=42, zorder=3)
        ax.axvline(pd.Timestamp(closed), color="#B85042", ls="--", lw=1)
        ax.text(pd.Timestamp(closed), 0.05, " closed on Google", color="#B85042", fontsize=9)
        ax.axvline(pd.Timestamp(oob), color="#26231F", ls=":", lw=1)
        ax.text(pd.Timestamp(oob), 0.18, " city: Out of Business", fontsize=9)
        ax.set_ylim(0, 1.02); ax.set_title(n, loc="left", fontsize=12, fontweight="bold")
        ax.set_ylabel("riskier than"); ax.yaxis.set_major_formatter(PercentFormatter(1.0))
        ax.spines[["top", "right"]].set_visible(False)
        ax.text(pd.Timestamp("2017-07-01"), 0.55, "2017\ntest year", fontsize=9, color="#6b6560", ha="center")
        for when, label in NOTES.get(n, []):
            ax.axvline(pd.Timestamp(when), color="#8a837c", ls="-.", lw=1)
            ax.text(pd.Timestamp(when), 0.32, " " + label, fontsize=8, color="#6b6560")
        ax.text(ax.get_xlim()[0], 0.81, " At risk band (top 20%)", fontsize=8, color="#B85042")
    fig.tight_layout()
    fig.savefig(os.path.join(out, "demo_risk_history.png"), dpi=160)
    print(df.groupby("restaurant")["tier"].value_counts().to_string())
    print("written:", os.path.join(out, "demo_risk_history.png"))


if __name__ == "__main__":
    main()
