"""
Chicago restaurant closure early warning: Streamlit dashboard over the Atlas serving database (read-only).

    streamlit run app/streamlit_app.py           # locally (reads MONGODB_URI_READER from the repo .env)

Pages: Overview · Restaurant · Review search · How it works. Every score is as of April 2021 (data end).
"""

import datetime as dt
import json
import math
import os

import altair as alt
import numpy as np
import pandas as pd
import pydeck as pdk
import streamlit as st

import data as D
from neighborhoods import neighborhood

APP_NAME = "At-Risk Restaurant Detection"
st.set_page_config(page_title=f"{APP_NAME} · Chicago", layout="wide")

PAGES = ["🗺️ Overview", "🍽️ Restaurant", "🔎 Review search", "ℹ️ How it works"]
DISCLAIMER = ("This site provides applications using data that has been modified for use from its original source, "
              "www.cityofchicago.org, the official website of the City of Chicago. The City of Chicago makes no claims "
              "as to the content, accuracy, timeliness, or completeness of any of the data provided at this site. The "
              "data provided at this site is subject to change at any time. It is understood that the data provided at "
              "this site is being used at one's own risk.")


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------
def badge(tier: str) -> str:
    return f"{D.TIER_ICON.get(tier, '⚪')} **{tier}**"


def pct(x, digits=0):
    return "—" if x is None or (isinstance(x, float) and math.isnan(x)) else f"{100 * x:.{digits}f}%"


def num(x, fmt="{:.1f}"):
    return "—" if x is None or (isinstance(x, float) and math.isnan(x)) else fmt.format(x)


def month_label(v):
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return "—"
    return pd.Timestamp(v).strftime("%b %Y")


def riskier_than(p):
    if p is None or (isinstance(p, float) and math.isnan(p)):
        return "—"
    return "riskier than 99%+ of restaurants" if p >= 0.995 else f"riskier than {100 * p:.0f}% of restaurants"


TIER_HEX = {"At risk": "#B85042", "OK": "#B07D12", "Successful": "#3F7350", "Not scored": "#6b6560"}
TIER_TINT = {"At risk": "#F6E1DD", "OK": "#F8EDD6", "Successful": "#E2EDE5", "Not scored": "#EEEEEE"}


def pills(items, tier):
    """Reasons / watch signals as pills colored by the restaurant's tier."""
    if not items:
        return "<span style='color:#6b6560'>none</span>"
    c, bg = TIER_HEX.get(tier, "#26231F"), TIER_TINT.get(tier, "#EEEEEE")
    return " ".join(f"<span style='display:inline-block;background:{bg};color:{c};border-radius:12px;padding:3px 10px;"
                    f"margin:2px 4px 2px 0;font-size:0.9rem;font-weight:600'>{x}</span>" for x in items)


def kpi(col, label, value, note=None):
    """Metric without a delta arrow (these are not trends) and an optional plain note."""
    col.metric(label, value)
    if note:
        col.caption(note)


def clean_address(r):
    a = str(r.get("address") or "")
    name = str(r.get("name") or "")
    if name and a.startswith(name + ","):
        a = a[len(name) + 1:].strip()
    return a.replace(", United States", "")


def day_label(v):
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return "—"
    return pd.Timestamp(v).strftime("%b %-d, %Y")


def city_text(r) -> str:
    oob, status = r.get("city_out_of_business_date"), r.get("city_status") or ""
    if oob is not None and not (isinstance(oob, float) and math.isnan(oob)):
        lag = r.get("lag_months")
        when = f" ({int(lag)} months after the last review)" if lag is not None and lag == lag and lag > 0 else ""
        return f"Out of Business recorded on {day_label(oob)}{when}"
    return "no Out of Business record" if "no city closure" in status else (status or "—")


def closure_text(r) -> str:
    """Closure dates for a closed restaurant: Google's (= last review month, an estimate) and the city's record."""
    last = month_label(r.get("last_review_month"))
    txt = f"**Closed on Google.** Estimated closure: **{last}** (its last Google review). "
    oob = r.get("city_out_of_business_date")
    if oob is not None and not (isinstance(oob, float) and math.isnan(oob)):
        txt += f"The city recorded it **Out of Business on {day_label(oob)}**. "
    txt += f"Shown with its last score before closing ({month_label(r.get('score_month'))})."
    return txt


def open_page(gmap_id: str):
    st.session_state["gmap_id"] = gmap_id
    st.session_state["picker"] = gmap_id
    st.session_state["page"] = PAGES[1]


def footer():
    st.divider()
    st.caption(DISCLAIMER + " · Google Local reviews (UCSD dataset) through April 2021. Scores are statistical estimates "
               "for research, not judgments about any business.")


# ---------------------------------------------------------------------------
# Overview
# ---------------------------------------------------------------------------
def page_overview(df: pd.DataFrame):
    st.title("Chicago restaurants at a glance")
    st.caption("Open restaurants on Google, ranked by closure risk among restaurants scored in the same month. "
               "Data ends April 2021.")
    sb = st.sidebar
    sb.markdown("**Filters (Overview)**")
    tiers = sb.multiselect("Tier", D.TIERS + ["Not scored"], default=D.TIERS)
    status = sb.selectbox("Status", ["Open restaurants", "Closed (history)", "All"])
    areas = sorted(a for a in df["area"].dropna().unique() if a)
    area_sel = sb.selectbox(D.AREA_LABEL, ["All"] + areas)
    cats = df["category_group"].dropna().value_counts().index.tolist()
    cat_sel = sb.selectbox("Category", ["All categories"] + cats)

    f = df.copy()
    if status == "Open restaurants":
        f = f[f["is_open"]]
    elif status == "Closed (history)":
        f = f[~f["is_open"]]
    f = f[f["tier"].isin(tiers)]
    if area_sel != "All":
        f = f[f["area"] == area_sel]
    if cat_sel != "All categories":
        f = f[f["category_group"] == cat_sel]

    open_df = df[df["is_open"]]
    scored_open = open_df[open_df["tier"].isin(D.TIERS)]
    card = D.model_card()
    bt = {}
    if not card.empty:
        row = card[(card["section"] == "backtest") & (card["item"] == "lr_reviews_insp_chicago")]
        if len(row):
            bt = row.iloc[0]["value"] if isinstance(row.iloc[0]["value"], dict) else json.loads(row.iloc[0]["value"])
    c1, c2, c3, c4, c5 = st.columns(5)
    kpi(c1, "Open restaurants", f"{len(open_df):,}", f"{len(scored_open):,} scored")
    n_risk = int((scored_open["tier"] == "At risk").sum())
    kpi(c2, "At risk", f"{n_risk:,}", f"{pct(n_risk / max(len(scored_open), 1), 1)} of scored")
    kpi(c3, "Avg Google rating", num(open_df["google_rating"].astype(float).mean(), "{:.2f}★"),
        f"last 3 months: {num(scored_open['avg_rating_3m'].astype(float).mean(), '{:.2f}★')}")
    kpi(c4, "Back-test: At risk closed in 1-2 yrs", pct(bt.get("At risk"), 1), f"vs {pct(bt.get('Successful'), 1)} of Successful")
    scored_all = df[df["tier"].isin(D.TIERS)]
    kpi(c5, "Scored with city inspection data", pct(scored_all["linked_to_inspections"].fillna(False).astype(bool).mean()),
        "others: reviews-only model")

    left, right = st.columns([3, 2])
    with left:
        st.subheader("Map")
        m = f.dropna(subset=["latitude", "longitude"]).copy()
        m["color"] = m["tier"].map(D.TIER_COLOR)
        m["pct_label"] = m["risk_percentile"].map(lambda p: "" if pd.isna(p) else riskier_than(p))
        m["rating_label"] = m["google_rating"].map(lambda v: "" if pd.isna(v) else f"★ {v:.1f}")
        m["reason1"] = m["reasons"].map(lambda x: x[0] if isinstance(x, (list, np.ndarray)) and len(x) else "")
        m["category"] = m["primary_category"].fillna("")
        m = m[["_id", "name", "tier", "pct_label", "rating_label", "reason1", "category", "area", "latitude", "longitude", "color"]]
        layer = pdk.Layer("ScatterplotLayer", id="restaurants", data=m, get_position="[longitude, latitude]",
                          get_fill_color="color", get_radius=110, radius_min_pixels=6, radius_max_pixels=14,
                          stroked=True, get_line_color=[255, 255, 255], line_width_min_pixels=1,
                          pickable=True, opacity=0.85, auto_highlight=True)
        tip = {"html": "<b>{name}</b><br/>{category} · {area}<br/><b>{tier}</b> · {pct_label}<br/>{rating_label}"
                       "<br/><i>{reason1}</i><br/><span style='font-size:11px'>click to select</span>",
               "style": {"backgroundColor": "white", "color": "#26231F", "fontSize": "12px"}}
        ev_map = st.pydeck_chart(pdk.Deck(layers=[layer], tooltip=tip, map_style=None,
                                          initial_view_state=pdk.ViewState(latitude=41.84, longitude=-87.68, zoom=9.6)),
                                 width="stretch", on_select="rerun", selection_mode="single-object", key="map")
        st.caption(f"{len(m):,} restaurants shown · 🔴 At risk · 🟡 OK · 🟢 Successful · ⚪ Not scored · hover for details, "
                   "click a dot to select it")
        sel = []
        try:
            sel = (ev_map.selection.get("objects") or {}).get("restaurants") or []
        except Exception:
            sel = []
        if sel:
            o = sel[0]
            with st.container(border=True):
                st.markdown(f"**{o.get('name')}** · {o.get('category', '')} · {o.get('area', '')}")
                st.markdown(pills([o.get("tier")], o.get("tier")) + f" &nbsp;{o.get('pct_label', '')} &nbsp;{o.get('rating_label', '')}",
                            unsafe_allow_html=True)
                if o.get("reason1"):
                    st.caption(o["reason1"])
                st.button("Open restaurant page →", key="open_from_map", on_click=open_page, args=(o.get("_id"),))
    with right:
        st.subheader("Tier mix (open, scored)")
        mix = scored_open["tier"].value_counts().reindex(D.TIERS).fillna(0).astype(int)
        mix_df = pd.DataFrame({"tier": mix.index, "restaurants": mix.values,
                               "share": mix.values / max(mix.sum(), 1)})
        chart = (alt.Chart(mix_df).mark_bar().encode(
            y=alt.Y("tier:N", sort=D.TIERS, title=None, axis=alt.Axis(domain=False, ticks=False, labelFontSize=13)),
            x=alt.X("restaurants:Q", axis=None, scale=alt.Scale(domain=[0, max(mix.max(), 1) * 1.35])),
            color=alt.Color("tier:N", scale=alt.Scale(domain=D.TIERS, range=["#B85042", "#D9A441", "#5E8C6A"]), legend=None),
            tooltip=["tier", "restaurants", alt.Tooltip("share:Q", format=".1%")]).properties(height=130))
        text = chart.mark_text(align="left", dx=5, fontSize=13).encode(text=alt.Text("label:N")).transform_calculate(
            label="format(datum.restaurants, ',') + ' · ' + format(datum.share, '.1%')")
        st.altair_chart((chart + text).configure_view(stroke=None).configure_axis(grid=False), width="stretch")
        st.caption(f"Shares of {mix.sum():,} open scored restaurants · Not scored: "
                   f"{int((open_df['tier'] == 'Not scored').sum()):,}")

        st.subheader(f"{D.AREA_PLURAL} with the most At risk restaurants")
        z = (scored_open[scored_open["area"].fillna("") != ""].groupby("area")
             .agg(open_scored=("tier", "size"), at_risk=("tier", lambda t: int((t == "At risk").sum()))).reset_index())
        min_n = 20 if (z["open_scored"] >= 20).any() else 1          # skip tiny areas when there are enough others
        z = z[z["open_scored"] >= min_n]
        z["share"] = z["at_risk"] / z["open_scored"]
        z = z.sort_values(["share", "at_risk"], ascending=False).head(8)
        st.dataframe(z[["area", "open_scored", "at_risk", "share"]], hide_index=True, width="stretch",
                     column_config={"area": D.AREA_LABEL, "open_scored": "open scored", "at_risk": "At risk",
                                    "share": st.column_config.ProgressColumn("share At risk", format="percent", min_value=0, max_value=1)})
        st.caption(f"{D.AREA_PLURAL} with at least {min_n} open scored restaurants. Downtown areas rank high partly because "
                   "their restaurants lost most reviews during COVID (scores as of April 2021).")

    st.subheader("Riskiest restaurants (current filters)")
    top = f[f["risk_percentile"].notna()].sort_values("risk_percentile", ascending=False).head(25).copy()
    top["riskier than"] = top["risk_percentile"]
    top["score"] = top.apply(lambda r: month_label(r["score_month"]) + (" (no recent reviews)" if r.get("score_stale") else ""), axis=1)
    top["reasons"] = top["reasons"].map(lambda x: " · ".join(x) if isinstance(x, (list, np.ndarray)) else "")
    show = top[["name", "area", "primary_category", "tier", "riskier than", "score", "reasons"]].rename(columns={"area": D.AREA_LABEL})
    ev = st.dataframe(show, hide_index=True, width="stretch", on_select="rerun", selection_mode="single-row",
                      column_config={"riskier than": st.column_config.ProgressColumn("riskier than", format="percent",
                                                                                     min_value=0, max_value=1)},
                      key="top_table")
    rows = getattr(getattr(ev, "selection", None), "rows", []) if ev is not None else []
    if rows:
        gid = top.iloc[rows[0]]["_id"]
        st.button(f"Open {top.iloc[rows[0]]['name']} →", on_click=open_page, args=(gid,))
    else:
        st.caption("Select a row to open the restaurant page.")

    st.subheader("What each tier looks like (open, scored restaurants, as of April 2021)")
    st.dataframe(tier_profile(scored_open), width="stretch")
    st.caption("Medians unless noted. Review trend = reviews in the last 6 months vs the 6 before.")


def tier_profile(s: pd.DataFrame) -> pd.DataFrame:
    s = s.copy()
    s["trend_pct"] = np.exp(s["volume_trend_6m"].astype(float)) - 1
    sm = pd.to_datetime(s["score_month"])
    fr = pd.to_datetime(s["first_review_month"])
    s["months_on_google"] = (sm.dt.year - fr.dt.year) * 12 + (sm.dt.month - fr.dt.month)
    rows = {}
    for t in D.TIERS:
        g = s[s["tier"] == t]
        if g.empty:
            rows[t] = {}
            continue
        linked = g[g["linked_to_inspections"].fillna(False).astype(bool)]
        reasons = pd.Series([r for x in g["reasons"] if isinstance(x, (list, np.ndarray)) for r in x])
        rows[t] = {
            "Restaurants": f"{len(g):,}",
            "Reviews per month, last 3 months": num(g["avg_reviews_3m"].median()),
            "Review volume vs similar restaurants (percentile)": pct(g["volume_vs_peers_pct"].median()),
            "Review trend, 6 months": f"{100 * g['trend_pct'].median():+.0f}%",
            "Rating, last 3 months": num(g["avg_rating_3m"].median(), "{:.2f}★"),
            "Rating change, 6 months": num(g["rating_change_6m"].median(), "{:+.2f}"),
            "Share of 1-2★ reviews, 6 months": pct(g["share_low_6m"].median()),
            "Owner response rate, 6 months (mean)": pct(g["resp_rate_6m"].mean()),
            "Months on Google": num(g["months_on_google"].median(), "{:.0f}"),
            "Failed an inspection, last 12 months (linked)": pct((linked["fail_rate_12m"].fillna(0) > 0).mean())
                                                              if len(linked) else "—",
            "No reviews for 3+ months": pct((g["months_since_last_review"].fillna(0) >= 3).mean()),
            "Most common reasons": " · ".join(reasons.value_counts().head(3).index) if len(reasons) else "—",
        }
    out = pd.DataFrame(rows)
    out.columns = [f"{D.TIER_ICON[t]} {t}" for t in out.columns]
    return out


# ---------------------------------------------------------------------------
# Restaurant
# ---------------------------------------------------------------------------
# demo restaurants (verified with Claude through MCP; recorded answers in recorded_qa.json), shown first in this order
FEATURED = ["Dos Ricco's Mexican Kitchen", "Four Belly Asian Street Food", "NAHA", "Skylake Chinese Kitchen"]


def examples(df: pd.DataFrame) -> list:
    """Demo restaurants first, then a handful of automatic examples (riskiest open, Successful, OK, closed, Not scored)."""
    o = df[df["is_open"]]
    ex = [g for n in FEATURED for g in df[df["name"].fillna("") == n]["_id"].head(1)]
    ex += list(o[o["tier"] == "At risk"].sort_values("risk_percentile", ascending=False)["_id"].head(2))
    ex += list(o[o["tier"] == "Successful"].sort_values("risk_percentile")["_id"].head(1))
    ex += list(o[o["tier"] == "OK"]["_id"].head(1))
    ex += list(df[(~df["is_open"]) & (df["tier"] == "At risk")]["_id"].head(1))
    ex += list(df[df["tier"] == "Not scored"]["_id"].head(1))
    return list(dict.fromkeys(ex))


def page_restaurant(df: pd.DataFrame):
    ex = examples(df)
    rest = df.sort_values("name")["_id"].tolist()
    options = ex + [g for g in rest if g not in set(ex)]
    by_id = df.set_index("_id")

    def label(g):
        r = by_id.loc[g]
        icon = "⚫" if not r["is_open"] else D.TIER_ICON.get(r["tier"], "⚪")
        nb = r["area"] or ""
        extra = "closed" if not r["is_open"] else r["tier"]
        star = "★ example · " if g in ex else ""
        return f"{icon} {r['name']} — {star}{nb + ' · ' if nb else ''}{extra}"

    current = st.session_state.get("gmap_id")
    idx = options.index(current) if current in options else 0
    gid = st.selectbox("Restaurant (type to search; examples first)", options, index=idx, format_func=label, key="picker")
    st.session_state["gmap_id"] = gid
    r = D.restaurant(gid)
    if not r:
        st.warning("Restaurant not found.")
        return
    st.title(r.get("name", ""))
    price = "$" * int(r["price_level"]) if r.get("price_level") else ""
    area = D.area_of(r)
    bits = [clean_address(r), area, r.get("primary_category") or "", price, r.get("status", "")]
    if r.get("google_rating"):
        bits.append(f"★ {r['google_rating']} ({r.get('google_review_count', 0)} reviews)")
    st.caption(" · ".join(b for b in bits if b))

    a, b = st.columns(2)
    with a:
        tier = r.get("tier", "Not scored")
        st.markdown(f"### {badge(tier)}")
        if r.get("risk_percentile") is not None:
            st.markdown(f"**{riskier_than(r['risk_percentile']).capitalize()}** · scored {month_label(r.get('score_month'))}"
                        f" · {'reviews + inspections' if r.get('model_used') == 'lr_reviews_insp_chicago' else 'reviews-only'} model")
        else:
            st.markdown(f"Not scored: {r.get('not_scored_reason', '')}")
        if r.get("score_stale"):
            st.warning(f"Score from {month_label(r.get('score_month'))}: no reviews since "
                       f"{month_label(r.get('last_review_month'))}.")
        if r.get("status") == "Closed (Google)":
            st.info(closure_text(r))
        st.markdown("**Why this tier**")
        st.markdown(pills(r.get("reasons") or [], tier), unsafe_allow_html=True)
        st.markdown("**Watch signals**")
        st.markdown(pills(r.get("watch_signals") or [], tier), unsafe_allow_html=True)
    with b:
        st.markdown("**Signals (as of the score month)**")
        m1, m2, m3, m4 = st.columns(4)
        kpi(m1, "Reviews / month (3m)", num(r.get("avg_reviews_3m")),
            f"more than {pct(r.get('volume_vs_peers_pct'))} of similar restaurants" if r.get("volume_vs_peers_pct") is not None else None)
        m2.metric("Rating (3m)", num(r.get("avg_rating_3m"), "{:.2f}★"),
                  num(r.get("rating_change_6m"), "{:+.2f}") + " vs prior 6m" if r.get("rating_change_6m") is not None else None)
        kpi(m3, "1-2★ reviews (6m)", pct(r.get("share_low_6m")))
        kpi(m4, "Owner responses (6m)", pct(r.get("resp_rate_6m")))
        if r.get("linked_to_inspections"):
            n1, n2, n3, n4 = st.columns(4)
            kpi(n1, "Inspections (12m)", num(r.get("insp_12m"), "{:.0f}"))
            kpi(n2, "Fail rate (12m)", pct(r.get("fail_rate_12m")), "canvass + complaint inspections")
            kpi(n3, "Complaint inspections (12m)", num(r.get("complaints_12m"), "{:.0f}"))
            kpi(n4, "No Entry (12m)", num(r.get("no_entry_12m"), "{:.0f}"))
            last = r.get("last_inspection_result")
            if last:
                nv = r.get("last_inspection_violations")
                top = r.get("last_inspection_top_violations") or []
                st.markdown(f"**Last city inspection:** {last} · {day_label(r.get('last_inspection_date'))}"
                            + (f" · {int(nv)} violation{'s' if nv != 1 else ''}" if nv is not None else ""))
                if top:
                    st.caption("Top violations: " + " · ".join(str(t).title() for t in top))
            st.caption("City closure record: " + city_text(r))
        else:
            st.caption("No city inspection record linked to this restaurant.")

    st.subheader("36-month history")
    h = pd.DataFrame(r.get("history") or [])
    if not h.empty:
        h["month"] = pd.to_datetime(h["month"])
        base = alt.Chart(h).encode(x=alt.X("yearmonth(month):T", title=None))
        bars = base.mark_bar(color="#cfd6dc").encode(y=alt.Y("n_reviews:Q", title="reviews / month"))
        line = base.mark_line(color="#4A5560", point=True).encode(
            y=alt.Y("avg_rating:Q", title="rating", scale=alt.Scale(domain=[0, 5])))
        tiers = (alt.Chart(h.dropna(subset=["tier"])).mark_circle(size=120).encode(
            x=alt.X("yearmonth(month):T", title=None),
            color=alt.Color("tier:N", scale=alt.Scale(domain=D.TIERS, range=["#B85042", "#D9A441", "#5E8C6A"])),
            tooltip=["month:T", "tier:N", alt.Tooltip("risk_percentile:Q", format=".0%")]).properties(height=60))
        st.altair_chart(alt.vconcat(alt.layer(bars, line).resolve_scale(y="independent").properties(height=220), tiers),
                        width="stretch")
        st.caption("Bars: reviews per month · line: monthly rating · dots: quarterly tier.")
    else:
        st.caption("No review history in the last 36 months.")

    c, d = st.columns(2)
    with c:
        st.subheader("City inspections (2016 - April 2021)")
        insp = D.inspections(gid)
        if not insp:
            st.caption("No inspections on record in this window.")
        for i in insp[:15]:
            res = i.get("results", "")
            color = {"Fail": "🔴", "Pass": "🟢", "Pass w/ Conditions": "🟡"}.get(res, "⚪")
            v = i.get("violation_list") or []
            with st.expander(f"{color} {month_label(i.get('inspection_date'))} · {i.get('inspection_type', '')} · {res}"
                             f" · {len(v)} violation{'s' if len(v) != 1 else ''}"):
                for x in v:
                    tags = " ".join(f"`{t}`" for t in (x.get("tags") or []))
                    st.markdown(f"**{x.get('number', '')} · {x.get('title', '')}** {tags}")
                    if x.get("comment"):
                        st.caption(x["comment"][:600])
    with d:
        st.subheader("Recent reviews (last 12 months)")
        revs = D.recent_reviews(gid)
        if not revs:
            st.caption("No recent reviews with text.")
        for rv in revs:
            stars = "★" * int(rv.get("rating") or 0) + "☆" * (5 - int(rv.get("rating") or 0))
            st.markdown(f"{stars} · {month_label(rv.get('review_ts'))}")
            st.write((rv.get("text") or "")[:400])
            if rv.get("resp_text"):
                st.caption("Owner: " + rv["resp_text"][:300])

    st.subheader("🤖 Ask Claude (recorded answers, read-only MongoDB MCP)")
    st.caption("Answers recorded from Claude Code connected to this database through the MongoDB MCP server "
               "(read-only user, --readOnly). See agents/atlas_analyst in the repo.")
    path = os.path.join(os.path.dirname(__file__), "recorded_qa.json")
    qas = json.load(open(path, encoding="utf-8"))
    mine = [q for q in qas if q.get("restaurant_id") == gid or
            (q.get("restaurant_name") and q["restaurant_name"].lower() == str(r.get("name", "")).lower())]
    general = [q for q in qas if not q.get("restaurant_id") and not q.get("restaurant_name")]
    st.markdown(f"**About {r.get('name', 'this restaurant')}**")
    if mine:
        for qa in mine:
            with st.expander(qa["question"], expanded=True):
                st.markdown(qa["answer"])
    else:
        st.caption("No recorded answer for this restaurant. Recorded examples: "
                   + ", ".join(sorted({q["restaurant_name"] for q in qas if q.get("restaurant_name")})) + ".")
    st.markdown("**Across all restaurants**")
    for qa in general:
        with st.expander(qa["question"]):
            st.markdown(qa["answer"])


# ---------------------------------------------------------------------------
# Review search
# ---------------------------------------------------------------------------
def page_search(df: pd.DataFrame):
    st.title("Search reviews")
    st.caption("Full-text search over the last 12 months of reviews (Atlas Search with English stemming: "
               "“roach” also finds “roaches”).")
    q = st.text_input("Search", value="roach mice dirty")
    c1, c2, c3 = st.columns(3)
    tier_f = c1.multiselect("Tier", D.TIERS, default=D.TIERS)
    star_opts = {1: "★", 2: "★★", 3: "★★★", 4: "★★★★", 5: "★★★★★"}
    stars_sel = c2.multiselect("Rating", list(star_opts), default=list(star_opts), format_func=lambda k: star_opts[k])
    open_only = c3.checkbox("Open only", value=True)
    if not q.strip():
        return
    docs, mode = D.search_reviews(q, limit=60)
    by_id = df.set_index("_id")
    shown = 0
    for d in docs:
        g = d.get("gmap_id")
        if g not in by_id.index:
            continue
        r = by_id.loc[g]
        if r["tier"] not in tier_f or (open_only and not r["is_open"]):
            continue
        if int(d.get("rating") or 0) not in stars_sel:
            continue
        shown += 1
        stars = "★" * int(d.get("rating") or 0)
        st.markdown(f"**{r['name']}** · {badge(r['tier'])} · {stars} · {month_label(d.get('review_ts'))} · "
                    f"{r['area'] or ''}")
        st.write((d.get("text") or "")[:350])
        if r.get("linked_to_inspections"):
            st.caption(f"City inspections (12 months to the score): fail rate {pct(r.get('fail_rate_12m'))}")
        else:
            st.caption("No city inspection record linked.")
        st.button("Open restaurant →", key=f"open_{d.get('_id')}", on_click=open_page, args=(g,))
        st.divider()
        if shown >= 25:
            break
    st.caption(f"{shown} results shown · {'Atlas Search' if mode == 'atlas_search' else 'plain text match'}")
    st.info("Reviews alone are not the score: restaurants with pest reviews appear in every tier. The inspection line "
            "shows whether the city recorded a problem.")


# ---------------------------------------------------------------------------
# How it works
# ---------------------------------------------------------------------------
def page_about():
    st.title("How it works")
    st.caption("From the model card. Statistical estimates for research, not judgments about any business.")
    card = D.model_card()
    a, b = st.columns(2)
    with a.container(border=True, height="stretch"):
        st.subheader("🎯 Target")
        st.markdown("For each restaurant and scoring month: **will Google mark it permanently closed 13-24 months "
                    "later?** (closure date = its last review). The 12 months right before a closure are left out, so "
                    "the model learns *early* signals, not the final collapse. Training 2008-2015 · validation 2016 · "
                    "test 2017 (pre-COVID).")
    with b.container(border=True, height="stretch"):
        st.subheader("🧩 Features (data up to the scoring month only)")
        st.markdown("- **Review volume**: reviews per month (3/6/12 months), vs similar restaurants, trend, months since last review\n"
                    "- **Ratings**: average rating (3/6/12 months), change, share of 1-2★, vs similar restaurants\n"
                    "- **Engagement**: owner response rate and change, photos, written reviews\n"
                    "- **Track record**: months on Google, price level, category\n"
                    "- **City inspections** (Chicago, linked restaurants): fail rate vs city, complaint inspections, "
                    "No Entry, months since last inspection, risk level")
    with st.container(border=True):
        st.subheader("🏷️ Tiers")
        st.markdown("Restaurants are ranked by predicted risk against all restaurants scored in the same month: "
                    "**At risk** = riskiest 20%, **OK** = next 40%, **Successful** = remaining 40%. Cut-offs come from where "
                    "closure rates jump in the validation year; ranking within each month keeps tiers comparable while "
                    "Google review volume grows.")
    c, d = st.columns(2)
    with c.container(border=True, height="stretch"):
        st.subheader("⚠️ Things to know")
        st.markdown("\n".join(f"- {t}" for t in THINGS_TO_KNOW))
    with d:
        with st.container(border=True):
            st.subheader("🧠 Models")
            aucs = {}
            for _, m in (card[card["section"] == "model"].iterrows() if not card.empty else []):
                v = m["value"] if isinstance(m["value"], dict) else json.loads(m["value"] or "{}")
                aucs[m["item"]] = v.get("test_auc")
            st.markdown("| Model | Scores | Test ROC-AUC |\n|---|---|---|\n"
                        f"| Reviews + city inspections | Chicago restaurants linked to an inspection record | {num(aucs.get('lr_reviews_insp_chicago'), '{:.3f}')} |\n"
                        f"| Reviews only (trained on IL, IN, MI, OH, WI) | Chicago restaurants without an inspection link | {num(aucs.get('lr_reviews_all'), '{:.3f}')} |")
            st.caption("Logistic regression (Spark MLlib). ROC-AUC 0.5 = random ranking, 1.0 = perfect.")
        with st.container(border=True):
            st.subheader("📈 Back-test (2017)")
            bt = card[(card["section"] == "backtest") & (card["item"] == "lr_reviews_insp_chicago")] if not card.empty else card
            if len(bt):
                v = bt.iloc[0]["value"] if isinstance(bt.iloc[0]["value"], dict) else json.loads(bt.iloc[0]["value"])
                bdf = pd.DataFrame({"tier": D.TIERS, "closed": [v.get(t, 0) for t in D.TIERS]})
                ch = (alt.Chart(bdf).mark_bar().encode(
                    y=alt.Y("tier:N", sort=D.TIERS, title=None, axis=alt.Axis(domain=False, ticks=False, labelFontSize=13)),
                    x=alt.X("closed:Q", axis=None, scale=alt.Scale(domain=[0, max(bdf["closed"].max(), 0.01) * 1.3])),
                    color=alt.Color("tier:N", scale=alt.Scale(domain=D.TIERS, range=["#B85042", "#D9A441", "#5E8C6A"]), legend=None))
                      .properties(height=120))
                txt = ch.mark_text(align="left", dx=5, fontSize=13).encode(text=alt.Text("closed:Q", format=".1%"))
                st.altair_chart((ch + txt).configure_view(stroke=None).configure_axis(grid=False), width="stretch")
                st.caption("Share of restaurant-quarters in 2017 that closed 13-24 months later (Chicago model; the "
                           "test year was never used for tuning).")


THINGS_TO_KNOW = [
    "Google reviews end in April 2021; everything shown (scores, reviews, inspections) is as of then.",
    "Scores from March 2020 on fall in the COVID period. Downtown restaurants lost most of their reviews in 2020, which "
    "pushes downtown areas up the At risk ranking.",
    "Google review volume grew sharply from 2017, shifting scores upward over time, so tiers are ranked within each month.",
    "“Closed” means Google marks the restaurant permanently closed; the date is the last review, which can trail the real closure.",
    "Some open restaurants stopped getting reviews; their score month is shown (“no reviews since …”).",
    "About 10% of scored Chicago restaurants aren't linked to a city inspection record; they use the reviews-only model.",
    "Reasons show the model's main drivers that can be stated from the restaurant's own data; watch signals are simple "
    "warnings shown regardless of tier.",
    "Violation numbers and titles follow the city's list in use at the time (it changed in July 2018).",
]


# ---------------------------------------------------------------------------
def main():
    st.sidebar.markdown(f"## {APP_NAME}")
    st.sidebar.caption("Chicago · Google reviews + City inspections · scores as of **April 2021**")
    if "page" not in st.session_state:
        st.session_state["page"] = PAGES[0]
    st.sidebar.radio("Page", PAGES, key="page", label_visibility="collapsed")
    df = D.restaurants()
    D.AREA_LABEL, D.AREA_PLURAL = D.area_labels(df)
    page = st.session_state["page"]
    if page == PAGES[0]:
        page_overview(df)
    elif page == PAGES[1]:
        page_restaurant(df)
    elif page == PAGES[2]:
        page_search(df)
    else:
        page_about()
    footer()


main()
