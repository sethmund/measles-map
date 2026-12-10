"""Build measles_timeseries.json for the map's date slider.

US: county counts from the JHU line list (cases by report date), added up to each date.
Canada and Mexico: their sources only give the current total, so history_na.csv keeps one row per
province/state per day. Each run adds today's rows from measles_na_update.csv.

    python scripts/build_timeseries.py                  # daily, after update_measles_data.py
    python scripts/build_timeseries.py --backfill       # once: rebuild history_na.csv from git history
    python scripts/build_timeseries.py --jhu FILE.csv   # use a local copy of the JHU file
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import io
import json
import subprocess
import unicodedata
from collections import defaultdict
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
CURRENT = ROOT / "measles_na_update.csv"
HISTORY = ROOT / "history_na.csv"
OUT = ROOT / "measles_timeseries.json"
JHU_URL = "https://raw.githubusercontent.com/CSSEGISandData/measles_data/main/measles_county_all_updates.csv"
YEAR = 2026
NA = ("Canada", "Mexico")
# names a source used before, keyed by plain(); the State of Mexico was "México" (and once "Mexico") until Nov 2026
ALIASES = {("Mexico", "mexico"): "Estado de México"}


def plain(s: str) -> str:
    """Accent- and case-free key, so 'Michoacan' and 'Michoacán' are one state."""
    return "".join(c for c in unicodedata.normalize("NFKD", s) if not unicodedata.combining(c)).lower().strip()


def na_rows(text: str, fallback_date: str) -> list[dict]:
    out = []
    for r in csv.DictReader(io.StringIO(text)):
        if r.get("Country_Region") not in NA or not r.get("Province_State"):
            continue
        name = ALIASES.get((r["Country_Region"], plain(r["Province_State"])), r["Province_State"])
        if name in ("Unknown", "Unassigned", r["Country_Region"]):
            continue
        try:
            n = int(float(r.get("Confirmed") or 0))
        except ValueError:
            continue
        date = (r.get("Last_Update") or "")[:10] or fallback_date
        out.append({"date": date, "country": r["Country_Region"], "region": name, "confirmed": n})
    return out


def backfill() -> list[dict]:
    """Every committed snapshot of measles_na_update.csv, oldest first."""
    log = subprocess.run(["git", "log", "--reverse", "--format=%h %cI", "--", CURRENT.name],
                         cwd=ROOT, capture_output=True, text=True, check=True).stdout.split("\n")
    rows = []
    for line in filter(None, log):
        sha, when = line.split()
        text = subprocess.run(["git", "show", f"{sha}:{CURRENT.name}"], cwd=ROOT, capture_output=True,
                              text=True).stdout
        rows += na_rows(text, when[:10])
    return rows


def load_history() -> list[dict]:
    if not HISTORY.exists():
        return []
    with open(HISTORY, encoding="utf-8") as f:
        return [dict(r, confirmed=int(r["confirmed"])) for r in csv.DictReader(f)]


def save_history(rows: list[dict]) -> list[dict]:
    """One row per day and region, the last one seen that day; names follow today's spelling."""
    current = {plain(r["region"]): r["region"] for r in na_rows(CURRENT.read_text(encoding="utf-8"), "")}
    keep = {}
    for r in rows:
        name = current.get(plain(r["region"]), r["region"])
        keep[(r["date"], r["country"], name)] = r["confirmed"]
    out = [{"date": d, "country": c, "region": n, "confirmed": v} for (d, c, n), v in sorted(keep.items())]
    with open(HISTORY, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["date", "country", "region", "confirmed"])
        w.writeheader()
        w.writerows(out)
    return out


def week_ends(first: dt.date, last: dt.date) -> list[dt.date]:
    """Saturdays (MMWR week ends) from the first week of the year, then the latest data date."""
    d = first + dt.timedelta(days=(5 - first.weekday()) % 7)
    out = []
    while d < last:
        out.append(d)
        d += dt.timedelta(days=7)
    return out + [last]


def build(jhu: pd.DataFrame, history: list[dict]) -> dict:
    jhu = jhu[(jhu["outcome_type"] == "case_lab-confirmed") & jhu["date"].astype(str).str.startswith(str(YEAR))].copy()
    jhu["date"] = pd.to_datetime(jhu["date"].astype(str).str.strip()).dt.date
    jhu["fips"] = jhu["location_id"].astype(str).str.split(".").str[0].str.zfill(5)
    jhu["state"] = jhu["location_name"].astype(str).str.split(",").str[-1].str.strip()

    na_last = max((dt.date.fromisoformat(r["date"]) for r in history), default=dt.date(YEAR, 1, 1))
    last = max(jhu["date"].max(), na_last)
    dates = week_ends(dt.date(YEAR, 1, 1), last)

    def cumulative(frame: pd.DataFrame, key: str) -> dict:
        out = {}
        for k, grp in frame.groupby(key):
            by_day = grp.groupby("date")["value"].sum().sort_index()
            days, vals, total, i, series = list(by_day.index), list(by_day.values), 0, 0, []
            for d in dates:
                while i < len(days) and days[i] <= d:
                    total += int(vals[i]); i += 1
                series.append(total)
            if total:
                out[k] = series
        return out

    county = cumulative(jhu[jhu["location_type"] == "county"], "fips")
    region = cumulative(jhu, "state")

    # Canada and Mexico: the last total reported on or before each date; null before their history starts
    by_region = defaultdict(list)
    for r in history:
        by_region[(r["country"], r["region"])].append((dt.date.fromisoformat(r["date"]), r["confirmed"]))
    country = {"US": [sum(s[j] for s in region.values()) for j in range(len(dates))]}
    for c in NA:
        country[c] = [None] * len(dates)
    for (c, name), points in by_region.items():
        points.sort()
        series, i, cur = [], 0, None
        for d in dates:
            while i < len(points) and points[i][0] <= d:
                cur = points[i][1]; i += 1
            series.append(cur)
        region[name] = series
        country[c] = [None if v is None and t is None else (t or 0) + (v or 0) for t, v in zip(country[c], series)]

    return {"generated": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
            "dates": [d.isoformat() for d in dates],
            "na_start": min((r["date"] for r in history), default=None),
            "country": country, "region": region, "county": county}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--backfill", action="store_true", help="rebuild history_na.csv from git history first")
    ap.add_argument("--jhu", default=JHU_URL, help="JHU county file (path or URL)")
    args = ap.parse_args()

    rows = backfill() if args.backfill else load_history()
    rows += na_rows(CURRENT.read_text(encoding="utf-8"), dt.date.today().isoformat())
    history = save_history(rows)
    jhu = pd.read_csv(args.jhu, dtype={"location_id": str})
    data = build(jhu, history)
    OUT.write_text(json.dumps(data, separators=(",", ":")), encoding="utf-8")
    print(f"timeseries: {len(data['dates'])} dates through {data['dates'][-1]}, "
          f"{len(data['county'])} counties, {len(data['region'])} states/provinces")


if __name__ == "__main__":
    main()
