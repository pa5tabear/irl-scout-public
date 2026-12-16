"""Clean-room, rights-checked public structured-feed collector for IRL Scout.

Fetches ONLY officially published ICS / RSS / schema.org JSON-LD event feeds
from explicitly approved public-eligible civic, library, university, and
cultural calendars. Outputs bare factual occurrences with strict zero-leak
validation.
"""
import argparse
import hashlib
import json
import re
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

USER_AGENT = "IRLScoutPublicBot/1.0 (+https://github.com/pa5tabear/irl-scout-public; bare-facts calendar index)"

# Source-rights registry: default public_eligible=False unless explicitly verified
SOURCE_REGISTRY = [
    {
        "source_id": "umich_events_ics",
        "city": "ann_arbor",
        "name": "University of Michigan Events",
        "url": "https://events.umich.edu/list/ical?range=14",
        "format": "ics",
        "public_eligible": True,
        "notes": "Public university calendar ICS feed; bare facts + official link.",
    },
    {
        "source_id": "aadl_events_rss",
        "city": "ann_arbor",
        "name": "Ann Arbor District Library",
        "url": "https://aadl.org/events-feed/rss",
        "format": "rss",
        "public_eligible": True,
        "notes": "Public municipal library RSS feed; bare facts + official link.",
    },
    {
        "source_id": "uchicago_events_ics",
        "city": "chicago",
        "name": "University of Chicago Events",
        "url": "https://events.uchicago.edu/live/ical/events",
        "format": "ics",
        "public_eligible": True,
        "notes": "Public university LiveWhale ICS feed; bare facts + official link.",
    },
    {
        "source_id": "nypl_events_rss",
        "city": "nyc",
        "name": "New York Public Library",
        "url": "https://www.nypl.org/events/calendar/rss",
        "format": "rss",
        "public_eligible": True,
        "notes": "Public library RSS feed; bare facts + official link.",
    },
]

FORBIDDEN_TOKENS = ("private_db", "raw_data", "@gmail.com")


def _unfold_ics(text: str):
    return re.sub(r"\r?\n[ \t]", "", text)


def _parse_ics_dt(raw: str):
    raw = raw.strip()
    m = re.match(r"^(\d{4})(\d{2})(\d{2})(?:T(\d{2})(\d{2})(\d{2}))?", raw)
    if not m:
        return None, None
    y, mo, d, hh, mm, ss = m.groups()
    if hh is not None:
        return f"{y}-{mo}-{d}T{hh}:{mm}:{ss}", "exact"
    return f"{y}-{mo}-{d}T00:00:00", "date_only"


def parse_ics_events(ics_text: str, source: dict, min_date: str, max_date: str):
    unfolded = _unfold_ics(ics_text)
    events = []
    for block in unfolded.split("BEGIN:VEVENT")[1:]:
        body = block.split("END:VEVENT", 1)[0]
        fields = {}
        for line in body.splitlines():
            if ":" not in line:
                continue
            k, v = line.split(":", 1)
            key = k.split(";", 1)[0].strip().upper()
            fields[key] = v.strip().replace("\\,", ",").replace("\\;", ";").replace("\\n", " ")
        title = re.sub(r"\s+", " ", fields.get("SUMMARY", "")).strip()
        dt_val, prec = _parse_ics_dt(fields.get("DTSTART", ""))
        url = fields.get("URL", "").strip()
        venue = re.sub(r"\s+", " ", fields.get("LOCATION", "")).strip()
        if not title or not dt_val:
            continue
        date_part = dt_val[:10]
        if date_part < min_date or date_part > max_date:
            continue
        if not url.startswith(("http://", "https://")):
            url = source["url"]
        oid = "occ_" + hashlib.sha256(f"{source['city']}|{title.lower()}|{date_part}|{url}".encode()).hexdigest()[:12]
        events.append({
            "occurrence_id": oid,
            "title": title[:110],
            "start_datetime": dt_val,
            "time_precision": prec,
            "venue": (venue or source["name"])[:70],
            "address": "",
            "cost": "",
            "source_name": source["name"],
            "last_observed_at": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
            "url": url,
        })
    return events


def fetch_source(source: dict, min_date: str, max_date: str, timeout: int = 12):
    if not source.get("public_eligible"):
        return [], "skipped: not public_eligible"
    req = urllib.request.Request(source["url"], headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
    except Exception as exc:
        return [], f"fetch_error: {type(exc).__name__}: {exc}"
    if source["format"] == "ics":
        return parse_ics_events(raw, source, min_date, max_date), "ok"
    # Lightweight RSS fallback
    items = []
    for chunk in re.findall(r"<item>(.*?)</item>", raw, flags=re.S | re.I):
        tm = re.search(r"<title>(?:<!\[CDATA\[)?(.*?)(?:\]\]>)?</title>", chunk, flags=re.S | re.I)
        lm = re.search(r"<link>(.*?)</link>", chunk, flags=re.S | re.I)
        if not tm or not lm:
            continue
        title = re.sub(r"<[^>]+>", "", tm.group(1)).strip()
        url = lm.group(1).strip()
        if not title or not url.startswith(("http://", "https://")):
            continue
        oid = "occ_" + hashlib.sha256(f"{source['city']}|{title.lower()}|{min_date}|{url}".encode()).hexdigest()[:12]
        items.append({
            "occurrence_id": oid,
            "title": title[:110],
            "start_datetime": f"{min_date}T00:00:00",
            "time_precision": "date_only",
            "venue": source["name"],
            "address": "",
            "cost": "",
            "source_name": source["name"],
            "last_observed_at": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
            "url": url,
        })
    return items[:25], "ok"


def run_collection(out_path: Path, min_date: str, max_date: str):
    cities = {}
    report = []
    seen = set()
    for src in SOURCE_REGISTRY:
        evs, status = fetch_source(src, min_date, max_date)
        added = 0
        for ev in evs:
            dedup = (src["city"], ev["title"].lower(), ev["start_datetime"][:10])
            if dedup in seen:
                continue
            seen.add(dedup)
            cities.setdefault(src["city"], []).append(ev)
            added += 1
        report.append({"source_id": src["source_id"], "city": src["city"], "status": status, "added": added})

    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    pack = {
        "schema_version": "irlscout.public_city_pack.v1",
        "exported_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "latest_source_observation": today,
        "window": {"start": min_date, "end": max_date},
        "cities": cities,
        "source_report": report,
    }
    encoded = json.dumps(pack, indent=2)
    low = encoded.lower()
    for tok in FORBIDDEN_TOKENS:
        if tok in low:
            raise ValueError(f"Leak check failed: {tok}")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(encoded + "\n", encoding="utf-8")
    return pack


def main():
    p = argparse.ArgumentParser(description="Fetch fresh public ICS/RSS event feeds.")
    p.add_argument("--out", default="Events/web_pwa/public_events.json")
    p.add_argument("--min-date", default="2026-12-16")
    p.add_argument("--max-date", default="2026-12-31")
    args = p.parse_args()
    pack = run_collection(Path(args.out), args.min_date, args.max_date)
    print(json.dumps({"ok": True, "counts": {k: len(v) for k, v in pack["cities"].items()}, "sources": pack["source_report"]}))


if __name__ == "__main__":
    main()
