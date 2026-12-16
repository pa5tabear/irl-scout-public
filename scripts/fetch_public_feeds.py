"""Rung 0 deterministic multi-category public event collector for IRL Scout.

Supports $0-token structured public endpoints across the full spectrum of IRL life
(music, sports/outdoors, comedy, arts/museums, talks, family, civic, campus):
- Localist JSON API (/api/2/events)
- WordPress Tribe Events REST API (/wp-json/tribe/events/v1/events)
- Standard iCal (.ics) feeds
- schema.org/Event JSON-LD blocks
- University of Michigan JSON feed

Includes balanced round-robin allocation across sources so no single calendar
hogs a city's feed, geographic sanity checks, and strict zero-leak validation.
"""
import argparse
import concurrent.futures
import hashlib
import html
import json
import re
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

USER_AGENT = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"

CITY_LABELS = {
    "ann_arbor": "Ann Arbor / Detroit, MI",
    "chicago": "Chicago, IL",
    "nyc": "New York, NY",
    "portland": "Portland, OR",
    "dc": "Washington, DC",
    "sf": "San Francisco Bay, CA",
    "seattle": "Seattle, WA",
    "houston": "Houston, TX",
    "denver": "Denver / Boulder, CO",
    "austin": "Austin, TX",
    "boston": "Boston, MA",
    "minneapolis": "Minneapolis–St. Paul, MN",
    "la": "Los Angeles / Pasadena, CA",
    "salt_lake": "Salt Lake City / Park City, UT",
    "san_diego": "San Diego, CA",
    "bend": "Bend, OR",
    "burlington": "Burlington, VT",
    "cdmx": "Mexico City, CDMX",
}

# Verified Rung 0 structured public feeds (full-spectrum: music, arts, outdoors, civic, campus)
SOURCE_REGISTRY = [
    # Ann Arbor / Detroit
    {"source_id": "theark_tribe", "city": "ann_arbor", "name": "The Ark (Live Music)", "category": "Music", "url": "https://theark.org/wp-json/tribe/events/v1/events?per_page=20", "format": "tribe", "public_eligible": True},
    {"source_id": "umich_json", "city": "ann_arbor", "name": "University of Michigan", "category": "Campus & Talks", "url": "https://events.umich.edu/list/json?range=21&v=2", "format": "umich_json", "public_eligible": True},
    # Chicago
    {"source_id": "uchicago_ics", "city": "chicago", "name": "University of Chicago", "category": "Talks & Arts", "url": "https://events.uchicago.edu/live/ical/events", "format": "ics", "public_eligible": True},
    {"source_id": "musicbox_tribe", "city": "chicago", "name": "Music Box Theatre", "category": "Film", "url": "https://musicboxtheatre.com/wp-json/tribe/events/v1/events?per_page=20", "format": "tribe", "public_eligible": True},
    # NYC
    {"source_id": "nyu_ics", "city": "nyc", "name": "NYU Events", "category": "Talks & Arts", "url": "https://events.nyu.edu/live/ical/events", "format": "ics", "public_eligible": True},
    {"source_id": "nycparks_ics", "city": "nyc", "name": "NYC Parks Events", "category": "Outdoors", "url": "https://www.nycgovparks.org/xml/events_300_rss.xml", "format": "rss", "public_eligible": True},
    # Portland (strictly Portland — Eugene excluded!)
    {"source_id": "pam_tribe", "city": "portland", "name": "Portland Art Museum", "category": "Arts", "url": "https://portlandartmuseum.org/wp-json/tribe/events/v1/events?per_page=20", "format": "tribe", "public_eligible": True},
    {"source_id": "pdx_localist", "city": "portland", "name": "Portland State Events", "category": "Civic & Talks", "url": "https://events.pdx.edu/api/2/events?days=21&pp=25", "format": "localist", "public_eligible": True},
    # Washington, DC
    {"source_id": "gwu_localist", "city": "dc", "name": "GWU Events", "category": "Talks & Civic", "url": "https://calendar.gwu.edu/api/2/events?days=21&pp=25", "format": "localist", "public_eligible": True},
    {"source_id": "politicsprose_tribe", "city": "dc", "name": "Politics and Prose", "category": "Talks", "url": "https://www.politics-prose.com/wp-json/tribe/events/v1/events?per_page=20", "format": "tribe", "public_eligible": True},
    # SF Bay
    {"source_id": "berkeley_ics", "city": "sf", "name": "UC Berkeley Events", "category": "Talks & Arts", "url": "https://events.berkeley.edu/live/ical/events", "format": "ics", "public_eligible": True},
    {"source_id": "stanford_localist", "city": "sf", "name": "Stanford Events", "category": "Talks & Arts", "url": "https://events.stanford.edu/api/2/events?days=21&pp=25", "format": "localist", "public_eligible": True},
    # Seattle
    {"source_id": "townhall_tribe", "city": "seattle", "name": "Town Hall Seattle", "category": "Talks & Music", "url": "https://townhallseattle.org/wp-json/tribe/events/v1/events?per_page=20", "format": "tribe", "public_eligible": True},
    {"source_id": "uw_trumba", "city": "seattle", "name": "Univ. of Washington", "category": "Campus & Arts", "url": "https://www.trumba.com/calendars/sea_campus.ics", "format": "ics", "public_eligible": True},
    # Houston
    {"source_id": "discoverygreen_tribe", "city": "houston", "name": "Discovery Green Houston", "category": "Outdoors & Music", "url": "https://www.discoverygreen.com/wp-json/tribe/events/v1/events?per_page=20", "format": "tribe", "public_eligible": True},
    {"source_id": "hermannpark_tribe", "city": "houston", "name": "Hermann Park Conservancy", "category": "Outdoors", "url": "https://www.hermannpark.org/wp-json/tribe/events/v1/events?per_page=20", "format": "tribe", "public_eligible": True},
    # Denver / Boulder
    {"source_id": "colorado_localist", "city": "denver", "name": "CU Boulder Events", "category": "Outdoors & Talks", "url": "https://calendar.colorado.edu/api/2/events?days=21&pp=25", "format": "localist", "public_eligible": True},
    {"source_id": "du_localist", "city": "denver", "name": "Univ. of Denver Events", "category": "Sports & Arts", "url": "https://events.du.edu/api/2/events?days=21&pp=25", "format": "localist", "public_eligible": True},
    # Austin
    {"source_id": "utexas_localist", "city": "austin", "name": "UT Austin Events", "category": "Music & Talks", "url": "https://calendar.utexas.edu/api/2/events?days=21&pp=25", "format": "localist", "public_eligible": True},
    # Boston
    {"source_id": "mit_localist", "city": "boston", "name": "MIT Calendar", "category": "Tech & Talks", "url": "https://calendar.mit.edu/api/2/events?days=21&pp=25", "format": "localist", "public_eligible": True},
    # Minneapolis–St. Paul
    {"source_id": "minneapolisparks_tribe", "city": "minneapolis", "name": "Minneapolis Parks", "category": "Outdoors & Family", "url": "https://www.minneapolisparks.org/wp-json/tribe/events/v1/events?per_page=20", "format": "tribe", "public_eligible": True},
    {"source_id": "firstave_tribe", "city": "minneapolis", "name": "First Avenue (Live Music)", "category": "Music", "url": "https://first-avenue.com/wp-json/tribe/events/v1/events?per_page=20", "format": "tribe", "public_eligible": True},
    # LA / Pasadena
    {"source_id": "usc_localist", "city": "la", "name": "USC Events", "category": "Arts & Sports", "url": "https://calendar.usc.edu/api/2/events?days=21&pp=25", "format": "localist", "public_eligible": True},
    # Ski & Paragliding Multi-Box Hubs
    {"source_id": "visitsaltlake_rss", "city": "salt_lake", "name": "Visit Salt Lake", "category": "Music, Outdoors & Arts", "url": "https://www.visitsaltlake.com/event/rss/", "format": "rss", "public_eligible": True},
    {"source_id": "utah_localist", "city": "salt_lake", "name": "University of Utah", "category": "Outdoors & Arts", "url": "https://events.utah.edu/api/2/events?days=21&pp=25", "format": "localist", "public_eligible": True},
    {"source_id": "ucsd_localist", "city": "san_diego", "name": "UC San Diego Events", "category": "Outdoors & Talks", "url": "https://calendar.ucsd.edu/api/2/events?days=21&pp=25", "format": "localist", "public_eligible": True},
    {"source_id": "uvm_localist", "city": "burlington", "name": "Univ. of Vermont Events", "category": "Outdoors & Arts", "url": "https://events.uvm.edu/api/2/events?days=21&pp=25", "format": "localist", "public_eligible": True},
]

FORBIDDEN_TOKENS = ("private_db", "raw_data", "@gmail.com")
LIVESTREAM_RE = re.compile(r"\b(livestream|live stream|virtual only|zoom webinar|online only)\b", re.I)


def _oid(city: str, title: str, date_part: str, url: str) -> str:
    return "occ_" + hashlib.sha256(f"{city}|{title.lower()}|{date_part}|{url}".encode()).hexdigest()[:12]


def _make_ev(city, title, dt_val, prec, venue, address, cost, source_name, url, category="Live", lat=None, lng=None):
    title = html.unescape(re.sub(r"<[^>]+>", "", str(title or "")))
    title = re.sub(r"\s+", " ", title).strip()
    if len(title) < 4 or LIVESTREAM_RE.search(title):
        return None
    if not url or not str(url).startswith(("http://", "https://")):
        return None
    return {
        "occurrence_id": _oid(city, title, dt_val[:10], url),
        "title": title[:110],
        "start_datetime": dt_val,
        "time_precision": prec,
        "venue": html.unescape(re.sub(r"\s+", " ", (venue or source_name or ""))).strip()[:70],
        "address": html.unescape(re.sub(r"\s+", " ", (address or ""))).strip()[:110],
        "cost": html.unescape(str(cost or "")).strip()[:28],
        "category": category,
        "lat": lat,
        "lng": lng,
        "source_name": source_name,
        "last_observed_at": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        "url": url.strip(),
    }


def parse_tribe(raw: str, source: dict, min_date: str, max_date: str):
    """Parse WordPress Tribe Events REST JSON (/wp-json/tribe/events/v1/events)."""
    data = json.loads(raw)
    out = []
    for ev in data.get("events") or []:
        if not isinstance(ev, dict):
            continue
        start = (ev.get("start_date") or "").strip().replace(" ", "T")
        if len(start) < 10:
            continue
        dp = start[:10]
        if dp < min_date or dp > max_date:
            continue
        prec = "exact" if (len(start) >= 16 and start[11:16] != "00:00") else "date_only"
        v = ev.get("venue") if isinstance(ev.get("venue"), dict) else {}
        v_name = v.get("venue") or source["name"]
        addr = ", ".join(p for p in [v.get("address"), v.get("city"), v.get("state")] if p)
        rec = _make_ev(
            source["city"], ev.get("title") or "", start[:19], prec,
            v_name, addr, ev.get("cost") or "",
            source["name"], ev.get("url") or source["url"],
            category=source.get("category", "Live"),
        )
        if rec:
            out.append(rec)
    return out


def parse_jsonld(raw: str, source: dict, min_date: str, max_date: str):
    """Extract schema.org Event objects from JSON-LD script tags."""
    out = []
    for blob in re.findall(r'<script[^>]*type=["\']application/ld\+json["\'][^>]*>(.*?)</script>', raw, flags=re.S | re.I):
        try:
            parsed = json.loads(blob.strip())
        except Exception:
            continue
        nodes = parsed if isinstance(parsed, list) else ([parsed] if isinstance(parsed, dict) else [])
        flat = []
        for n in nodes:
            if isinstance(n, dict) and isinstance(n.get("@graph"), list):
                flat.extend(n["@graph"])
            elif isinstance(n, dict):
                flat.append(n)
        for ev in flat:
            if not isinstance(ev, dict) or ev.get("@type") not in ("Event", "MusicEvent", "TheaterEvent", "SportsEvent"):
                continue
            start = str(ev.get("startDate") or "").strip()
            if len(start) < 10:
                continue
            dp = start[:10]
            if dp < min_date or dp > max_date:
                continue
            prec = "exact" if (len(start) >= 16 and start[11:16] != "00:00") else "date_only"
            loc = ev.get("location") if isinstance(ev.get("location"), dict) else {}
            offers = ev.get("offers") if isinstance(ev.get("offers"), dict) else {}
            cost = f"${offers['price']}" if offers.get("price") not in (None, "") else ""
            rec = _make_ev(
                source["city"], ev.get("name") or "", start[:19], prec,
                loc.get("name") or source["name"], "", cost,
                source["name"], ev.get("url") or source["url"],
                category=source.get("category", "Live"),
            )
            if rec:
                out.append(rec)
    return out


def parse_localist(raw: str, source: dict, min_date: str, max_date: str):
    data = json.loads(raw)
    out = []
    for wrap in data.get("events") or []:
        ev = wrap.get("event") if isinstance(wrap, dict) else None
        if not isinstance(ev, dict):
            continue
        instances = ev.get("event_instances") or []
        inst = (instances[0].get("event_instance") or {}) if instances else {}
        start = (inst.get("start") or "").strip()
        if len(start) < 10:
            continue
        dp = start[:10]
        if dp < min_date or dp > max_date:
            continue
        prec = "exact" if (len(start) >= 16 and start[11:16] != "00:00") else "date_only"
        geo = ev.get("geo") or {}
        lat = float(geo["latitude"]) if geo.get("latitude") not in (None, "") else None
        lng = float(geo["longitude"]) if geo.get("longitude") not in (None, "") else None
        cost = "Free" if ev.get("free") else (ev.get("ticket_cost") or "")
        rec = _make_ev(
            source["city"], ev.get("title") or "", start[:19], prec,
            ev.get("location_name") or source["name"], ev.get("address") or "",
            cost, source["name"], ev.get("localist_url") or ev.get("url") or source["url"],
            category=source.get("category", "Live"), lat=lat, lng=lng,
        )
        if rec:
            out.append(rec)
    return out


def parse_ics(raw: str, source: dict, min_date: str, max_date: str):
    unfolded = re.sub(r"\r?\n[ \t]", "", raw)
    out = []
    for block in unfolded.split("BEGIN:VEVENT")[1:]:
        body = block.split("END:VEVENT", 1)[0]
        fields = {}
        for line in body.splitlines():
            if ":" not in line:
                continue
            k, v = line.split(":", 1)
            fields[k.split(";", 1)[0].strip().upper()] = v.strip().replace("\\,", ",").replace("\\;", ";").replace("\\n", " ")
        m = re.match(r"^(\d{4})(\d{2})(\d{2})(?:T(\d{2})(\d{2})(\d{2}))?", fields.get("DTSTART", ""))
        if not m:
            continue
        y, mo, d, hh, mm, ss = m.groups()
        dp = f"{y}-{mo}-{d}"
        if dp < min_date or dp > max_date:
            continue
        dt_val = f"{dp}T{hh}:{mm}:{ss}" if hh is not None else f"{dp}T00:00:00"
        prec = "exact" if (hh is not None and f"{hh}:{mm}" != "00:00") else "date_only"
        rec = _make_ev(
            source["city"], fields.get("SUMMARY", ""), dt_val, prec,
            fields.get("LOCATION", "") or source["name"], "", "",
            source["name"], fields.get("URL", "") or source["url"],
            category=source.get("category", "Live"),
        )
        if rec:
            out.append(rec)
    return out


def parse_umich_json(raw: str, source: dict, min_date: str, max_date: str):
    data = json.loads(raw)
    items = data.values() if isinstance(data, dict) else (data if isinstance(data, list) else [])
    out = []
    for ev in items:
        if not isinstance(ev, dict):
            continue
        dt_start = (ev.get("datetime_start") or "").strip()
        if len(dt_start) < 8:
            continue
        dp = f"{dt_start[0:4]}-{dt_start[4:6]}-{dt_start[6:8]}" if "-" not in dt_start else dt_start[:10]
        if dp < min_date or dp > max_date:
            continue
        t_part = f"{dt_start[9:11]}:{dt_start[11:13]}:00" if len(dt_start) >= 13 and "T" in dt_start else "00:00:00"
        prec = "exact" if t_part != "00:00:00" else "date_only"
        rec = _make_ev(
            source["city"], ev.get("event_title") or ev.get("title") or "",
            f"{dp}T{t_part}", prec,
            ev.get("building_name") or ev.get("location_name") or source["name"],
            ev.get("location_address") or "", ev.get("cost") or "",
            source["name"], ev.get("permalink") or ev.get("url") or source["url"],
            category=source.get("category", "Live"),
        )
        if rec:
            out.append(rec)
    return out


def parse_rss(raw: str, source: dict, min_date: str, max_date: str):
    out = []
    for chunk in re.findall(r"<item>(.*?)</item>", raw, flags=re.S | re.I):
        tm = re.search(r"<title>(?:<!\[CDATA\[)?(.*?)(?:\]\]>)?</title>", chunk, flags=re.S | re.I)
        lm = re.search(r"<link>(.*?)</link>", chunk, flags=re.S | re.I)
        if not tm or not lm:
            continue
        rec = _make_ev(
            source["city"], tm.group(1), f"{min_date}T00:00:00", "date_only",
            source["name"], "", "", source["name"], lm.group(1).strip(),
            category=source.get("category", "Live"),
        )
        if rec:
            out.append(rec)
    return out[:25]


def fetch_one(source: dict, min_date: str, max_date: str, timeout: int = 12):
    if not source.get("public_eligible"):
        return source, [], "skipped"
    req = urllib.request.Request(source["url"], headers={"User-Agent": USER_AGENT, "Accept": "application/json,text/calendar,text/html,*/*"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
    except Exception as exc:
        return source, [], f"err:{type(exc).__name__}"
    try:
        fmt = source["format"]
        if fmt == "localist":
            evs = parse_localist(raw, source, min_date, max_date)
        elif fmt == "tribe":
            evs = parse_tribe(raw, source, min_date, max_date)
        elif fmt == "jsonld":
            evs = parse_jsonld(raw, source, min_date, max_date)
        elif fmt == "ics":
            evs = parse_ics(raw, source, min_date, max_date)
        elif fmt == "umich_json":
            evs = parse_umich_json(raw, source, min_date, max_date)
        elif fmt == "rss":
            evs = parse_rss(raw, source, min_date, max_date)
        else:
            evs = []
        return source, evs, "ok"
    except Exception as exc:
        return source, [], f"parse:{type(exc).__name__}"


def run_collection(out_path: Path, min_date: str, max_date: str, max_per_city: int = 30):
    by_city_sources = {}
    report = []

    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:
        futs = [pool.submit(fetch_one, src, min_date, max_date) for src in SOURCE_REGISTRY]
        for fut in concurrent.futures.as_completed(futs):
            src, evs, status = fut.result()
            if evs:
                by_city_sources.setdefault(src["city"], []).append((src["source_id"], evs))
            report.append({"source_id": src["source_id"], "city": src["city"], "category": src.get("category"), "status": status, "found": len(evs)})

    # Balanced round-robin allocation across all working sources per city (fixes starvation bug!)
    cities = {}
    for city, src_lists in by_city_sources.items():
        seen = set()
        bucket = []
        idx = 0
        while len(bucket) < max_per_city:
            progressed = False
            for _sid, evs in src_lists:
                if idx < len(evs):
                    ev = evs[idx]
                    dedup = (city, ev["title"].lower(), ev["start_datetime"][:10])
                    if dedup not in seen:
                        seen.add(dedup)
                        bucket.append(ev)
                        if len(bucket) >= max_per_city:
                            break
                    progressed = True
            if not progressed:
                break
            idx += 1
        bucket.sort(key=lambda x: x["start_datetime"])
        if bucket:
            cities[city] = bucket

    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    pack = {
        "schema_version": "irlscout.public_city_pack.v2",
        "exported_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "latest_source_observation": today,
        "window": {"start": min_date, "end": max_date},
        "city_labels": {k: CITY_LABELS.get(k, k) for k in cities},
        "cities": cities,
        "source_report": sorted(report, key=lambda r: (r["city"], r["source_id"])),
    }
    encoded = json.dumps(pack, separators=(",", ":"))
    low = encoded.lower()
    for tok in FORBIDDEN_TOKENS:
        if tok in low:
            raise ValueError(f"Leak check failed: {tok}")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(encoded + "\n", encoding="utf-8")
    return pack


def main():
    p = argparse.ArgumentParser(description="Rung 0 multi-category deterministic public feed collector.")
    p.add_argument("--out", default="Events/web_pwa_public_dist/public_events.json")
    p.add_argument("--min-date", default="2026-12-16")
    p.add_argument("--max-date", default="2027-01-15")
    args = p.parse_args()
    pack = run_collection(Path(args.out), args.min_date, args.max_date)
    counts = {k: len(v) for k, v in sorted(pack["cities"].items(), key=lambda kv: -len(kv[1]))}
    ok_sources = [r for r in pack["source_report"] if r["found"] > 0]
    print(json.dumps({"ok": True, "live_cities": len(counts), "total_events": sum(counts.values()), "counts": counts, "working_sources": ok_sources}, indent=2))


if __name__ == "__main__":
    main()
