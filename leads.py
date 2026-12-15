#!/usr/bin/env python3
"""
Coffee shop openings lead pipeline for Dripos.

Pulls recent permit / license / inspection records from public open-data
portals (Socrata and ArcGIS), keeps the ones that look like coffee shops,
dedupes them into one row per business location, scores them, and writes
a SQLite database plus a CSV.

Standard library only. Python 3.9+.

Usage:
    python3 leads.py run                  # pull every enabled source (last 365 days)
    python3 leads.py run --days 90        # shorter window
    python3 leads.py run --only chicago_licenses,nyc_inspections
    python3 leads.py discover socrata data.cityofchicago.org r5kz-chrr
    python3 leads.py discover arcgis https://.../FeatureServer/0
    python3 leads.py stats
"""
import argparse
import csv
import io
import datetime as dt
import hashlib
import json
import os
import re
import sqlite3
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
SOURCES_FILE = os.path.join(HERE, "sources.json")
DB_FILE = os.path.join(HERE, "coffee_leads.db")
CSV_FILE = os.path.join(HERE, "coffee_leads.csv")
UA = "coffee-leads-pipeline/1.0 (open data research)"
PAGE = 5000

# --------------------------------------------------------------------------
# Coffee classification
# --------------------------------------------------------------------------
# Strong: the name almost certainly means a coffee business.
STRONG = [
    r"coffee", r"\bespresso", r"\broaster", r"\broastery", r"\broasting",
    r"\bbarista", r"\blattes?\b", r"\bcappuccino", r"\bcold ?brew", r"\bkaffe",
    r"\bcaff[eè]\b", r"\bjava\b", r"\bbrew(ing)? bar\b", r"boba", r"\bcafecito", r"\broast\b",
    r"\btea ?house\b", r"\bbubble tea\b", r"\bmatcha\b", r"\bdrive ?thru brew",
]
# A "cafe" name is often a coffee shop, sometimes a diner. Scored lower than strong.
CAFE = [r"\bcaf[eé]s?\b", r"\bkafe\b", r"\bcafeteria\b"]
# Keyword: coffee-ish words that count on their own (no category needed), but
# score lower than "strong" because they're noisier ("Grounded Yoga", "Tea Party").
# Dropped if the dataset's category field says something clearly non-food.
KEYWORD = [
    r"\bbrews?\b", r"\bgrinds?\b", r"\bgrounds\b", r"\bgrounded\b", r"\bcups?\b",
    r"\btea\b", r"\bperks?\b",
]
# Weak: only counts when the category field also points at coffee/food service.
WEAK = [
    r"\bbeans?\b", r"\bgrind\b", r"\bmug\b", r"\bbakery\b", r"\bdonuts?\b", r"\bbagels?\b",
]
# Things that match the patterns above but are not coffee shops.
NEGATIVE = [
    r"brewery", r"brewing co", r"brewpub", r"\bbeer", r"taproom", r"winery",
    r"internet cafe", r"cyber cafe", r"\bliquor", r"cannabis", r"dispensary",
    r"\bvape", r"smoke shop", r"hookah", r"laundr", r"coffee table", r"vending",
    r"gas station", r"bookkeeping", r"\bplatte\b", r"cafeteria", r"\bjavascript",
    r"java (software|dev)", r"\bbeanie", r"bean bag", r"coffee ?break service",
    # Excluded on request (restaurant-type names), even if they also say coffee/cafe:
    r"\bsandwich(es)?\b", r"\bburgers?\b", r"\bbowls\b", r"\bplates\b",
]
# Extra noise filters that only apply to KEYWORD-level matches, so a real
# "Grounded Coffee" still gets through but "Grounds Maintenance LLC" doesn't.
KEYWORD_NEGATIVE = [
    r"landscap", r"\blawns?\b", r"grounds? ?(maintenance|keeping|care|crew|service)", r"playground",
    r"campground", r"fairground", r"underground", r"background", r"\bworld cup\b", r"\btea ?party\b",
    r"\bcounsel", r"therap", r"\byoga\b", r"\bfitness\b", r"\bchurch\b", r"ministr", r"electric",
    r"plumb", r"roofing", r"construct", r"\bgolf\b", r"\bhockey\b", r"\bsoccer\b", r"trophy",
    r"\bauto\b", r"towing", r"\bperkins\b",
]
# Category text that clearly isn't food (vetoes a KEYWORD match). Numeric NAICS
# codes are vetoed unless they're food-related (72, 311, 4452, 4459).
NONFOOD_CATEGORY = [
    r"landscap", r"construct", r"contractor", r"repair", r"cleaning", r"janitorial", r"real estate",
    r"consult", r"legal", r"account", r"insurance", r"salon", r"barber", r"beauty", r"nail",
    r"automotive", r"\bauto\b", r"transport", r"trucking", r"plumb", r"electric", r"roofing",
    r"medical", r"health care", r"dental", r"fitness", r"religious", r"software", r"computer",
    r"apparel", r"clothing", r"jewelry", r"tattoo", r"cannabis", r"tobacco", r"liquor",
]
NEGATIVE_CATEGORY = [r"coffee-break service", r"door-to-door", r"holding compan"]
# Category / activity text that confirms a coffee business (NYC cuisine, NAICS, etc.)
COFFEE_CATEGORY = [r"coffee", r"\btea\b"]
NAICS_CATEGORY = [r"722515", r"snack and nonalcoholic beverage"]  # snack bars: coffee, juice, donuts, ice cream...
FOOD_CATEGORY = [r"food", r"restaurant", r"bakery", r"bakeries", r"donut", r"beverage",
                 r"cafe", r"caf[eé]", r"eating", r"dining", r"7225"]
CHAINS = [
    "starbucks", "dunkin", "peet's", "peets coffee", "tim horton", "dutch bros", "caribou coffee",
    "scooter's coffee", "scooters coffee", "biggby", "ziggi", "7 brew",
    "seven brew", "black rifle", "philz", "blue bottle", "la colombe",
    "coffee bean & tea leaf", "coffee bean and tea leaf", "panera",
    "mcdonald", "krispy kreme", "einstein", "tropical smoothie", "jamba",
    "kung fu tea", "gong cha", "sharetea", "the human bean", "pj's coffee",
    "aroma joe", "crimson cup", "foxtail coffee", "summermoon", "ziggis",
    "bigby", "costa coffee", "joe & the juice", "joe and the juice",
    # Added Nov 2026 after reviewing real leads: chains / franchises / multi-unit brands
    "cotti coffee", "luckin", "blank street", "colectivo", "mojo coffee", "coco fresh", "coco bubble tea",
    "qamaria", "qahwah house", "haraz coffee", "27 club coffee", "black rock coffee", "hteao", "htea opco",
    "black sheep coffee", "bluestone lane", "gregorys coffee", "gregory's coffee", "matto espresso",
    "intelligentsia", "stumptown", "la colombe", "caffe nero", "pret a manger", "le pain quotidien",
    "paris baguette", "tous les jours", "85c bakery", "tiger sugar", "chatime", "ten ren", "boba guys",
    "yi fang", "vivi bubble tea", "teapulse", "tea villa", "molly tea", "chagee", "heytea", "mixue",
    "kung fu", "presotea", "happy lemon", "it's boba time", "ding tea", "sweetgreen", "panera",
    "keke's breakfast", "kekes breakfast", "toasted yolk", "another broken egg", "flying biscuit",
    "first watch", "snooze", "cheddar's", "mimi's cafe", "einstein bros", "bruegger", "dunkin",
    "tim hortons", "krispy", "crumbl", "nothing bundt", "cinnabon", "auntie anne", "smoothie king",
    "tropical smoothie", "jamba", "playa bowls", "frontier rodeo", "white buffalo coffee",
    "aroma joe", "biggby", "ziggi", "scooters", "dutch bros", "7 brew", "seven brew", "human bean",
    "summer moon", "summermoon", "philz", "peet", "caribou", "coffee beanery", "port city java",
    "black rifle", "pj's", "cc's coffee", "joe coffee company", "think coffee",
    "birch coffee", "variety coffee", "partners coffee", "devocion", "maman", "ralph's coffee",
    "gloria jean", "dunn bros", "tea-rek'z",
    "7brew", "la la land", "bitty & beau", "bitty and beau", "daydreamer coffee", "better buzz",
    "lucky goat coffee", "spiller park",
]
# Places that serve coffee but are not independent coffee shops: never leads.
NON_SHOP = [
    r"\bhotel\b", r"\bresort\b", r"\bcasino\b", r"\bairport\b", r"\bterminal\b", r"\bconcourse\b",
    r"food court", r"\bconcession", r"\bstadium\b", r"\barena\b", r"\bhospital\b", r"medical center",
    r"\buniversity\b", r"\bcollege\b", r"\bcampus\b", r"dining hall", r"\bdeli\b", r"\bbodega\b",
    r"grocery", r"supermarket", r"\bconvenience\b", r"mini ?mart", r"\bpharmacy\b", r"gas station",
    r"\bpub\b", r"biergarten", r"\btavern\b", r"bar & grill", r"bar and grill", r"\bcatering\b",
    # contract food service and corporate / office cafeterias
    r"\beurest\b", r"compass group", r"\baramark\b", r"\bsodexo\b", r"bon appetit management",
    r"restaurant associates", r"\bflik\b", r"\bcanteen\b", r"guckenheimer", r"\bcorporate\b",
    r"\baccenture\b", r"\bdeloitte\b", r"\bjpmorgan\b", r"goldman sachs", r"morgan stanley",
    r"\bgoogle\b", r"\bamazon\b", r"\bmicrosoft\b", r"\bbloomberg\b", r"\bpwc\b", r"\bkpmg\b",
]
# Your own additions, without touching code: filters.json
#   {"chains": ["some brand"], "not_shops": ["regex"], "exclude_names": ["exact shop name"]}
try:
    _F = json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "filters.json")))
except Exception:
    _F = {}
CHAINS = list(dict.fromkeys(c.lower() for c in CHAINS + _F.get("chains", [])))
NON_SHOP = NON_SHOP + _F.get("not_shops", [])
EXCLUDE_NAMES = {n.strip().lower() for n in _F.get("exclude_names", [])}

def _c(ps):
    return [re.compile(p, re.I) for p in ps]


_strong, _cafe, _weak, _neg = _c(STRONG), _c(CAFE), _c(WEAK), _c(NEGATIVE)
_negcat, _coffeecat, _foodcat = _c(NEGATIVE_CATEGORY), _c(COFFEE_CATEGORY), _c(FOOD_CATEGORY)
_naicscat = _c(NAICS_CATEGORY)
_nonshop = _c(NON_SHOP)
_kw, _kwneg, _nonfood = _c(KEYWORD), _c(KEYWORD_NEGATIVE), _c(NONFOOD_CATEGORY)


def nonfood_category(cat):
    c = (cat or "").strip()
    if re.fullmatch(r"\d{2,6}", c):
        return not re.match(r"(72|311|4452|4459)", c)
    return any(p.search(c) for p in _nonfood)


def classify(name, category_text=""):
    """Return (match_level, chain). match_level is one of
    strong | category | cafe | keyword | naics | weak | None (not a coffee lead)."""
    text = (name or "").strip()
    cat = (category_text or "").strip()
    low = text.lower()
    if any(p.search(text) for p in _neg) or any(p.search(cat) for p in _negcat):
        return None, None
    if any(p.search(text) for p in _nonshop) or low in EXCLUDE_NAMES:
        return None, None
    chain = next((c for c in CHAINS if c in low), None)
    if chain or any(p.search(text) for p in _strong):
        return "strong", chain
    if cat and any(p.search(cat) for p in _coffeecat):
        return "category", None
    if any(p.search(text) for p in _cafe):
        return "cafe", None
    if any(p.search(text) for p in _kw) and not any(p.search(text) for p in _kwneg):
        # A category that's present but clearly not food (e.g. NAICS landscaping) vetoes it.
        if not nonfood_category(cat):
            return "keyword", None
    if cat and any(p.search(cat) for p in _naicscat):
        return "naics", None
    if cat and any(p.search(text) for p in _weak) and any(p.search(cat) for p in _foodcat):
        return "weak", None
    return None, None


# --------------------------------------------------------------------------
# HTTP helpers
# --------------------------------------------------------------------------
def http_json(url, params=None, retries=4, post=False):
    """GET (or form POST, for queries too long for a URL) and parse JSON."""
    body = None
    if params and post:
        body = urllib.parse.urlencode(params).encode()
    elif params:
        url = url + ("&" if "?" in url else "?") + urllib.parse.urlencode(params)
    headers = {"User-Agent": UA, "Accept": "application/json"}
    if body:
        headers["Content-Type"] = "application/x-www-form-urlencoded"
    token = os.environ.get("SOCRATA_APP_TOKEN")
    if token and "/resource/" in url:
        headers["X-App-Token"] = token
    last = None
    for i in range(retries):
        try:
            req = urllib.request.Request(url, data=body, headers=headers)
            with urllib.request.urlopen(req, timeout=90) as r:
                return json.loads(r.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", "replace")[:500]
            last = f"HTTP {e.code}: {body}"
            if e.code in (400, 403, 404):
                break
        except Exception as e:  # network blips
            last = repr(e)
        time.sleep(2 ** i)
    raise RuntimeError(f"{last} <- {url[:300]}")


# --------------------------------------------------------------------------
# Connectors
# --------------------------------------------------------------------------
def socrata_like(fields, words):
    parts = []
    for f in fields:
        for w in words:
            parts.append(f"upper({f}) like '%{w.upper()}%'")
    return "(" + " OR ".join(parts) + ")"


# Server-side pre-filter (substring match, so ROAST also catches ROASTERS, GROUND
# catches GROUNDS/GROUNDED, TEA catches TEA HOUSE). classify() then decides what
# actually counts, so a word added here must also be in one of the lists above.
DEFAULT_WORDS = ["COFFEE", "ESPRESSO", "CAFE", "CAFÉ", "ROAST", "BREW", "JAVA",
                 "LATTE", "BEAN", "BARISTA", "BOBA", "TEA", "GRIND", "GROUND", "CUP", "PERK",
                 "MATCHA", "KAFFE",
                 "STARBUCKS", "DUNKIN", "DUTCH BROS", "PEET", "CARIBOU",
                 "SCOOTER", "BIGGBY", "7 BREW", "PHILZ"]


def mapped_fields(src):
    out = []
    for v in src["fields"].values():
        for part in (v if isinstance(v, list) else str(v).split("|")):
            if part and part not in out:
                out.append(part)
    return out


def since_literal(src, since):
    """How a source stores its date: a real date column (default), text like 20261201
    (date_format yyyymmdd) or text like 2026-12-01 (date_format iso_text)."""
    fmt = src.get("date_format")
    if fmt == "yyyymmdd":
        return since.strftime("%Y%m%d")
    if fmt == "iso_text":
        return since.isoformat()
    return f"{since.isoformat()}T00:00:00"


def socrata_queries(src, since):
    """Return (base_url, params) for a source. Plain sources pull matching rows;
    mode=first_appearance sources group by facility and keep the ones whose
    FIRST record falls inside the window (for inspection-only datasets)."""
    base = f"https://{src['domain']}/resource/{src['dataset']}.json"
    df = src["date_field"]
    name_fields = src.get("filter_fields") or [src["fields"]["name"]]
    where = []
    if src.get("server_filter", True):
        where.append(socrata_like(name_fields, src.get("words", DEFAULT_WORDS)))
    if src.get("extra_where"):
        where.append(f"({src['extra_where']})")
    if src.get("mode") == "first_appearance":
        group = src["group_fields"]
        params = {"$select": ",".join(group) + f", min({df}) as first_date, count(*) as n_records",
                  "$group": ",".join(group),
                  "$having": f"first_date >= '{since.isoformat()}T00:00:00'",
                  "$order": "first_date DESC"}
    else:
        where.insert(0, f"{df} >= '{since_literal(src, since)}'")
        params = {"$select": ",".join(mapped_fields(src) + ([df] if df not in mapped_fields(src) else [])),
                  "$order": f"{df} DESC"}
    if where:
        params["$where"] = " AND ".join(where)
    return base, params


CACHE = {}


def fetch_socrata(src, since):
    base, params = socrata_queries(src, since)
    params = dict(params, **{"$limit": 50000})
    url = base + "?" + urllib.parse.urlencode(params)
    if src["id"] in CACHE:  # pre-fetched rows, keyed by source id
        return CACHE[src["id"]]
    out, offset, dropped = [], 0, []
    while True:
        params["$offset"] = offset
        try:
            rows = http_json(base, params)
        except RuntimeError as e:
            # A dataset renamed or removed a column: drop it from the query and try again,
            # so one missing optional column doesn't lose the whole source.
            m = re.search(r"No such column: (\w+)", str(e))
            sel = [c.strip() for c in params.get("$select", "").split(",")]
            if m and m.group(1) in sel and len(dropped) < 8:
                dropped.append(m.group(1))
                params["$select"] = ",".join(c for c in sel if c != m.group(1))
                continue
            raise
        out.extend(rows)
        if len(rows) < 50000:
            break
        offset += 50000
    if dropped:
        print(f"  {src['id']}: column(s) no longer in the dataset, skipped: {', '.join(dropped)}")
    return out


def fetch_arcgis(src, since):
    url = src["url"].rstrip("/") + "/query"
    df = src["date_field"]
    if src.get("dateless"):  # no date column: new records are spotted against earlier runs (cmd_run)
        where = ["1=1"]
    elif src.get("date_is_string"):
        where = [f"{df} >= '{since.isoformat()}'"]
    else:
        where = [f"{df} >= DATE '{since.isoformat()}'"]
    if src.get("server_filter", True):
        nf = src.get("filter_fields") or [src["fields"]["name"]]
        where.append(socrata_like(nf, src.get("words", DEFAULT_WORDS)))
    if src.get("extra_where"):
        where.append(f"({src['extra_where']})")
    out, offset = [], 0
    while True:
        params = {"where": " AND ".join(where), "outFields": "*", "f": "json",
                  "resultOffset": offset, "resultRecordCount": 2000,
                  "returnGeometry": "true", "outSR": 4326}
        # ArcGIS servers reject long GET URLs; POST the same query when it's long.
        long_q = len(urllib.parse.urlencode(params)) > 1500
        data = http_json(url, params, post=long_q)
        if "error" in data:
            raise RuntimeError(json.dumps(data["error"])[:500])
        feats = data.get("features", [])
        for f in feats:
            row = dict(f.get("attributes", {}))
            g = f.get("geometry") or {}
            if "x" in g:
                row["_lon"], row["_lat"] = g["x"], g["y"]
            out.append(row)
        if not data.get("exceededTransferLimit") or not feats:
            break
        offset += len(feats)
    return out


def word_hit(text, words=None):
    t = (text or "").upper()
    return any(w.upper() in t for w in (words or DEFAULT_WORDS))


def split_owner(v, sep=" - "):
    """'Jeffrey Fuller - Managing Member' -> ['Jeffrey Fuller', 'managing member']"""
    v = (v or "").strip()
    if not v:
        return None
    if sep in v:
        name, role = v.rsplit(sep, 1)
        return [name.strip(), role.strip().lower()]
    return [v, "owner"]


def group_owner_rows(rows, key, owner_field=None, owner_parts=None, sep=" - "):
    """Some sources have one row per owner/officer. Fold them into one row per business,
    with every person in row['_owners'] as [name, role] pairs (read by enrich.py)."""
    out = {}
    for r in rows:
        k = str(r.get(key) or "")
        if not k:
            continue
        g = out.setdefault(k, dict(r, _owners=[]))
        person = None
        if owner_field:
            person = split_owner(r.get(owner_field), sep)
        elif owner_parts:
            first, last, role = (str(r.get(f) or "").strip() for f in owner_parts)
            if first or last:
                person = [" ".join(x for x in (first, last) if x), (role or "officer").lower()]
        if person and person not in g["_owners"]:
            g["_owners"].append(person)
    return list(out.values())


def fetch_ckan(src, since):
    """CKAN DataStore (Analyze Boston and other CKAN portals): one SQL query."""
    nf = src.get("filter_fields") or [src["fields"]["name"]]
    like = " OR ".join(f'upper("{f}") LIKE \'%{w.upper()}%\'' for f in nf for w in src.get("words", DEFAULT_WORDS))
    sql = (f'SELECT * FROM "{src["resource"]}" WHERE "{src["date_field"]}" >= \'{since.isoformat()}\' '
           f'AND ({like}) LIMIT 32000')
    data = http_json(src["url"].rstrip("/") + "/api/3/action/datastore_search_sql", {"sql": sql}, post=True)
    if not data.get("success"):
        raise RuntimeError(json.dumps(data.get("error"))[:400])
    return data["result"]["records"]


def http_text(url, retries=3, encoding=None):
    last = None
    for i in range(retries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=120) as r:
                b = r.read()
            if encoding:
                return b.decode(encoding, "replace")
            try:
                return b.decode("utf-8")
            except UnicodeDecodeError:
                return b.decode("cp1252", "replace")
        except Exception as e:
            last = repr(e)
            time.sleep(2 ** i)
    raise RuntimeError(f"{last} <- {url[:200]}")


def fetch_csv_url(src, since):
    """A plain CSV file on a web server (e.g. Florida DBPR new food service licenses).
    Keeps rows whose name fields contain a coffee word, newer than `since`, and passing
    any row_filter {column: regex}."""
    text = http_text(src["url"])
    rows = list(csv.DictReader(io.StringIO(text)))
    rows = [{(k or "").strip(): (v or "").strip() for k, v in r.items()} for r in rows]
    nf = src.get("filter_fields") or [src["fields"]["name"]]
    out = []
    for r in rows:
        if not any(word_hit(r.get(f), src.get("words")) for f in nf):
            continue
        if any(not re.search(rx, r.get(col, ""), re.I) for col, rx in src.get("row_filter", {}).items()):
            continue
        d = parse_date(r.get(src["date_field"]))
        if d and d < since.isoformat():
            continue
        out.append(r)
    return out


def fetch_ri_weekly(src, since):
    """Rhode Island Secretary of State: one tab-delimited file of new entities per week,
    one row per officer. Folded to one row per entity, with officers in _owners."""
    page = http_text(src["url"])
    files = sorted(set(re.findall(r"WeeklyCorpExportFiles/(\d{8})\.txt", page)))
    rows = []
    for f in files:
        week = dt.date(int(f[4:]), int(f[:2]), int(f[2:4]))
        if week < since:
            continue
        text = http_text(f"https://business.sos.ri.gov/WeeklyCorpExportFiles/{f}.txt")
        for r in csv.DictReader(io.StringIO(text), delimiter="\t"):
            r = {(k or "").strip(): (v or "").strip() for k, v in r.items()}
            if word_hit(r.get("corp_name")) or word_hit(r.get("elected_name")):
                rows.append(r)
    grouped = group_owner_rows(rows, "corp_id", owner_parts=("officer_fname", "officer_lname", "officer_type"))
    for g in grouped:  # an LLC lists no officers; its agent is usually the owner or their lawyer
        if not g["_owners"] and g.get("agent"):
            g["_owners"].append([g["agent"], "registered agent"])
    return grouped


# Florida Division of Corporations daily corporate file: fixed-width, one entity per line.
SUNBIZ_FIELDS = [("number", 1, 12), ("name", 13, 192), ("status", 205, 1), ("filing_type", 206, 15),
                 ("address1", 221, 42), ("address2", 263, 42), ("city", 305, 28), ("state", 333, 2),
                 ("zip", 335, 10), ("mail_address1", 347, 42), ("mail_city", 431, 28), ("mail_state", 459, 2),
                 ("mail_zip", 461, 10), ("file_date", 473, 8), ("fei", 481, 14),
                 ("agent_name", 545, 42), ("agent_type", 587, 1), ("agent_address", 588, 42),
                 ("agent_city", 630, 28), ("agent_state", 658, 2), ("agent_zip", 660, 9)]
SUNBIZ_TITLES = {"P": "president", "T": "treasurer", "S": "secretary", "D": "director", "V": "vice president",
                 "C": "chairman", "MGR": "manager", "MGRM": "managing member", "AMBR": "authorized member",
                 "MBR": "member", "AP": "authorized person", "CEO": "ceo", "PRES": "president",
                 "GP": "general partner", "OWNE": "owner", "VP": "vice president"}


def sunbiz_line(line):
    f = {k: line[a - 1:a - 1 + n].strip() for k, a, n in SUNBIZ_FIELDS}
    fd = f["file_date"]
    f["file_date"] = f"{fd[4:]}-{fd[:2]}-{fd[2:4]}" if re.fullmatch(r"\d{8}", fd) else ""
    owners = []
    for i in range(6):
        base = 669 + i * 128
        title, typ, name = line[base - 1:base + 3].strip(), line[base + 3:base + 4].strip(), line[base + 4:base + 46].strip()
        if not name:
            continue
        if "," in name:  # "SMITH, JOHN A" -> "JOHN A SMITH"
            last, first = name.split(",", 1)
            name = f"{first.strip()} {last.strip()}"
        owners.append([name, SUNBIZ_TITLES.get(title.upper(), title.lower() or "officer")])
    if not owners and f["agent_name"] and f["agent_type"].upper() == "P":
        owners.append([f["agent_name"], "registered agent"])
    f["_owners"] = owners
    return f


def fetch_sunbiz(src, since):
    """Florida Sunbiz daily corporate filings over the state's public SFTP server
    (credentials published at dos.fl.gov/sunbiz/other-services/data-downloads)."""
    import paramiko
    start = max(since, dt.date.today() - dt.timedelta(days=src.get("max_days", 120)))
    transport = paramiko.Transport((src["host"], int(src.get("port", 22))))
    transport.connect(username=src["username"], password=src["password"])
    sftp = paramiko.SFTPClient.from_transport(transport)
    try:
        folder = None
        for cand in src.get("folders", ["doc/cor", "/doc/cor", "Public/doc/cor", "/Public/doc/cor"]):
            try:
                names = sftp.listdir(cand)
                folder = cand
                break
            except IOError:
                continue
        if folder is None:
            raise RuntimeError("Sunbiz: daily corporate folder not found")
        rows = []
        for fn in sorted(names):
            m = re.fullmatch(r"(\d{8})c\.txt", fn, re.I)
            if not m or dt.date(int(m.group(1)[:4]), int(m.group(1)[4:6]), int(m.group(1)[6:])) < start:
                continue
            with sftp.open(f"{folder}/{fn}", "rb") as fh:
                text = fh.read().decode("cp1252", "replace")
            for line in text.splitlines():
                if len(line) > 600 and word_hit(line[12:204]):
                    rows.append(sunbiz_line(line))
        return rows
    finally:
        sftp.close()
        transport.close()


CORP_RX = re.compile(r"\b(llc|l\.l\.c|inc|corp|corporation|company|co|ltd|lp|llp|pllc|trust|enterprises?|holdings?|group)\b\.?", re.I)
ALASKA_DB = "https://www.commerce.alaska.gov/cbp/main/dbDownload/"


def _ak_key(name):
    return re.sub(r"[^A-Z0-9]", "", re.sub(r"\b(L\.?L\.?C|INC|CO|CORP|COMPANY|LTD)\b\.?", "", (name or "").upper()))


def fetch_alaska_cbpl(src, since):
    """Alaska business licenses (free daily CSV downloads from the Division of Corporations,
    Business and Professional Licensing). Three files joined in code:
      BusinessLicenseDownload: owners, issue date, physical address (no industry code)
      NaicsDownload:           license number -> NAICS codes (a license can have several)
      OfficialsDownload:       company -> its members / managers / officers
    Keeps licenses issued since `since` whose NAICS is in src['naics'] (722515 = snack and
    non-alcoholic beverage bars, the code most coffee shops pick) or whose name has a coffee
    word and a food NAICS in src['food_naics']. Owners that are companies are swapped for the
    people the officials file lists (one level of company-owns-company is followed)."""
    keep = set(src.get("naics", ["722515"]))
    food = set(src.get("food_naics", [])) | keep
    codes = {}
    for r in csv.DictReader(io.StringIO(http_text(ALASKA_DB + "NaicsDownload"))):
        code = (r.get("NaicsCode") or "")[:6]
        if code in food:
            codes.setdefault((r.get("LicenseNumber") or "").strip(), []).append(
                (code, (r.get("NaicsDescription") or "").strip()))
    rows = []
    for r in csv.DictReader(io.StringIO(http_text(ALASKA_DB + "BusinessLicenseDownload"))):
        r = {(k or "").strip(): (v or "").strip() for k, v in r.items()}
        c = codes.get(r.get("LicenseNumber"))
        if not c:
            continue
        if not ({x[0] for x in c} & keep or word_hit(r.get("BusinessName"), src.get("words"))):
            continue
        d = parse_date(r.get("IssueDate"))
        if not d or d < since.isoformat():
            continue
        if re.search(src.get("exclude_status", "^$"), r.get("Status", ""), re.I):
            continue
        r["IssueDate"] = d
        r["naics"] = "; ".join(f"{a} {b}" for a, b in c)
        r["address"] = " ".join(x for x in (r.get("PhysicalLine1"), r.get("PhysicalLine2")) if x)
        rows.append(r)
    if not rows:
        return rows
    officials = {}
    try:
        for o in csv.DictReader(io.StringIO(http_text(ALASKA_DB + "OfficialsDownload"))):
            last, first = (o.get("OfficialLastOrEntityName") or "").strip(), (o.get("OfficialFirstName") or "").strip()
            name = f"{first} {last}".strip() if first else last
            if name:
                officials.setdefault(_ak_key(o.get("ParentEntityName")), []).append(
                    [name, (o.get("OfficialTitle") or "").strip().lower(), bool(first)])
    except Exception as e:  # owners from the license file still go through
        print(f"  alaska officials file failed: {e}")

    def people(company, depth=0):
        out = []
        for name, role, is_person in officials.get(_ak_key(company), []):
            if is_person:
                out.append([name, f"{role} of {company}"])
            elif depth == 0 and _ak_key(name) != _ak_key(company):
                out += people(name, 1)
        return out

    for r in rows:
        owners = []
        for o in [x.strip() for x in r.get("Owners", "").split(";") if x.strip()]:
            if CORP_RX.search(o):
                found = people(o)
                owners += found or [[o, "owner (company)"]]
            else:
                owners.append([re.sub(r"\s+", " ", o), "license owner"])
        seen, r["_owners"] = set(), []
        for n, role in owners:
            if n.upper() not in seen:
                seen.add(n.upper())
                r["_owners"].append([n, role])
    return rows


CONNECTORS = {"socrata": fetch_socrata, "arcgis": fetch_arcgis, "ckan": fetch_ckan,
              "csv_url": fetch_csv_url, "ri_weekly": fetch_ri_weekly, "sunbiz": fetch_sunbiz,
              "alaska_cbpl": fetch_alaska_cbpl}


# --------------------------------------------------------------------------
# Normalization
# --------------------------------------------------------------------------
def get(row, spec):
    """spec may be a field name, a list of fields (joined with space), or None."""
    if not spec:
        return ""
    if isinstance(spec, list):
        return " ".join(str(get(row, s)) for s in spec if get(row, s)).strip()
    if "|" in spec:  # "a|b|c" = first non-empty
        for s in spec.split("|"):
            v = get(row, s)
            if v:
                return v
        return ""
    v = row.get(spec)
    if isinstance(v, dict):  # socrata location objects
        if "human_address" in v:
            try:
                h = json.loads(v["human_address"])
                return h.get("address", "")
            except Exception:
                return ""
        return ""
    return "" if v is None else str(v).strip()


def parse_date(v):
    if v in (None, ""):
        return None
    if isinstance(v, (int, float)) or re.fullmatch(r"\d{11,13}", str(v)):
        return dt.datetime.utcfromtimestamp(int(v) / 1000).date().isoformat()
    s = str(v)
    m = re.match(r"(\d{4})-(\d{2})-(\d{2})", s)
    if m:
        return f"{m.group(1)}-{m.group(2)}-{m.group(3)}"
    m = re.fullmatch(r"(20\d{2}|19\d{2})(\d{2})(\d{2})", s.strip())  # 20261201 (Seattle, Delaware, Sunbiz)
    if m:
        return f"{m.group(1)}-{m.group(2)}-{m.group(3)}"
    m = re.match(r"(\d{1,2})/(\d{1,2})/(\d{4})", s)
    if m:
        return f"{m.group(3)}-{int(m.group(1)):02d}-{int(m.group(2)):02d}"
    return None


SUFFIX = {"street": "st", "avenue": "ave", "av": "ave", "boulevard": "blvd",
          "road": "rd", "drive": "dr", "lane": "ln", "place": "pl",
          "court": "ct", "highway": "hwy", "parkway": "pkwy", "suite": "ste",
          "north": "n", "south": "s", "east": "e", "west": "w"}


def norm_addr(a):
    a = (a or "").lower()
    a = re.sub(r"[.,#]", " ", a)
    a = re.sub(r"\b(ste|suite|unit|apt|fl|floor|rm|room)\s*\S+", " ", a)
    toks = [SUFFIX.get(t, t) for t in a.split()]
    return " ".join(toks)


def norm_name(n):
    n = (n or "").lower()
    n = re.sub(r"\b(llc|inc|corp|co|ltd|the|dba|l l c)\b", " ", n)
    n = re.sub(r"[^a-z0-9 ]", "", n)
    return " ".join(n.split())


def lead_key(name, addr, zipc, city):
    a = norm_addr(addr)
    m = re.match(r"(\d+[a-z]?)\s+(.*)", a)
    if m:
        num, rest = m.group(1), m.group(2).split()
        street = next((t for t in rest if t not in ("n", "s", "e", "w")), "")
        addr_key = f"{num} {street}"
    else:
        addr_key = a[:20]
    place = (zipc or "")[:5] or (city or "").lower()
    if not addr_key.strip():
        addr_key = norm_name(name)
    return hashlib.sha1(f"{addr_key}|{place}".encode()).hexdigest()[:16]


def normalize(src, row):
    f = src["fields"]
    name = get(row, f.get("name"))
    alt = get(row, f.get("alt_name"))
    if not name and alt:
        name, alt = alt, ""
    category = get(row, f.get("category"))
    if src.get("classify_field"):  # e.g. a building permit: no shop name, the description says coffee
        desc = get(row, src["classify_field"])
        lvl, _ = classify(desc, "")
        if lvl not in ("strong", "cafe") or any(p.search(desc) for p in _nonshop):
            return None
        name, alt = src.get("name_template", "Coffee shop"), ""
    if any(p.search(n) for n in (name, alt) for p in _nonshop if n):
        return None  # hotel, airport, cafeteria... under either of its names
    level, chain = classify(name, category)
    if not level and alt:
        level, chain = classify(alt, category)
    if not level:
        return None
    zipc = re.sub(r"[^0-9]", "", get(row, f.get("zip")))[:5]
    city = get(row, f.get("city")) or src.get("default_city", "")
    state = get(row, f.get("state")) or src.get("state", "")
    addr = get(row, f.get("address"))
    if src.get("address_has_city"):  # "1900 Aldrich St Austin, TX 78723"
        m = re.match(r"(.*?\d.*?(?:\b(?:st|ave|rd|dr|ln|blvd|pkwy|hwy|way|ct|pl|cv|trl|loop|cir|sq|row|pass|run|bend|path|plz|xing|ste \S+|bldg \S+|unit \S+|#\s?\S+)\.?))\s+([A-Za-z .'-]+),\s*([A-Z]{2})\s+(\d{5})", addr, re.I)
        if m:
            addr, city, state = m.group(1), m.group(2).strip(), m.group(3).upper()
        else:
            m = re.match(r"(.*)\s+([A-Za-z.'-]+),\s*([A-Z]{2})\s+\d{5}", addr)
            if m:
                addr, city, state = m.group(1), m.group(2), m.group(3)
    if src.get("address_until_comma") and "," in addr:  # "1105 Massachusetts Ave, Cambridge, MA 02138"
        addr = addr.split(",")[0].strip()
    if src.get("exclude_status") and re.search(src["exclude_status"], get(row, f.get("status")), re.I):
        return None
    name = re.sub(r",?\s*(dissolved|delinquent|withdrawn)\b.*$", "", name, flags=re.I)
    if src.get("drop_unless_state") and state.upper() != src["drop_unless_state"]:
        return None
    lat = get(row, f.get("lat")) or row.get("_lat") or ""
    lon = get(row, f.get("lon")) or row.get("_lon") or ""
    return {
        "source_id": src["id"],
        "jurisdiction": src["jurisdiction"],
        "signal": src["signal"],
        "record_id": get(row, f.get("id")) or hashlib.sha1(json.dumps(row, sort_keys=True, default=str).encode()).hexdigest()[:16],
        "name": name.title() if name.isupper() else name,
        "alt_name": (alt.title() if alt.isupper() else alt) if alt and alt.lower() != name.lower() else "",
        "address": addr.title() if addr.isupper() else addr,
        "city": city.title() if city.isupper() else city,
        "state": state.upper()[:2],
        "zip": zipc,
        "event_date": parse_date(get(row, f.get("date")) or row.get(src["date_field"])),
        "event_type": get(row, f.get("event_type")) or src.get("event_label", ""),
        "category": category,
        "status": get(row, f.get("status")),
        "phone": get(row, f.get("phone")),
        "lat": str(lat), "lon": str(lon),
        "match_level": level,
        "chain": chain or "",
        "url": src.get("portal_url", ""),
        "raw": json.dumps(row, default=str)[:4000],
    }


# --------------------------------------------------------------------------
# Database
# --------------------------------------------------------------------------
SCHEMA = """
CREATE TABLE IF NOT EXISTS records (
  source_id TEXT, record_id TEXT, lead_key TEXT, jurisdiction TEXT, signal TEXT,
  name TEXT, alt_name TEXT, address TEXT, city TEXT, state TEXT, zip TEXT,
  event_date TEXT, event_type TEXT, category TEXT, status TEXT, phone TEXT,
  lat TEXT, lon TEXT, match_level TEXT, chain TEXT, url TEXT, raw TEXT,
  first_seen TEXT, PRIMARY KEY (source_id, record_id));
CREATE TABLE IF NOT EXISTS leads (
  lead_key TEXT PRIMARY KEY, name TEXT, alt_names TEXT, address TEXT, city TEXT,
  state TEXT, zip TEXT, phone TEXT, lat TEXT, lon TEXT,
  first_event_date TEXT, last_event_date TEXT, signals TEXT, sources TEXT,
  event_types TEXT, record_count INTEGER, match_level TEXT, chain TEXT,
  score INTEGER, first_seen TEXT, status TEXT DEFAULT 'new', notes TEXT DEFAULT '',
  open_est_start TEXT, open_est_end TEXT, open_status TEXT, open_conf TEXT, open_basis TEXT);
CREATE TABLE IF NOT EXISTS seen_ids (
  source_id TEXT, record_id TEXT, first_seen TEXT, PRIMARY KEY (source_id, record_id));
CREATE TABLE IF NOT EXISTS runs (
  run_at TEXT, source_id TEXT, fetched INTEGER, matched INTEGER, error TEXT);
"""

SIGNAL_WEIGHT = {"pre_opening_inspection": 40, "new_food_permit": 35,
                 "plan_review": 35, "building_permit": 25,
                 "new_business_license": 25, "business_registration": 15, "coming_soon": 25,
                 "inspection": 10}


# --------------------------------------------------------------------------
# Estimated opening window
# --------------------------------------------------------------------------
# Rules of thumb, in days relative to the record's event date: (earliest, latest,
# confidence, why). These are typical timelines, not measured ones; tune them as
# real opening dates come in. A source can override with an "opening" block in
# sources.json, and a source that maps fields.open_date (an actual reported
# opening / first-sales date) beats any estimate.
OPENING_RULES = {
    "pre_opening_inspection": (0, 42, "high", "Pre-opening inspections happen in the last few weeks before a shop opens."),
    "new_food_permit": (0, 30, "high", "A new food permit is usually issued right around opening."),
    "plan_review": (60, 150, "medium", "Health plan review typically comes 2 to 5 months before opening."),
    "building_permit": (60, 180, "medium", "Build-out permits typically come 2 to 6 months before opening."),
    "new_business_license": (-14, 45, "medium", "A new business license is usually issued within weeks of opening."),
    "coming_soon": (14, 120, "medium", "Announced 'coming soon' online (Instagram, Facebook or news); most open within 1 to 4 months."),
    "business_registration": (90, 270, "low", "A new LLC or trade name usually comes 3 to 9 months before opening, and some never open."),
    "inspection": (-90, 0, "medium", "Routine inspections happen after a shop is open."),
}
FIRST_APPEARANCE_RULE = (-60, 14, "medium",
                         "First inspection on record. These are often the first routine inspection, so the shop is likely already open.")
CONF_RANK = {"high": 3, "medium": 2, "low": 1}


_MON = {m: i for i, m in enumerate(["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"], 1)}


def month_from_hint(r):
    """'December 5' / 'early Jan 2027' in a coming-soon post -> (first, last day of that month)."""
    try:
        raw = json.loads(r.get("raw") or "{}")
    except Exception:
        return None
    h = (raw.get("opening_hint") or "").lower()
    m = re.search(r"(jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)", h)
    if not m or not r.get("event_date"):
        return None
    seen = dt.date.fromisoformat(r["event_date"][:10])
    y = int((re.search(r"20\d\d", h) or [seen.year])[0])
    mon = _MON[m.group(1)]
    if not re.search(r"20\d\d", h) and mon < seen.month:
        y += 1  # "opening in February" said in November
    first = dt.date(y, mon, 1)
    last = (dt.date(y + (mon == 12), mon % 12 + 1, 1) - dt.timedelta(days=1))
    return first, last


def opening_window(recs, src_by_id, today):
    """Pick the most trustworthy opening estimate across a lead's records.
    Returns dict(open_est_start, open_est_end, open_status, open_conf, open_basis)."""
    best = None
    for r in recs:
        src = src_by_id.get(r["source_id"], {})
        d = r.get("event_date")
        actual = ""
        if src.get("fields", {}).get("open_date"):
            try:
                actual = parse_date(get(json.loads(r.get("raw") or "{}"), src["fields"]["open_date"])) or ""
            except Exception:
                actual = ""
        hint = month_from_hint(r) if r["signal"] == "coming_soon" else None
        if hint:
            lo, hi = hint
            conf, why, rank = "medium", "Opening date mentioned in the post or article.", 3
        elif actual:
            lo = hi = dt.date.fromisoformat(actual)
            conf, why = "high", "Opening / first-sales date reported in the public record."
            rank = 4
        elif d:
            o = src.get("opening")
            if o:
                rule = (o["lo"], o["hi"], o["conf"], o["basis"])
            elif src.get("mode") == "first_appearance":
                rule = FIRST_APPEARANCE_RULE
            else:
                rule = OPENING_RULES.get(r["signal"], (0, 90, "low", "Unknown signal type."))
            ev = dt.date.fromisoformat(d)
            lo, hi = ev + dt.timedelta(days=rule[0]), ev + dt.timedelta(days=rule[1])
            conf, why = rule[2], rule[3]
            rank = CONF_RANK[conf]
        else:
            continue
        key = (rank, -(hi - lo).days, hi)  # most confident, then narrowest, then latest
        if best is None or key > best[0]:
            best = (key, lo, hi, conf, why)
    if not best:
        return {"open_est_start": "", "open_est_end": "", "open_status": "", "open_conf": "", "open_basis": ""}
    _, lo, hi, conf, why = best
    status = "Upcoming" if today < lo else "Opening now" if today <= hi else "Probably open"
    if lo == hi and 0 <= (today - hi).days <= 30:  # a reported opening date in the last month
        status = "Opening now"
    return {"open_est_start": lo.isoformat(), "open_est_end": hi.isoformat(),
            "open_status": status, "open_conf": conf, "open_basis": why}


def score(lead, today):
    s = {"strong": 40, "category": 35, "cafe": 22, "keyword": 18, "naics": 15, "weak": 12}.get(lead["match_level"], 0)
    s += max(SIGNAL_WEIGHT.get(x, 5) for x in lead["signals"].split(","))
    if len(set(lead["signals"].split(","))) > 1:
        s += 10
    try:
        age = (today - dt.date.fromisoformat(lead["first_event_date"])).days
        s += 20 if age <= 60 else 12 if age <= 180 else 5 if age <= 365 else 0
    except Exception:
        pass
    if lead["chain"]:
        s -= 45  # corporate chains buy POS centrally; independents are the target
    if lead["phone"]:
        s += 3
    return max(0, min(100, s))


LEAD_ADDED_COLS = ["open_est_start", "open_est_end", "open_status", "open_conf", "open_basis",
                   "brand_sites", "lead_type"]

# Words that don't identify a business on their own ("Luna Cafe" vs "Cafe Luna" are the same
# brand key; "Daily Coffee" in 4 cities is probably 4 different shops).
BRAND_STOP = {"coffee", "cafe", "caffe", "co", "company", "the", "and", "espresso", "bar", "house",
              "shop", "roasters", "roastery", "roasting", "tea", "bubble", "boba", "llc", "inc", "corp",
              "of", "a", "kitchen", "bakery", "drive", "thru", "through", "express", "lounge"}
GENERIC_BRAND = {"daily", "sunrise", "luna", "garden", "corner", "central", "main", "city", "family",
                 "little", "sweet", "golden", "royal", "star", "pioneer", "cool beans", "good", "local",
                 "union", "market", "village", "downtown", "uptown", "the daily grind", "daily grind",
                 "common grounds", "grounds", "perk", "perk up", "brew", "cup", "bean", "beans"}


def brand_key(name):
    """'Starbucks Coffee #1234 (Main St)' -> 'starbucks'. Empty if nothing distinctive is left."""
    n = re.sub(r"\(.*?\)|#\s*\d+|\b\d+\b", " ", (name or "").lower())
    n = re.sub(r"[^a-z0-9 ]", " ", n.replace("'", ""))
    toks = [t for t in n.split() if t not in BRAND_STOP]
    key = " ".join(toks)
    return "" if (not key or key in GENERIC_BRAND or len(key) < 4) else key


TEMPLATE_SOURCES = {s["id"] for s in json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                                                   "sources.json")))["sources"] if s.get("name_template")}


def addr_key(addr):
    a = norm_addr(addr)
    m = re.match(r"(\d+[a-z]?)\s+(.*)", a)
    if not m:
        return ""
    street = next((t for t in m.group(2).split() if t not in ("n", "s", "e", "w")), "")
    return f"{m.group(1)} {street}"


def refilter(con):
    """Apply today's filters (chain list, not-a-shop rules, filters.json) to records already
    stored, so a change to the lists takes effect without waiting for the records to be fetched again."""
    dropped = tagged = 0
    for sid, rid, name, alt, cat, chain in con.execute(
            "SELECT source_id, record_id, name, alt_name, category, chain FROM records").fetchall():
        if sid in TEMPLATE_SOURCES:
            continue
        if any(p.search(n) for n in (name, alt) for p in _nonshop if n):
            lvl, ch = None, None
        else:
            lvl, ch = classify(name, cat)
            if not lvl and alt:
                lvl, ch = classify(alt, cat)
        if not lvl:
            con.execute("DELETE FROM records WHERE source_id=? AND record_id=?", (sid, rid))
            dropped += 1
        elif (ch or "") != (chain or ""):
            con.execute("UPDATE records SET chain=? WHERE source_id=? AND record_id=?", (ch or "", sid, rid))
            tagged += 1
    if dropped or tagged:
        print(f"filters: removed {dropped} records that are no longer leads, re-tagged {tagged} chains")


def merge_zipless(con, groups):
    """Records with no ZIP (building permits) are keyed by city; fold them into the lead at the
    same street address in the same city that has a ZIP."""
    by_addr = {}
    for k, recs in groups.items():
        if any(r["zip"] for r in recs):
            for r in recs:
                by_addr.setdefault(((r["city"] or "").lower(), addr_key(r["address"])), set()).add(k)
    moved = 0
    for k in list(groups):
        recs = groups[k]
        if any(r["zip"] for r in recs):
            continue
        t = by_addr.get(((recs[0]["city"] or "").lower(), addr_key(recs[0]["address"])), set())
        if len(t) == 1:
            t = next(iter(t))
            groups[t].extend(recs)
            del groups[k]
            for r in recs:
                con.execute("UPDATE records SET lead_key=? WHERE source_id=? AND record_id=?",
                            (t, r["source_id"], r["record_id"]))
            moved += 1
    return moved


NON_STOREFRONT = {"business_registration", "coming_soon"}


def merge_registrations(con, groups):
    """A state LLC / trade-name filing is usually filed from the owner's home or an agent's office,
    so it lands at a different address than the shop and becomes a separate lead with no
    storefront. When exactly one storefront lead in the same state has the same business name,
    fold the filing into it: the shop gets the filing's owner names, and the duplicate goes away."""
    by_brand = {}
    for k, recs in groups.items():
        if any(r["signal"] not in NON_STOREFRONT for r in recs):
            for b in {brand_key(r["name"]) for r in recs} | {brand_key(r["alt_name"]) for r in recs}:
                if b:
                    by_brand.setdefault((recs[0]["state"], b), set()).add(k)
    moved = 0
    for k in list(groups):
        recs = groups[k]
        if any(r["signal"] not in NON_STOREFRONT for r in recs):
            continue
        targets = set()
        for r in recs:
            targets |= by_brand.get((r["state"], brand_key(r["name"])), set())
        if len(targets) == 1:
            t = targets.pop()
            groups[t].extend(recs)
            del groups[k]
            for r in recs:
                con.execute("UPDATE records SET lead_key=? WHERE source_id=? AND record_id=?",
                            (t, r["source_id"], r["record_id"]))
                r["lead_key"] = t
            moved += 1
    return moved


def migrate(con):
    """Add columns introduced after a database was first created."""
    have = [r[1] for r in con.execute("PRAGMA table_info(leads)")]
    for c in LEAD_ADDED_COLS:
        if c not in have:
            con.execute(f"ALTER TABLE leads ADD COLUMN {c} TEXT")


def rebuild_leads(con):
    today = dt.date.today()
    migrate(con)
    src_by_id = {s["id"]: s for s in load_sources()}
    refilter(con)
    rows = con.execute("SELECT * FROM records ORDER BY event_date").fetchall()
    cols = [d[0] for d in con.execute("SELECT * FROM records LIMIT 0").description]
    groups = {}
    for r in rows:
        r = dict(zip(cols, r))
        groups.setdefault(r["lead_key"], []).append(r)
    merge_zipless(con, groups)
    merged = merge_registrations(con, groups)
    # How many different storefronts carry the same brand name (all states, last 12 months)
    sites = {}
    for k, recs in groups.items():
        if any(r["signal"] not in NON_STOREFRONT for r in recs):
            b = brand_key(max(recs, key=lambda r: len(r["name"] or ""))["name"])
            if b:
                sites.setdefault(b, set()).add(k)
    existing = {k: (st, nt, fs) for k, st, nt, fs in
                con.execute("SELECT lead_key, status, notes, first_seen FROM leads")}
    con.execute("DELETE FROM leads")
    rank = {"strong": 6, "category": 5, "cafe": 4, "keyword": 3, "naics": 2, "weak": 1}
    for k, recs in groups.items():
        dates = sorted(r["event_date"] for r in recs if r["event_date"])
        best = max(recs, key=lambda r: (r["source_id"] not in TEMPLATE_SOURCES,
                                        rank.get(r["match_level"], 0), len(r["address"] or "")))
        names = sorted({r["name"] for r in recs} | {r["alt_name"] for r in recs if r["alt_name"]})
        lead = {
            "lead_key": k, "name": best["name"],
            "alt_names": "; ".join(n for n in names if n and n != best["name"]),
            "address": best["address"], "city": best["city"], "state": best["state"],
            "zip": best["zip"] or next((r["zip"] for r in recs if r["zip"]), ""),
            "phone": next((r["phone"] for r in recs if r["phone"]), ""),
            "lat": next((r["lat"] for r in recs if r["lat"]), ""),
            "lon": next((r["lon"] for r in recs if r["lon"]), ""),
            "first_event_date": dates[0] if dates else "",
            "last_event_date": dates[-1] if dates else "",
            "signals": ",".join(sorted({r["signal"] for r in recs})),
            "sources": ",".join(sorted({r["source_id"] for r in recs})),
            "event_types": "; ".join(sorted({r["event_type"] for r in recs if r["event_type"]}))[:500],
            "record_count": len(recs),
            "match_level": best["match_level"],
            "chain": next((r["chain"] for r in recs if r["chain"]), ""),
        }
        n_sites = len(sites.get(brand_key(lead["name"]), ()))
        lead["brand_sites"] = n_sites if n_sites > 1 else None
        if not lead["chain"] and n_sites >= 4:
            lead["chain"] = f"multi-location brand ({n_sites} sites)"
        lead["lead_type"] = ("Chain / franchise" if lead["chain"] else
                             "New location of existing brand" if n_sites >= 2 else "New business")
        lead["score"] = score(lead, today)
        lead.update(opening_window(recs, src_by_id, today))
        st, nt, fs = existing.get(k, ("new", "", None))
        lead["status"], lead["notes"] = st, nt
        lead["first_seen"] = fs or min(r["first_seen"] for r in recs)
        con.execute(f"INSERT INTO leads ({','.join(lead)}) VALUES ({','.join('?'*len(lead))})",
                    list(lead.values()))
    con.commit()
    if merged:
        print(f"merged {merged} state filings into the storefront with the same business name")


def export_csv(con, path=CSV_FILE):
    cur = con.execute("""SELECT name, alt_names, address, city, state, zip, phone,
        first_event_date, last_event_date, signals, event_types, sources, record_count,
        open_status, open_est_start, open_est_end, open_conf,
        match_level, chain, score, lat, lon, first_seen, status, lead_key
        FROM leads ORDER BY score DESC, first_event_date DESC""")
    with open(path, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow([d[0] for d in cur.description])
        w.writerows(cur)


# --------------------------------------------------------------------------
# Commands
# --------------------------------------------------------------------------
def load_sources():
    with open(SOURCES_FILE) as fh:
        return [s for s in json.load(fh)["sources"]]


def cmd_run(args):
    since = dt.date.today() - dt.timedelta(days=args.days)
    only = set(args.only.split(",")) if args.only else None
    if args.cache:
        import gzip
        opener = gzip.open if args.cache.endswith(".gz") else open
        with opener(args.cache, "rt") as fh:
            for k, v in json.load(fh).items():
                CACHE[k] = [dict(zip(v["cols"], r)) for r in v["rows"]] if isinstance(v, dict) else v
    con = sqlite3.connect(DB_FILE)
    con.executescript(SCHEMA)
    now = dt.datetime.now().isoformat(timespec="seconds")
    for src in load_sources():
        if only and src["id"] not in only:
            continue
        if not only and not src.get("enabled", True):
            continue
        t0 = time.time()
        try:
            rows = CONNECTORS[src["type"]](src, since)
            if src.get("group_by"):  # one row per owner -> one row per business
                rows = group_owner_rows(rows, src["group_by"], owner_field=src.get("owner_list_field"),
                                        sep=src.get("owner_sep", " - "))
            if src.get("dateless"):
                rows = new_since_last_run(con, src, rows, now)
            matched = 0
            for row in rows:
                rec = normalize(src, row)
                if not rec:
                    continue
                if rec["event_date"] and rec["event_date"] < since.isoformat():
                    continue
                rec["lead_key"] = lead_key(rec["name"], rec["address"], rec["zip"], rec["city"])
                rec["first_seen"] = now
                cols = list(rec)
                con.execute(
                    f"INSERT INTO records ({','.join(cols)}) VALUES ({','.join('?'*len(cols))}) "
                    f"ON CONFLICT(source_id, record_id) DO UPDATE SET "
                    + ",".join(f"{c}=excluded.{c}" for c in cols if c not in ("first_seen", "source_id", "record_id")),
                    [rec[c] for c in cols])
                matched += 1
            con.execute("INSERT INTO runs VALUES (?,?,?,?,?)", (now, src["id"], len(rows), matched, None))
            print(f"  {src['id']:<28} fetched {len(rows):>6}  coffee {matched:>5}  ({time.time()-t0:.1f}s)")
        except Exception as e:
            con.execute("INSERT INTO runs VALUES (?,?,?,?,?)", (now, src["id"], 0, 0, str(e)[:500]))
            print(f"  {src['id']:<28} ERROR {str(e)[:200]}")
        con.commit()
    rebuild_leads(con)
    export_csv(con)
    n = con.execute("SELECT count(*) FROM leads").fetchone()[0]
    ind = con.execute("SELECT count(*) FROM leads WHERE chain=''").fetchone()[0]
    print(f"\n{n} leads ({ind} independent) -> {DB_FILE}\n                    -> {CSV_FILE}")


def new_since_last_run(con, src, rows, now):
    """For sources with no date column (e.g. Las Vegas business licenses): the first run only
    remembers what is already there; later runs keep the records that weren't there before,
    dated the day they first appeared."""
    idf = src["fields"]["id"]
    known = {r[0] for r in con.execute("SELECT record_id FROM seen_ids WHERE source_id=?", (src["id"],))}
    first_run = not known
    today = dt.date.today().isoformat()
    fresh = []
    for r in rows:
        rid = str(r.get(idf) or "")
        if not rid or rid in known:
            continue
        con.execute("INSERT OR IGNORE INTO seen_ids VALUES (?,?,?)", (src["id"], rid, now))
        if not first_run:
            r[src["date_field"]] = today
            fresh.append(r)
    if first_run:
        print(f"  {src['id']:<28} first run: remembered {len(rows)} existing records (new ones show up from tomorrow)")
    return fresh


def cmd_plan(args):
    """Print the exact query URLs (one page, $limit 50000) so they can be fetched
    by another client (e.g. a browser) and fed back with run --cache."""
    since = dt.date.today() - dt.timedelta(days=args.days)
    plan = []
    for src in load_sources():
        if src.get("enabled", True) and src["type"] == "socrata":
            base, params = socrata_queries(src, since)
            params = dict(params, **{"$limit": 50000})
            plan.append({"id": src["id"], "url": base + "?" + urllib.parse.urlencode(params)})
    print(json.dumps(plan, indent=1))


def cmd_discover(args):
    if args.kind == "socrata":
        meta = http_json(f"https://{args.target}/api/views/{args.dataset}.json")
        print(meta.get("name"), "|", meta.get("rowsUpdatedAt"))
        for c in meta.get("columns", []):
            print(f"  {c['fieldName']:<35} {c['dataTypeName']:<12} {c.get('name')}")
        print(json.dumps(http_json(f"https://{args.target}/resource/{args.dataset}.json", {"$limit": 2}), indent=1)[:3000])
    else:
        meta = http_json(args.target.rstrip("/"), {"f": "json"})
        print(meta.get("name"))
        for c in meta.get("fields", []):
            print(f"  {c['name']:<35} {c['type']}")


def cmd_stats(args):
    con = sqlite3.connect(DB_FILE)
    for q in ["SELECT state, count(*) FROM leads GROUP BY state ORDER BY 2 DESC",
              "SELECT sources, count(*) FROM leads GROUP BY sources ORDER BY 2 DESC",
              "SELECT match_level, count(*) FROM leads GROUP BY 1",
              "SELECT count(*), sum(chain='') FROM leads"]:
        print(q)
        for r in con.execute(q):
            print("  ", r)


def cmd_rebuild(args):
    """Rebuild leads from stored records with the current code and filters (no fetching)."""
    con = sqlite3.connect(DB_FILE)
    con.executescript(SCHEMA)
    rebuild_leads(con)
    export_csv(con)


def main():
    p = argparse.ArgumentParser()
    sp = p.add_subparsers(dest="cmd", required=True)
    r = sp.add_parser("run")
    r.add_argument("--days", type=int, default=365)
    r.add_argument("--only")
    r.add_argument("--cache", help="JSON(.gz) file {source_id: rows} or {source_id: {cols, rows}} of pre-fetched responses")
    pl = sp.add_parser("plan")
    pl.add_argument("--days", type=int, default=365)
    d = sp.add_parser("discover")
    d.add_argument("kind", choices=["socrata", "arcgis"])
    d.add_argument("target")
    d.add_argument("dataset", nargs="?")
    sp.add_parser("stats")
    sp.add_parser("rebuild")
    a = p.parse_args()
    {"run": cmd_run, "plan": cmd_plan, "discover": cmd_discover, "stats": cmd_stats,
     "rebuild": cmd_rebuild}[a.cmd](a)


if __name__ == "__main__":
    main()
