#!/usr/bin/env python3
"""Write site/leads.json from coffee_leads.db for the web page."""
import csv
import datetime as dt
import json
import os
import re
import sqlite3

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(HERE, "coffee_leads.db")
OUT = os.path.join(HERE, "_site", "leads.json")

COLS = ["lead_key", "name", "alt_names", "address", "city", "state", "zip", "phone",
        "first_event_date", "last_event_date", "open_est_start", "open_est_end", "open_status",
        "open_conf", "open_basis", "brand_sites", "lead_type", "signals", "sources", "event_types",
        "record_count", "match_level", "chain", "score", "lat", "lon", "first_seen"]
# Filled by enrich.py (owner, Instagram, website...). Blank if enrich.py hasn't run.
ECOLS = ["owner", "owner_role", "owner_source", "owners_all", "email", "website", "instagram",
         "instagram_conf", "facebook", "tiktok", "osm_phone", "hours", "shop_address", "enrich_sources",
         "web_owner", "web_owner_role", "web_owner_url", "already_open", "open_evidence",
         "replaced_business", "review_count", "places_url"]


# ---------------------------------------------------------------------------
# Clay: the same column names as the Clay table (clay_trial_50_upcoming / Clay_full_upcoming),
# so a CSV maps 1:1 on import. Extra columns at the end are new and optional.
# ---------------------------------------------------------------------------
CLAY_COLS = ["Shop Name", "Owner First Name", "Owner Last Name", "Owner Full Name", "Owner Role (from filing)",
             "Owning Company (from filing)", "Address", "City", "State", "ZIP", "Email Already Known",
             "Est. Opening", "Record That Found It", "Record Date", "Score",
             # new
             "Phone Already Known", "Instagram Already Known", "Website Already Known", "Opening Status",
             "Enrich Path", "Owner Found At", "Lead Key"]
CORP = re.compile(r"\b(llc|l\.l\.c|inc|corp|corporation|company|co|ltd|lp|llp|pllc|pc|trust|holdings?|group|"
                  r"enterprises?|partners|ventures?|investments?|properties|management|associates|"
                  r"hospitality|concepts|brands|foods?)\b\.?", re.I)
SUFFIX = {"jr", "sr", "ii", "iii", "iv", "v"}


def is_person(n):
    n = (n or "").strip()
    if not n or CORP.search(n) or any(ch.isdigit() for ch in n):
        return False
    parts = [p for p in re.split(r"\s+", n) if p]
    return 2 <= len(parts) <= 5


def split_name(full):
    """'Miguel Bocanegra Cerna' -> ('Miguel', 'Bocanegra Cerna'); 'Jane A Doe' -> ('Jane', 'Doe');
    'John Smith Jr' -> ('John', 'Smith Jr')."""
    parts = [p for p in re.split(r"\s+", (full or "").strip()) if p]
    if len(parts) < 2:
        return (full or "").strip(), ""
    rest = [p for p in parts[1:] if len(p.strip(".")) > 1 or p.lower().strip(".") in SUFFIX]
    return parts[0], " ".join(rest or parts[1:])


def fix_case(name):
    """'Cfs Lake Mary Llc' -> 'Cfs Lake Mary LLC'"""
    return re.sub(r"\b(Llc|Inc|Lp|Llp|Pllc|Ltd|Corp)\b", lambda m: {"Llc": "LLC", "Lp": "LP", "Llp": "LLP",
                  "Pllc": "PLLC"}.get(m.group(1), m.group(1)), name or "")


def owners_list(owners_all):
    """'Jane Roe (managing member); Roe Coffee LLC (owner)' -> [('Jane Roe', 'managing member'), ...]"""
    out = []
    for part in (owners_all or "").split("; "):
        m = re.match(r"(.*?)(?: \((.*)\))?$", part.strip())
        if m and m.group(1):
            out.append((m.group(1).strip(), (m.group(2) or "").strip()))
    return out


def clay_fields(l, srcs):
    """One lead -> the Clay table's columns."""
    owners = owners_list(l.get("owners_all")) or ([(l["owner"], l.get("owner_role") or "")] if l.get("owner") else [])
    person = next(((n, r) for n, r in owners if is_person(n)), None)
    found_at = ""
    if not person and l.get("web_owner") and is_person(l["web_owner"]):
        person = (l["web_owner"], l.get("web_owner_role") or "owner (web)")
        found_at = l.get("web_owner_url") or ""
    company = next((n for n, _ in owners if CORP.search(n)), "")
    if not company and person and " of " in (person[1] or ""):
        company = person[1].split(" of ", 1)[1]
    if not company:
        company = next((n for n in [l.get("name")] + (l.get("alt_names") or "").split("; ") if n and CORP.search(n)), "")
    full = person[0] if person else ""
    first, last = split_name(full) if full else ("", "")
    path = ("1 Owner on file: verify, then find phone/email" if full else
            "2 Company only: find the person behind the company" if company else
            "3 Shop only: find the owner from the shop name and address")
    est = " to ".join(x for x in [l.get("open_est_start"), l.get("open_est_end")] if x)
    rec = "; ".join(dict.fromkeys(srcs.get(s, {}).get("jurisdiction", s) for s in (l.get("sources") or "").split(",") if s))
    return {"Shop Name": l.get("name", ""), "Owner First Name": first, "Owner Last Name": last, "Owner Full Name": fix_case(full),
            "Owner Role (from filing)": (person[1] if person else ""), "Owning Company (from filing)": fix_case(company),
            "Address": l.get("address", ""), "City": l.get("city", ""), "State": l.get("state", ""),
            "ZIP": l.get("zip", ""), "Email Already Known": l.get("email") or "",
            "Est. Opening": est, "Record That Found It": rec, "Record Date": l.get("first_event_date", ""),
            "Score": l.get("score", ""), "Phone Already Known": l.get("phone") or l.get("osm_phone") or "",
            "Instagram Already Known": l.get("instagram") or "", "Website Already Known": l.get("website") or "",
            "Opening Status": l.get("open_status", ""), "Enrich Path": path, "Owner Found At": found_at,
            "Lead Key": l.get("lead_key", "")}


def write_clay_csv(rows, cols, srcs, path):
    """The ready-to-import file: independent shops that are Upcoming or Opening now."""
    out = []
    for r in rows:
        l = dict(zip(cols, r))
        if l.get("chain") or l.get("lead_type") in ("Chain / franchise", "Already open",
                                                    "Existing shop (new permit or owner)"):
            continue
        if l.get("open_status") not in ("Upcoming", "Opening now"):
            continue
        out.append(clay_fields(l, srcs))
    with open(path, "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=CLAY_COLS)
        w.writeheader()
        w.writerows(out)
    return len(out)


def main():
    con = sqlite3.connect(DB)
    has_e = con.execute("SELECT 1 FROM sqlite_master WHERE name='enrichment'").fetchone()
    ecols = [c for c in ECOLS if has_e and c in [r[1] for r in con.execute("PRAGMA table_info(enrichment)")]]
    lcols = [r[1] for r in con.execute("PRAGMA table_info(leads)")]
    cols = [c for c in COLS if c in lcols]  # older databases may lack the opening columns
    sel = ",".join([f"l.{c}" for c in cols] + [f"e.{c}" for c in ecols])
    join = " LEFT JOIN enrichment e USING (lead_key)" if has_e else ""
    if has_e and "lead_type" in [r[1] for r in con.execute("PRAGMA table_info(enrichment)")]:
        sel += ", e.lead_type"
    rows = [list(r) for r in con.execute(f"SELECT {sel} FROM leads l{join}").fetchall()]
    # Apply the "already open" verdict from enrich.py: it beats the estimate from the record type.
    ix = {c: i for i, c in enumerate(cols + ecols)}
    for r in rows:
        e_type = r.pop() if len(r) > len(ix) else None
        if e_type and "lead_type" in ix and r[ix["lead_type"]] != "Chain / franchise":
            r[ix["lead_type"]] = e_type
        verdict = r[ix["already_open"]] if "already_open" in ix else ""
        if verdict == "yes" and "open_status" in ix:
            r[ix["open_status"]] = "Already open"
            r[ix["score"]] = max(0, int(r[ix["score"]] or 0) - 35)
        elif verdict == "likely":
            r[ix["score"]] = max(0, int(r[ix["score"]] or 0) - 15)
    rows.sort(key=lambda r: str(r[ix["first_event_date"]] or ""), reverse=True)  # newest first...
    rows.sort(key=lambda r: -int(r[ix["score"]] or 0))  # ...within each score
    last = con.execute("SELECT max(run_at) FROM runs").fetchone()[0]
    runs = [dict(zip(["source_id", "fetched", "matched", "error"], r)) for r in
            con.execute("SELECT source_id, fetched, matched, error FROM runs WHERE run_at=?", (last,))]
    with open(os.path.join(HERE, "sources.json")) as fh:
        srcs = {s["id"]: {"jurisdiction": s["jurisdiction"], "url": s.get("portal_url", "")}
                for s in json.load(fh)["sources"]}
    for r in runs:
        r.update(srcs.get(r["source_id"], {}))
    # Clay columns ride along in leads.json, so the page's "Download for Clay" button can export
    # exactly the leads on screen; plus a ready-made file of every Upcoming / Opening now lead.
    base_cols = cols + ecols
    for r in rows:
        cf = clay_fields(dict(zip(base_cols, ["" if v is None else v for v in r])), srcs)
        r.extend(cf[c] for c in CLAY_COLS)
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    n_clay = write_clay_csv(rows, base_cols, srcs, os.path.join(os.path.dirname(OUT), "clay_export.csv"))
    print(f"wrote {n_clay} leads -> clay_export.csv")
    with open(OUT, "w") as fh:
        json.dump({"generated_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
                   "last_run": last, "runs": runs, "sources": srcs,
                   "cols": base_cols + ["clay:" + c for c in CLAY_COLS], "clay_cols": CLAY_COLS, "rows": [["" if v is None else v for v in r] for r in rows]},
                  fh, separators=(",", ":"))
    print(f"wrote {len(rows)} leads -> {OUT}")


if __name__ == "__main__":
    main()
