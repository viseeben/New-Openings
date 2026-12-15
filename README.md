# Coffee shop openings: lead database for Dripos

Finds newly opening coffee shops in the US from public permit, license,
inspection and business-registration data, and writes them to a SQLite
database (`coffee_leads.db`) and a spreadsheet-friendly CSV (`coffee_leads.csv`).

Pure Python standard library (3.9+). No API keys needed.

## Run it

```bash
python3 leads.py run                 # last 365 days, all enabled sources
python3 leads.py run --days 60       # shorter window
python3 leads.py run --only nyc_prepermit_inspections,chicago_food_license_inspections
python3 leads.py stats               # counts by state / source / match type
```

Re-running is safe: records upsert on `(source_id, record_id)`, and the
`status` and `notes` you set on a lead are kept across runs. Run it weekly
(cron / launchd) and sort by `first_seen` to see what's new since last time.

If you hit Socrata rate limits, get a free app token and
`export SOCRATA_APP_TOKEN=...`.

## Live page (GitHub Pages)

`index.html` is a sortable, filterable page over the leads. A GitHub
Actions job (`.github/workflows/daily.yml`) runs every morning at 11:00 UTC:

1. restores `coffee_leads.db` from the `data` branch (so `first_seen` carries over),
2. runs `python3 leads.py run`,
3. writes `_site/leads.json` with `export_site.py`,
4. force-pushes the new database and CSV to the `data` branch (one commit, no history bloat),
5. publishes `index.html` + `leads.json` to GitHub Pages.

Run it by hand from the Actions tab ("Run workflow"). A push to `main` just
rebuilds the page from the saved data. Status and notes on the web page are
saved in your browser; "Download CSV" exports them.

GitHub pauses scheduled workflows in a repo with no activity for 60 days; if
that happens, re-enable it from the Actions tab.

## Sources (first build, Nov 2026)

| id | Where | Evidence | Why it's a good opening signal |
|---|---|---|---|
| `nyc_prepermit_inspections` | New York City | DOHMH **pre-permit** inspections | Only happens before a new food permit is issued. Best source here. Includes phone and "Coffee/Tea" cuisine tag. |
| `chicago_food_license_inspections` | Chicago | CDPH **License** inspections | Required before a new retail food license is issued. |
| `chicago_new_business_licenses` | Chicago | Business licenses, `application_type = ISSUE` | New license (not a renewal). |
| `la_new_business_tax_registrations` | Los Angeles | Active businesses by `location_start_date` | New business tax registration; NAICS tells you the type. Some dates are in the future (planned openings). |
| `austin_first_inspections` | Austin, TX | Health inspections, **first ever inspection** per facility | Austin doesn't label opening inspections, so "first time this facility shows up" stands in. |
| `cincinnati_first_inspections` | Cincinnati | Food safety inspections, first per license | Same trick. |
| `ct_business_registrations` | Connecticut | New business registrations (+ NAICS) | Earliest signal (LLC formed), noisier. |
| `colorado_business_entities` | Colorado | New business entities | Earliest signal, noisier. |
| `ny_state_new_corporations` | New York State | New DOS filings | Address is the service-of-process address, often the owner or an agent, not the shop. |
| `oregon_new_businesses` | Oregon | New registrations (rolling: last month only) | Run monthly to accumulate. |
| `texas_new_franchise_taxpayers` | Texas | New franchise taxpayers | Mailing address, often the owner. |

City health and license data mean "a shop is about to open at this address."
State registrations mean "someone just formed a coffee company," which is
earlier but needs a quick check (Google/Instagram) to find the actual location.

## How a lead is built

1. **Pull**: each source is queried server-side for the date window plus a
   name filter (coffee, espresso, cafe, roast, brew, boba, matcha, the big
   chains, etc.), so only a few hundred rows per source come back.
2. **Classify** (`classify()` in `leads.py`):
   - `strong`: name clearly means coffee (coffee, espresso, roaster, latte, boba, matcha, chains)
   - `category`: the dataset's category field says coffee/tea (NYC "Coffee/Tea", NAICS text)
   - `cafe`: name has "cafe" (often coffee, sometimes a diner)
   - `keyword`: name has brew(s), grind(s), grounds, grounded, cup, tea or perk. Counts on
     its own, unless the dataset's category is clearly not food (landscaping, construction...)
     or the name hits a noise filter (`KEYWORD_NEGATIVE`: "Grounds Maintenance", "Grounded Yoga")
   - `naics`: only the NAICS code says snack/beverage bar (722515)
   - `weak`: words like bean/bakery/donut plus a food category
   - negative patterns drop breweries, internet cafes, bookkeeping firms named "Platte", and
     any name with sandwich(es), burger, bowls or plates

   To add a search word, put it in `DEFAULT_WORDS` (what the portals are asked for) **and**
   in `STRONG`, `CAFE` or `KEYWORD` (what counts), all in `leads.py`. Six ArcGIS sources have
   their own `words` list in `sources.json`. To throw a word out, add it to `NEGATIVE`.
3. **Dedupe**: records collapse into one lead per location, keyed on street
   number + street name + ZIP. A Chicago shop with a new license *and* a license
   inspection becomes one lead with both signals.
4. **Score** 0 to 100: match strength + best signal (pre-opening inspection >
   new food permit > new license > state registration) + a bonus for multiple
   signals + recency, minus 45 for corporate chains (they buy POS centrally,
   so independents float to the top; chains stay in the table, flagged in `chain`).

## Prospect quality (Nov 2026)

- **Chains and non-shops.** `CHAINS` in `leads.py` covers national, regional and NYC/Chicago
  multi-unit brands (and breakfast chains with "cafe" in the name). `NON_SHOP` drops hotels,
  airports and terminals, food courts, campuses, hospitals, delis, bodegas, pubs, contract
  food service and corporate cafeterias. Any brand name seen at 4+ new storefronts in the
  last 12 months is flagged as a multi-location brand automatically; 2 to 3 is labeled
  "New location of existing brand". Add your own brands, patterns or exact names in
  `filters.json`; every run re-applies the lists to stored records.
- **Filings merged into storefronts.** A state LLC / trade-name filing whose business name
  matches exactly one storefront lead in the same state is folded into that lead, so the
  shop gets the filer's name (and the duplicate lead disappears).
- **Really new?** `enrich.py` checks whether a shop was already trading: earlier health
  inspections at the address (NYC, Chicago; same name = existing shop, other name =
  "replacing X"), review counts in web results, a Google business listing (optional
  `GOOGLE_PLACES_API_KEY`) and OpenStreetMap. Proven already-open shops show as
  "Already open", lose 35 points and are hidden by the page's default "New businesses +
  new locations" filter.
- **Chicago building permits** for coffee shop build-outs: an early signal (2 to 6 months
  ahead) with no shop name, merged into the shop's license or inspection at the same address
  when that arrives. Permit contacts are mostly landlords and contractors, so they rank low.
- **Facebook pages** are picked from the search results the search steps already fetch.
- **Coming soon online** (`discover.py`, weekly, needs `BRAVE_API_KEY`): 36 searches a week,
  rotating through the cities in `discovery.json`, for coffee shops announcing "coming soon" in
  local news, What Now articles, Instagram and Facebook (TikTok can be switched on there). Only search results are read. Keeps the shop's name, link, a
  street address and owner if mentioned, and an opening month if given ("opening in
  December" sets the estimate to December). Listicles, chains and non-coffee businesses are
  dropped; news must name the city. These merge into the shop's permit or license lead by
  address or by business name in the same state. About 450 searches a month for 36 cities.

## Estimated opening (`open_status`, `open_est_start`, `open_est_end`, `open_conf`)

Each lead gets a label (**Upcoming**, **Opening now**, **Probably open**) and a date range,
estimated from its best record: pre-opening inspection 0 to 6 weeks after the inspection
(high confidence), new food permit 0 to 30 days, new business license 2 weeks before to
6 weeks after, first-ever inspection 2 months before to 2 weeks after (usually already
open), state registration 3 to 9 months after (low confidence). An actual reported date
(Texas first-sales date) wins. These are rules of thumb in `OPENING_RULES` in `leads.py`;
a source can override with an `"opening": {"lo", "hi", "conf", "basis"}` block or map a real
date with `fields.open_date`. Tune them once real opening dates come in.

## Owner names, Instagram and contact info (`enrich.py`)

After each pull, `python3 enrich.py` fills an `enrichment` table (kept across
runs) and adds these columns to the CSV and the page: `owner`, `owner_role`,
`owners_all`, `email`, `website`, `instagram`, `instagram_conf`, `facebook`,
`tiktok`, `osm_phone`, `hours`, `shop_address`, `enrich_sources`.

| Step | Where it looks | What it gets |
|---|---|---|
| owners | Columns mapped as `owner` / `owner_org` / `email` in `sources.json` (CO registered agent, NY chairman / process name, CT business email) | owner or agent name, email |
| owners | Chicago **Business Owners** dataset (via license → account number) | owner name + title (president, managing member, sole proprietor…) |
| owners | CT **Business Registry – Principals** | principal names |
| owners | Oregon new-business filings (all associated names) | members, managers, registrant |
| owners | TX **Active Sales Tax Permit Holders** (by taxpayer number) | the actual storefront address and first sales date for TX state filings |
| osm | OpenStreetMap cafes via the Overpass API (cached a week per state) | website, Instagram, Facebook, phone, hours, matched by address or location + name |
| search | Brave Search API, **only if `BRAVE_API_KEY` is set** (free tier, ~45 leads a day) | Instagram handle + website for the top independent leads |
| web | The shop's home page and its About / Our Story / Team page, at most once a month | Instagram / Facebook / TikTok links, email, phone, owner or founder named on the site |
| people | Brave Search, **only if `BRAVE_API_KEY` is set** (8 leads a day by default) | owner / founder from news, local blogs and LinkedIn result titles |
| manual | `enrichment_manual.json` | anything you checked by hand; wins over the rest |

`instagram_conf`: **high** = handle matches the name and the city (or came
from the shop's own site / OpenStreetMap), **medium** = name matches but the
city wasn't confirmed (shown as "likely"), **verified** = checked by hand.
Instagram itself is never fetched.

Owner names from public filings are often a registered agent, an officer or a
filing contact rather than the day-to-day owner. A name the shop's own site, a
news story or a LinkedIn title calls "owner" or "founder" is ranked above
officers and agents, and is saved with a link to where it was found
(`web_owner`, `web_owner_role`, `web_owner_url`). Verify before outreach.
Daily Brave search volume is set by `SEARCH_LIMIT` and `OWNER_SEARCH_LIMIT` in
`.github/workflows/daily.yml` (defaults fit Brave's $5/month free credit). To turn on search: get a free key at
https://brave.com/search/api/, then add it as a repo secret named
`BRAVE_API_KEY` (Settings → Secrets and variables → Actions).

```bash
python3 enrich.py                      # all steps
python3 enrich.py --steps owners,osm   # just some
python3 enrich.py stats
```

When adding a source, map an owner / applicant / registrant column to
`fields.owner` (and a company name to `fields.owner_org`, an email to
`fields.email`) and set `"owner_role"` on the source, e.g. `"applicant"`.

## Sending leads to Clay (Dec 2026)

`export_site.py` writes the Clay columns for every lead, with the exact names of the Clay table
(`Shop Name`, `Owner First Name`, `Owner Last Name`, `Owner Full Name`, `Owner Role (from filing)`,
`Owning Company (from filing)`, `Address`, `City`, `State`, `ZIP`, `Email Already Known`, `Est. Opening`,
`Record That Found It`, `Record Date`, `Score`), plus new optional columns: `Phone Already Known`,
`Instagram Already Known`, `Website Already Known`, `Opening Status`, `Enrich Path`, `Owner Found At`, `Lead Key`.

- **Download for Clay** on the page exports exactly the leads on screen with those columns.
- `clay_export.csv` on the site is every independent Upcoming / Opening now lead, rebuilt each day.
- `Enrich Path` says what Clay has to do: `1` a person is on file (verify, then find phone/email),
  `2` only a company is on file (find the person behind it), `3` only the shop name and address.

Owner matching before export (`enrich.py`, owners step):
1. Owners straight from the record (owner / applicant / affiant / officer fields, and one-row-per-officer
   sources folded into `_owners`).
2. Company name -> people: when a lead only names a company, look for that company first in our own
   state filings (free, no network), then in the state's open business registry by exact name
   (Colorado, New York, Pennsylvania, Oregon, Connecticut; open data, cached 60 days per name).

## New sources (Dec 2026)

| Source | Type | What it adds |
|---|---|---|
| Florida DBPR new food service licenses | `csv_url` | Every food license approved since July 1, statewide: shop, location, phone, licensee |
| Florida Sunbiz daily filings | `sunbiz` (SFTP) | New LLCs/corporations with up to six officers; the state's published public login |
| Rhode Island weekly new entities | `ri_weekly` | New entities with officers (or the registered agent) |
| Delaware trade names | `socrata` | Trade name, owner (affiant), phone |
| San Francisco registered business locations | `socrata` | New locations, owner or company, NAICS |
| Seattle business licenses | `socrata` | Start date, legal name, phone |
| Boston food establishment licenses | `ckan` | License date, phone |
| Cambridge food permits (new businesses only) | `socrata` | Applicant name |
| Somerville food licenses | `socrata` | Applicant company |
| Alaska business licenses (statewide) | `alaska_cbpl` | Three free daily state CSVs joined by license number: owners, issue date, address, NAICS code, and the members/managers behind company owners |
| Las Vegas area business licenses | `arcgis`, `dateless` | Owners with titles, phone. No date column: the first run remembers what exists, later runs keep what is new |

Source options added: `date_format` (`yyyymmdd`, `iso_text`), `dateless`, `group_by` + `owner_list_field`
(one row per owner), `address_until_comma`.

## Database

- `leads`: one row per business location. Key columns: `name`, `address`,
  `city`, `state`, `zip`, `phone`, `first_event_date`, `signals`, `sources`,
  `match_level`, `chain`, `score`, `status` (yours to edit: new / contacted /
  won / not a fit), `notes`.
- `records`: every raw matching record, with the original row in `raw` (JSON).
- `runs`: what each run fetched, and any errors.

```sql
-- hottest independent leads
SELECT name, address, city, state, phone, first_event_date, signals, score
FROM leads WHERE chain = '' ORDER BY score DESC LIMIT 50;
```

## Add a jurisdiction

Most US cities, counties and states publish on **Socrata** (`data.<place>.gov`)
or **ArcGIS Hub**. Look for datasets named like *Food Establishment
Inspections*, *Health Permits*, *Business Licenses*, *New Business
Registrations*, or *Building Permits*.

1. Find the dataset and its 4x4 id (the `xxxx-xxxx` in the URL).
2. See its columns:
   ```bash
   python3 leads.py discover socrata data.cityofboston.gov abcd-1234
   python3 leads.py discover arcgis https://services.arcgis.com/.../FeatureServer/0
   ```
3. Add an entry to `sources.json`. Minimal Socrata example:
   ```json
   {
     "id": "denver_food_licenses",
     "jurisdiction": "Denver, CO", "state": "CO", "level": "city",
     "type": "socrata", "domain": "data.denvergov.org", "dataset": "abcd-1234",
     "signal": "new_food_permit",
     "date_field": "issue_date",
     "extra_where": "license_type = 'Retail Food Establishment'",
     "filter_fields": ["business_name"],
     "fields": {"id": "license_id", "name": "business_name", "address": "address",
                "city": "city", "zip": "zip", "phone": "phone", "date": "issue_date"}
   }
   ```
4. `python3 leads.py run --only denver_food_licenses` and check the counts.

Source keys:

| key | meaning |
|---|---|
| `type` | `socrata` or `arcgis` (ArcGIS uses `url` = the FeatureServer layer instead of domain/dataset) |
| `signal` | `pre_opening_inspection`, `new_food_permit`, `plan_review`, `building_permit`, `new_business_license`, `business_registration`, `inspection` (drives the score) |
| `date_field` | the date that means "opened / applied / registered" |
| `extra_where` | extra SoQL/SQL filter, e.g. only new licenses or only opening inspections |
| `filter_fields` | fields the coffee name filter runs on (add a category field if there is one) |
| `fields` | map of our columns to theirs. A list joins fields (`["building","street"]`); `"a\|b"` takes the first non-empty |
| `mode: "first_appearance"` + `group_fields` | for inspection datasets with no "opening" label: keeps facilities whose *first* record is inside the window |
| `address_has_city` | address string contains "City, ST 12345" and should be split |
| `drop_unless_state` | drop rows whose state isn't this (state filings with out-of-state mailing addresses) |
| `exclude_status` | regex on the status field to drop (dissolved, revoked...) |
| `enabled: false` | keep the entry but skip it |

### Good next sources

- **Building/tenant-improvement permits** (Seattle, SF, Austin, Denver,
  Nashville): the earliest storefront signal, 2 to 6 months before opening.
  Filter on description text like "coffee" or "cafe".
- **County health plan reviews** (Maricopa, King, Miami-Dade, Harris): new
  food establishment plan review is the earliest health signal.
- **State liquor/food sales tax permits** (e.g. TX Comptroller sales tax
  permits with NAICS 722515).
- More state business registries on Socrata: Iowa, Washington, Delaware
  (paid), Florida Sunbiz (bulk files, not an API).

## Caveats

- Name matching misses shops with no coffee word in the name ("Sightglass",
  "Blue Door"). NYC's cuisine tag and LA/CT NAICS codes catch some of these.
- State registrations include ghost kitchens, roasters, mobile carts and
  people who never open. Score reflects that.
- San Francisco's portal blocked browser requests during the first build, so
  it's not in yet.

## Using the page (Nov 2026)

- **Filters** (Opening, Type, Contact info, Signals, State, My status) each let you tick several
  options. Contact info and Signals have an Any / All switch: *Any* = at least one ticked item,
  *All* = every ticked item. Each option shows how many leads it would match.
- **(i) boxes** explain how every filter, option and column is worked out. Hover (or tap on a phone).
- **Views**: *High confidence* (opening now or upcoming, new businesses and new locations, owner
  name known) is built in, and you can save your own. Saved views live in your browser. The page
  link updates as you filter, so a link reopens the same view.
- **Download CSV** exports exactly the leads on screen, ready for Clay.
- **Phone lookups**: when the owner search finds no name and the permit gave a phone number,
  the tool searches the number and takes a person listed with it (only if exactly one person is
  named next to that number). Shown as "listed with this phone number (check)".
- **Brave search budget**: hard cap of 900 searches a month (`budget.py`), only on the scheduled
  6am run. Merging a PR or running the workflow by hand never uses searches.
