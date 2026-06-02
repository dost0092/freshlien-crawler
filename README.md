# FreshLien Crawler

Python crawler for [CivilView Sales Web](https://salesweb.civilview.com/). Scrapes foreclosure listings and detail pages, then upserts into the **FreshLien** Supabase database.

This repo is separate from [`fresh-lein`](../fresh-lein) (the SaaS frontend).

## What it writes

| Table | Purpose |
|-------|---------|
| `counties` | Auto-created/updated with `civilview_county_id` |
| `foreclosure_cases` | Listing + detail fields |
| `foreclosure_status_history` | Status timeline from detail page |
| `scraper_runs` | Run summary for cron / Airflow |

## Database migrations

Run SQL from the frontend repo in Supabase (SQL Editor):

1. `fresh-lein/supabase/migrations/001_initial_schema.sql`
2. `002_add_coordinates.sql`
3. `003_scraper_indexes.sql`
4. **`004_scraper_civilview_fields.sql`** — **required before scraping** (also copied to `sql/004_scraper_civilview_fields.sql`)

**API key:** use `sb_secret_...` or `service_role` JWT in `.env` — not `sb_publishable_` or `anon`.

If migration 004 is not applied, the crawler **still runs** in legacy mode (with a warning). For full CivilView ID support, apply migration 004:

If you see `column counties.civilview_county_id does not exist` (and want migration 004):

**Option A — SQL Editor** (fastest): open `sql/004_scraper_civilview_fields.sql`, paste in [Supabase SQL Editor](https://supabase.com/dashboard), Run.

**Option B — script**:
```bash
# Add SUPABASE_DB_PASSWORD to .env (Dashboard → Settings → Database)
pip install psycopg2-binary
python apply_migration.py
```

## Setup

```bash
cd freshlien-crawler
python3 -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
playwright install chromium
cp .env.example .env        # SUPABASE_URL + SUPABASE_SERVICE_ROLE_KEY
```

## Run manually

```bash
source .venv/bin/activate
python main.py
```

Logs: stdout and `logs/scraper.log`.

### Smoke test

```bash
SCRAPER_COUNTY_IDS=34,25,52 SCRAPER_MAX_DETAILS_PER_COUNTY=3 python main.py
```

## Automation (cron / DAG)

```bash
python main.py
```

Example cron:

```cron
0 6 * * * cd /path/to/freshlien-crawler && .venv/bin/python main.py >> logs/cron.log 2>&1
```

## Geocoding (Nominatim)

Each property address is geocoded via [OpenStreetMap Nominatim](https://nominatim.org/) before upsert (`latitude` / `longitude` on `foreclosure_cases`). Rate limit: 1 request/sec (OSM policy).

Disable: `SCRAPER_GEOCODE=0`

Set contact in User-Agent (recommended): `NOMINATIM_USER_AGENT=FreshLienCrawler/1.0 (you@example.com)`

## Counties

Discovers **all** counties on the CivilView homepage (~60), including TX constable precincts and sheriff offices.
