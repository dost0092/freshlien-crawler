#!/usr/bin/env python3
"""
FreshLien Crawler — CivilView foreclosure scraper → Supabase.

Run manually:
  cd freshlien-crawler && pip install -r requirements.txt && playwright install chromium
  cp .env.example .env   # set SUPABASE_URL + SUPABASE_SERVICE_ROLE_KEY
  python main.py

Optional env:
  SCRAPER_COUNTY_IDS=34,25     # limit counties
  SCRAPER_MAX_DETAILS_PER_COUNTY=5
  SCRAPER_DELAY_SECONDS=1.5
"""

from __future__ import annotations

import asyncio
import base64
import html
import json
import logging
import os
import re
import sys
from datetime import date, datetime
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urljoin, urlparse

import httpx
from dotenv import load_dotenv
from playwright.async_api import TimeoutError as PlaywrightTimeoutError
from playwright.async_api import async_playwright
from postgrest.exceptions import APIError
from geocode import NominatimGeocoder
from supabase import Client, create_client

# -----------------------------------------------------------------------------
# Config
# -----------------------------------------------------------------------------
BASE_URL = "https://salesweb.civilview.com/"
POLITE_DELAY = float(os.environ.get("SCRAPER_DELAY_SECONDS", "1.5"))
MAX_RETRIES = 5
PAGE_TIMEOUT_MS = int(os.environ.get("SCRAPER_PAGE_TIMEOUT_MS", "45000"))
# domcontentloaded is faster and avoids hangs; networkidle waits for all network activity
PAGE_WAIT_UNTIL = os.environ.get("SCRAPER_PAGE_WAIT_UNTIL", "domcontentloaded")
ROOT_DIR = Path(__file__).resolve().parent
LOG_DIR = ROOT_DIR / "logs"
ENV_FILE = ROOT_DIR / ".env"

load_dotenv(ENV_FILE)


def setup_logging() -> logging.Logger:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    log_file = os.environ.get("SCRAPER_LOG_FILE", str(LOG_DIR / "scraper.log"))
    if not Path(log_file).is_absolute():
        log_file = str(Path(__file__).resolve().parent / log_file)

    logger = logging.getLogger("freshlien.scraper")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()

    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%d %H:%M:%S")
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    logger.addHandler(sh)

    fh = logging.FileHandler(log_file, encoding="utf-8")
    fh.setFormatter(fmt)
    logger.addHandler(fh)

    return logger


log = setup_logging()


# -----------------------------------------------------------------------------
# Parsing helpers
# -----------------------------------------------------------------------------
def parse_county_label(display: str) -> tuple[str, str]:
    """Return (county_name, state) for counties table."""
    label = html.unescape(display).strip()

    extra = re.match(r"^(.+?)\s+County,\s*([A-Z]{2}),\s*(.+)$", label)
    if extra:
        base, state, suffix = extra.groups()
        return f"{base} ({suffix.strip()})", state

    parish = re.match(r"^(.+?)\s+Parish,\s*([A-Z]{2})$", label)
    if parish:
        return f"{parish.group(1)} Parish", parish.group(2)

    county = re.match(r"^(.+?)\s+County,\s*([A-Z]{2})$", label)
    if county:
        return county.group(1), county.group(2)

    short = re.match(r"^(.+),\s*([A-Z]{2})$", label)
    if short:
        name = short.group(1).replace(" County", "").strip()
        return name, short.group(2)

    return label, "US"


def parse_sale_datetime(date_str: str) -> date | None:
    if not date_str:
        return None
    date_str = re.sub(r"\s+", " ", date_str.strip())
    for fmt in ("%m/%d/%Y %I:%M %p", "%m/%d/%Y"):
        try:
            return datetime.strptime(date_str, fmt).date()
        except ValueError:
            continue
    return None


def to_json_date(value: date | datetime | str | None) -> str | None:
    """Serialize dates for Supabase/PostgREST JSON (requires strings, not date objects)."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return str(value) if value else None


def parse_money(value: str) -> float | None:
    if not value:
        return None
    cleaned = re.sub(r"[^\d.]", "", value.strip())
    if not cleaned:
        return None
    try:
        return float(cleaned)
    except ValueError:
        return None


def parse_address(raw: str) -> tuple[str, str | None, str | None, str | None]:
    """Split street / city / state / zip from a single-line or <br> address."""
    if not raw:
        return "", None, None, None
    text = re.sub(r"<br\s*/?>", "\n", raw, flags=re.I)
    text = re.sub(r"\s+", " ", html.unescape(text).replace("\n", " ")).strip()
    m = re.search(r"^(.+?)\s+([A-Za-z .'-]+)\s+([A-Z]{2})\s+(\d{5}(?:-\d{4})?)$", text)
    if m:
        return m.group(1).strip(), m.group(2).strip(), m.group(3), m.group(4)
    return text, None, None, None


def extract_property_id(href: str) -> str:
    try:
        return parse_qs(urlparse(href).query).get("PropertyId", [""])[0]
    except Exception:
        return ""


def norm_text(s: str) -> str:
    return re.sub(r"\s+", " ", (s or "")).strip()


# -----------------------------------------------------------------------------
# Discover counties from homepage (all CivilView listings)
# -----------------------------------------------------------------------------
async def discover_counties() -> list[dict[str, str]]:
    async with httpx.AsyncClient(timeout=30.0, follow_redirects=True) as client:
        resp = await client.get(BASE_URL)
        resp.raise_for_status()
        body = resp.text

    pattern = re.compile(
        r'href="/Sales/SalesSearch\?countyId=(\d+)"[^>]*>([^<]+)',
        re.I,
    )
    counties: list[dict[str, str]] = []
    seen: set[str] = set()
    for county_id, raw_label in pattern.findall(body):
        if county_id in seen:
            continue
        seen.add(county_id)
        display = html.unescape(raw_label).strip()
        county_name, state = parse_county_label(display)
        counties.append(
            {
                "civilview_county_id": county_id,
                "display_name": display,
                "county_name": county_name,
                "state": state,
            }
        )
    return counties


# -----------------------------------------------------------------------------
# Supabase repository
# -----------------------------------------------------------------------------
class SupabaseRepo:
    def __init__(self, client: Client, schema_v4: bool = True):
        self.client = client
        self.schema_v4 = schema_v4
        self._county_cache: dict[str, str] = {}

    def start_run(self) -> str | None:
        try:
            row = (
                self.client.table("scraper_runs")
                .insert({"status": "running"})
                .execute()
            )
            return row.data[0]["id"]
        except APIError as e:
            err = str(e).lower()
            if "scraper_runs" in err or "pgrst205" in err or "does not exist" in err:
                log.warning(
                    "Table scraper_runs not found — run fresh-lein/supabase/migrations/004_scraper_civilview_fields.sql"
                )
                return None
            raise

    def finish_run(self, run_id: str | None, stats: dict[str, Any], errors: list[str]):
        if not run_id:
            return
        excerpt = "\n".join(errors[-20:]) if errors else None
        self.client.table("scraper_runs").update(
            {
                "status": "completed" if not errors else "completed_with_errors",
                "finished_at": datetime.utcnow().isoformat(),
                "counties_total": stats.get("counties_total", 0),
                "counties_ok": stats.get("counties_ok", 0),
                "counties_failed": stats.get("counties_failed", 0),
                "properties_found": stats.get("properties_found", 0),
                "properties_upserted": stats.get("properties_upserted", 0),
                "properties_failed": stats.get("properties_failed", 0),
                "error_summary": "; ".join(errors[:10]) if errors else None,
                "log_excerpt": excerpt,
            }
        ).eq("id", run_id).execute()

    def fail_run(self, run_id: str | None, message: str):
        if not run_id:
            return
        self.client.table("scraper_runs").update(
            {
                "status": "failed",
                "finished_at": datetime.utcnow().isoformat(),
                "error_summary": message[:2000],
            }
        ).eq("id", run_id).execute()

    def ensure_county(self, county: dict[str, str]) -> str:
        cv_id = county["civilview_county_id"]
        cache_key = cv_id if self.schema_v4 else f"{county['county_name']}|{county['state']}"
        if cache_key in self._county_cache:
            return self._county_cache[cache_key]

        county_uuid = None
        if self.schema_v4:
            existing = (
                self.client.table("counties")
                .select("id")
                .eq("civilview_county_id", cv_id)
                .limit(1)
                .execute()
            )
            if existing.data:
                county_uuid = existing.data[0]["id"]

        if county_uuid is None:
            by_name = (
                self.client.table("counties")
                .select("id")
                .eq("county_name", county["county_name"])
                .eq("state", county["state"])
                .limit(1)
                .execute()
            )
            payload: dict[str, Any] = {
                "county_name": county["county_name"],
                "state": county["state"],
                "is_active": True,
            }
            if self.schema_v4:
                payload["display_name"] = county["display_name"]
                payload["civilview_county_id"] = cv_id

            if by_name.data:
                county_uuid = by_name.data[0]["id"]
                if self.schema_v4:
                    self.client.table("counties").update(payload).eq("id", county_uuid).execute()
            else:
                inserted = self.client.table("counties").insert(payload).execute()
                county_uuid = inserted.data[0]["id"]

        self._county_cache[cache_key] = county_uuid
        return county_uuid

    def mark_county_scrape(self, county_uuid: str, status: str):
        if not self.schema_v4:
            return
        self.client.table("counties").update(
            {
                "last_scraped_at": datetime.utcnow().isoformat(),
                "scraper_status": status,
            }
        ).eq("id", county_uuid).execute()

    def upsert_foreclosure(self, county_uuid: str, record: dict[str, Any]) -> str | None:
        payload: dict[str, Any] = {
            "county_id": county_uuid,
            "sheriff_number": record.get("sheriff_number"),
            "court_case_number": record.get("court_case_number"),
            "sale_date": to_json_date(record.get("sale_date")),
            "plaintiff": record.get("plaintiff"),
            "defendant": record.get("defendant"),
            "property_address": record.get("property_address"),
            "city": record.get("city"),
            "state": record.get("state"),
            "zip_code": record.get("zip_code"),
            "parcel_number": record.get("parcel_number"),
            "attorney_name": record.get("attorney_name"),
            "starting_bid": record.get("starting_bid"),
            "appraised_value": record.get("appraised_value"),
            "status": record.get("status") or "Scheduled",
        }
        lat = record.get("latitude")
        lng = record.get("longitude")
        if lat is not None and lng is not None:
            payload["latitude"] = lat
            payload["longitude"] = lng
        if self.schema_v4:
            payload["civilview_property_id"] = record.get("civilview_property_id")

        prop_id = record.get("civilview_property_id") if self.schema_v4 else None
        sheriff = record.get("sheriff_number")

        if prop_id:
            existing = (
                self.client.table("foreclosure_cases")
                .select("id")
                .eq("county_id", county_uuid)
                .eq("civilview_property_id", prop_id)
                .limit(1)
                .execute()
            )
        elif sheriff:
            existing = (
                self.client.table("foreclosure_cases")
                .select("id")
                .eq("county_id", county_uuid)
                .eq("sheriff_number", sheriff)
                .limit(1)
                .execute()
            )
        else:
            return None

        if existing.data:
            case_id = existing.data[0]["id"]
            self.client.table("foreclosure_cases").update(payload).eq("id", case_id).execute()
        else:
            inserted = self.client.table("foreclosure_cases").insert(payload).execute()
            case_id = inserted.data[0]["id"]

        return case_id

    def replace_status_history(self, case_id: str, history: list[dict[str, Any]]):
        self.client.table("foreclosure_status_history").delete().eq(
            "foreclosure_case_id", case_id
        ).execute()
        if not history:
            return
        rows = [
            {
                "foreclosure_case_id": case_id,
                "status": h["status"],
                "status_date": to_json_date(h.get("status_date")),
            }
            for h in history
        ]
        self.client.table("foreclosure_status_history").insert(rows).execute()


# -----------------------------------------------------------------------------
# Playwright scraper
# -----------------------------------------------------------------------------
class CivilViewScraper:
    def __init__(self, repo: SupabaseRepo):
        self.repo = repo

    async def goto_with_retry(self, page, url: str, max_retries: int = 3):
        last_exc = None
        for attempt in range(max_retries):
            try:
                resp = await page.goto(
                    url, wait_until=PAGE_WAIT_UNTIL, timeout=PAGE_TIMEOUT_MS
                )
                if resp and 200 <= resp.status < 400:
                    return resp
                await asyncio.sleep(2**attempt)
            except Exception as e:
                last_exc = e
                await asyncio.sleep(2**attempt)
        if last_exc:
            raise last_exc

    async def dismiss_banners(self, page):
        for sel in (
            "button:has-text('Accept')",
            "button:has-text('I Agree')",
            "button:has-text('Close')",
            "button.cookie-accept",
            "button[aria-label='Close']",
        ):
            try:
                loc = page.locator(sel)
                if await loc.count():
                    await loc.first.click(timeout=1500)
                    await page.wait_for_timeout(200)
            except Exception:
                continue

    async def get_table_columns(self, page) -> dict[str, int]:
        header_ths = page.locator("table.table.table-striped thead tr th")
        if await header_ths.count() == 0:
            header_ths = page.locator("table.table.table-striped tr").first.locator("th")
        colmap: dict[str, int] = {}
        for i in range(await header_ths.count()):
            htxt = (await header_ths.nth(i).inner_text()).strip().lower()
            if "sheriff" in htxt:
                colmap["sheriff"] = i
            elif "sale" in htxt and "date" in htxt:
                colmap["sales_date"] = i
            elif "plaintiff" in htxt:
                colmap["plaintiff"] = i
            elif "defendant" in htxt:
                colmap["defendant"] = i
            elif "address" in htxt:
                colmap["address"] = i
            elif "attorney" in htxt:
                colmap["attorney"] = i
            elif "parcel" in htxt:
                colmap["parcel"] = i
        return colmap

    async def safe_cell(self, row, colmap: dict[str, int], key: str) -> str:
        idx = colmap.get(key)
        if idx is None:
            return ""
        try:
            cells = await row.locator("td").all()
            if idx < len(cells):
                return norm_text(await cells[idx].inner_text())
        except Exception:
            pass
        return ""

    async def scrape_county_list(self, page, county: dict[str, str]) -> list[dict[str, str]]:
        url = f"{BASE_URL}Sales/SalesSearch?countyId={county['civilview_county_id']}"
        log.info("Scraping listings: %s (id=%s)", county["display_name"], county["civilview_county_id"])

        for attempt in range(MAX_RETRIES):
            try:
                await self.goto_with_retry(page, url)
                await self.dismiss_banners(page)
                try:
                    await page.wait_for_selector(
                        "table.table.table-striped tbody tr, .no-sales, #noData",
                        timeout=30000,
                    )
                except PlaywrightTimeoutError:
                    log.warning("No table for %s", county["display_name"])
                    return []

                if await page.locator(".no-sales, #noData").count():
                    log.info("No sales for %s", county["display_name"])
                    return []

                colmap = await self.get_table_columns(page)
                if not colmap:
                    log.warning("Could not map columns for %s", county["display_name"])
                    return []

                rows = page.locator("table.table.table-striped tbody tr")
                n = await rows.count()
                log.info("Found %d listings for %s", n, county["display_name"])
                results: list[dict[str, str]] = []
                for i in range(n):
                    row = rows.nth(i)
                    link = row.locator("td.hidden-print a").first
                    href = await link.get_attribute("href") if await link.count() else ""
                    prop_id = extract_property_id(href or "")
                    detail_path = href if href.startswith("/") else f"/Sales/SaleDetails?PropertyId={prop_id}"

                    results.append(
                        {
                            "civilview_property_id": prop_id,
                            "sheriff_number": await self.safe_cell(row, colmap, "sheriff"),
                            "sales_date_raw": await self.safe_cell(row, colmap, "sales_date"),
                            "plaintiff": await self.safe_cell(row, colmap, "plaintiff"),
                            "defendant": await self.safe_cell(row, colmap, "defendant"),
                            "address_raw": await self.safe_cell(row, colmap, "address"),
                            "attorney_name": await self.safe_cell(row, colmap, "attorney"),
                            "parcel_number": await self.safe_cell(row, colmap, "parcel"),
                            "detail_url": urljoin(BASE_URL, detail_path),
                        }
                    )
                return results
            except Exception as e:
                log.warning(
                    "County list attempt %s/%s failed for %s: %s",
                    attempt + 1,
                    MAX_RETRIES,
                    county["display_name"],
                    e,
                )
                await asyncio.sleep(2**attempt)
        return []

    async def scrape_sale_details(self, page, detail_url: str) -> dict[str, Any]:
        await self.goto_with_retry(page, detail_url)
        await self.dismiss_banners(page)

        details: dict[str, str] = {}
        items = page.locator(".sale-detail-item")
        for i in range(await items.count()):
            item = items.nth(i)
            label = norm_text(await item.locator(".sale-detail-label").inner_text()).rstrip(":")
            value_el = item.locator(".sale-detail-value")
            value_html = await value_el.inner_html() if await value_el.count() else ""
            value = norm_text(re.sub(r"<[^>]+>", " ", value_html))
            key = label.lower()
            details[key] = value

        current_status = "Scheduled"
        status_heading = page.locator("h2:has-text('Status History') span")
        if await status_heading.count():
            span_text = norm_text(await status_heading.first.inner_text())
            m = re.search(r"Current Status:\s*([^(-]+)", span_text, re.I)
            if m:
                current_status = m.group(1).strip()

        history: list[dict[str, Any]] = []
        hist_rows = page.locator("#longTable tbody tr, table.table-striped#longTable tbody tr")
        if await hist_rows.count() == 0:
            hist_rows = page.locator("h2:has-text('Status History') ~ table tbody tr")

        for i in range(await hist_rows.count()):
            row = hist_rows.nth(i)
            cells = row.locator("td")
            if await cells.count() < 2:
                continue
            status = norm_text(await cells.nth(0).inner_text())
            status_date_raw = norm_text(await cells.nth(1).inner_text())
            if status:
                history.append(
                    {
                        "status": status,
                        "status_date": parse_sale_datetime(status_date_raw),
                    }
                )

        address_raw = details.get("address", "")
        street, city, st, zip_code = parse_address(address_raw)

        return {
            "sheriff_number": details.get("sheriff #") or details.get("sheriff"),
            "court_case_number": details.get("court case #") or details.get("court case"),
            "sale_date": parse_sale_datetime(details.get("sales date", "")),
            "plaintiff": details.get("plaintiff"),
            "defendant": details.get("defendant"),
            "property_address": street or address_raw,
            "city": city,
            "state": st,
            "zip_code": zip_code,
            "parcel_number": details.get("parcel #") or details.get("parcel"),
            "attorney_name": details.get("attorney"),
            "starting_bid": parse_money(details.get("starting bid", "")),
            "appraised_value": parse_money(details.get("appraised value", "")),
            "status": current_status,
            "status_history": history,
        }


# -----------------------------------------------------------------------------
# Orchestration
# -----------------------------------------------------------------------------
def is_write_capable_key(key: str) -> bool:
    if key.startswith("sb_secret_"):
        return True
    if key.startswith("sb_publishable_"):
        return False
    role = jwt_role(key)
    return role == "service_role"


def jwt_role(key: str) -> str | None:
    """Return role claim from Supabase JWT key, if decodable."""
    if not key.startswith("eyJ"):
        return None
    try:
        payload = key.split(".")[1]
        payload += "=" * (-len(payload) % 4)
        data = json.loads(base64.urlsafe_b64decode(payload))
        return data.get("role")
    except Exception:
        return None


def get_supabase_key() -> str:
    return (
        os.environ.get("SUPABASE_SERVICE_ROLE_KEY")
        or os.environ.get("SUPABASE_KEY")
        or ""
    ).strip()


def get_supabase() -> Client:
    url = (os.environ.get("SUPABASE_URL") or "").strip()
    key = get_supabase_key()

    if (
        not url
        or not key
        or "your-project" in url
        or key == "your-service-role-key"
        or key == "PASTE_YOUR_SECRET_KEY_HERE"
    ):
        if not ENV_FILE.exists():
            log.error(
                "Missing %s — copy the template and add your Supabase keys:\n"
                "  cp .env.example .env\n"
                "  # edit .env: SUPABASE_URL + SUPABASE_SERVICE_ROLE_KEY",
                ENV_FILE,
            )
        else:
            log.error(
                "SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY must be set in %s",
                ENV_FILE,
            )
        sys.exit(1)
    return create_client(url, key)


def schema_has_civilview_columns(client: Client) -> bool:
    try:
        client.table("counties").select("civilview_county_id").limit(1).execute()
        return True
    except APIError as e:
        err = str(e).lower()
        if "civilview_county_id" in err and ("42703" in err or "does not exist" in err):
            return False
        raise


def verify_supabase(client: Client) -> bool:
    """Validate URL/key and scraper schema. Returns True if migration 004 is applied."""
    try:
        client.table("counties").select("id").limit(1).execute()
    except APIError as e:
        err = str(e).lower()
        if "invalid api key" in err or "'code': 401" in err or "401" in err:
            key = get_supabase_key()
            key_hint = "sb_secret_..." if key.startswith("sb_secret_") else "eyJ... (JWT)"
            log.error(
                "Supabase rejected your API key (401 Invalid API key).\n"
                "  • URL in .env: %s\n"
                "  • Key type detected: %s\n"
                "  Fix in Supabase Dashboard → Project Settings → API Keys:\n"
                "    1. Confirm the Project URL matches SUPABASE_URL exactly\n"
                "    2. Create or copy a **secret** key (sb_secret_...) — NOT publishable/anon\n"
                "    3. Or use legacy **service_role** JWT (starts with eyJ)\n"
                "    4. Paste into %s as SUPABASE_SERVICE_ROLE_KEY\n"
                "  If the key was exposed, rotate it in the dashboard before re-running.",
                os.environ.get("SUPABASE_URL", ""),
                key_hint,
                ENV_FILE,
            )
            sys.exit(1)
        if "counties" in err and ("pgrst205" in err or "does not exist" in err):
            log.error(
                "Table counties not found. Run migrations in Supabase SQL Editor:\n"
                "  fresh-lein/supabase/migrations/001_initial_schema.sql (and 002–004)"
            )
            sys.exit(1)
        raise
    except Exception as e:
        log.exception("Supabase connection check failed: %s", e)
        sys.exit(1)

    log.info("Supabase connection OK")

    key = get_supabase_key()
    if not is_write_capable_key(key):
        role = jwt_role(key) or ("publishable" if key.startswith("sb_publishable_") else "unknown")
        log.error(
            "SUPABASE_SERVICE_ROLE_KEY cannot write to the database (detected: %s).\n"
            "  Use a **secret** key (sb_secret_...) or legacy **service_role** JWT.\n"
            "  Supabase Dashboard → Project Settings → API Keys → Secret keys → Reveal\n"
            "  Paste into %s — NOT publishable or anon.",
            role,
            ENV_FILE,
        )
        sys.exit(1)

    if schema_has_civilview_columns(client):
        log.info("Scraper schema OK (migration 004)")
        return True

    if os.environ.get("SCRAPER_REQUIRE_MIGRATION") == "1":
        sql_path = ROOT_DIR / "sql" / "004_scraper_civilview_fields.sql"
        log.error(
            "Migration 004 required (SCRAPER_REQUIRE_MIGRATION=1). Run SQL from: %s",
            sql_path,
        )
        sys.exit(1)

    sql_path = ROOT_DIR / "sql" / "004_scraper_civilview_fields.sql"
    log.warning(
        "Migration 004 not applied — continuing in legacy mode (county name/state only).\n"
        "  For full scraper support, run once in Supabase SQL Editor:\n"
        "    %s\n"
        "  Or: python apply_migration.py (needs SUPABASE_DB_PASSWORD in .env)",
        sql_path,
    )
    return False


def filter_counties(counties: list[dict[str, str]]) -> list[dict[str, str]]:
    raw = os.environ.get("SCRAPER_COUNTY_IDS", "").strip()
    if not raw:
        return counties
    allowed = {x.strip() for x in raw.split(",") if x.strip()}
    return [c for c in counties if c["civilview_county_id"] in allowed]


async def run():
    max_details = int(os.environ.get("SCRAPER_MAX_DETAILS_PER_COUNTY", "0") or "0")

    log.info("=== FreshLien CivilView scraper starting ===")
    counties = filter_counties(await discover_counties())
    log.info("Discovered %d counties to scrape", len(counties))

    if not counties:
        log.error("No counties found on CivilView homepage")
        sys.exit(1)

    client = get_supabase()
    schema_v4 = verify_supabase(client)
    repo = SupabaseRepo(client, schema_v4=schema_v4)
    scraper = CivilViewScraper(repo)

    run_id = repo.start_run()
    stats = {
        "counties_total": len(counties),
        "counties_ok": 0,
        "counties_failed": 0,
        "properties_found": 0,
        "properties_upserted": 0,
        "properties_failed": 0,
        "geocoded": 0,
        "geocode_failed": 0,
    }
    errors: list[str] = []
    geocode_enabled = os.environ.get("SCRAPER_GEOCODE", "1").strip() not in ("0", "false", "no")
    geocoder = NominatimGeocoder() if geocode_enabled else None
    if geocode_enabled:
        log.info("Nominatim geocoding enabled (1 req/sec)")

    try:
        async with async_playwright() as pw:
            browser = await pw.chromium.launch(headless=True)
            page = await browser.new_page()

            for county in counties:
                county_uuid = None
                try:
                    county_uuid = repo.ensure_county(county)
                    listings = await scraper.scrape_county_list(page, county)
                    stats["properties_found"] += len(listings)

                    if max_details > 0:
                        listings = listings[:max_details]

                    county_upserted = 0
                    total_in_county = len(listings)
                    for idx, listing in enumerate(listings, start=1):
                        label = listing.get("address_raw") or listing.get("sheriff_number") or listing.get("civilview_property_id") or "?"
                        log.info(
                            "[%d/%d] %s — %s",
                            idx,
                            total_in_county,
                            county["display_name"],
                            label[:80],
                        )
                        try:
                            detail = await scraper.scrape_sale_details(page, listing["detail_url"])
                            await asyncio.sleep(0.3)

                            sale_date = detail.get("sale_date") or parse_sale_datetime(
                                listing.get("sales_date_raw", "")
                            )
                            addr_street, city, st, zip_code = parse_address(
                                listing.get("address_raw", "")
                            )
                            if detail.get("property_address"):
                                addr_street = detail["property_address"]
                                city = detail.get("city") or city
                                st = detail.get("state") or st
                                zip_code = detail.get("zip_code") or zip_code

                            record = {
                                "civilview_property_id": listing["civilview_property_id"],
                                "sheriff_number": detail.get("sheriff_number")
                                or listing.get("sheriff_number"),
                                "court_case_number": detail.get("court_case_number"),
                                "sale_date": sale_date.isoformat() if sale_date else None,
                                "plaintiff": detail.get("plaintiff") or listing.get("plaintiff"),
                                "defendant": detail.get("defendant") or listing.get("defendant"),
                                "property_address": addr_street,
                                "city": city,
                                "state": st or county["state"],
                                "zip_code": zip_code,
                                "parcel_number": detail.get("parcel_number")
                                or listing.get("parcel_number"),
                                "attorney_name": detail.get("attorney_name")
                                or listing.get("attorney_name"),
                                "starting_bid": detail.get("starting_bid"),
                                "appraised_value": detail.get("appraised_value"),
                                "status": detail.get("status"),
                            }

                            if geocoder:
                                lat, lng = await geocoder.geocode(
                                    record.get("property_address"),
                                    record.get("city"),
                                    record.get("state"),
                                    record.get("zip_code"),
                                )
                                if lat is not None and lng is not None:
                                    record["latitude"] = lat
                                    record["longitude"] = lng
                                    stats["geocoded"] += 1
                                else:
                                    stats["geocode_failed"] += 1

                            case_id = repo.upsert_foreclosure(county_uuid, record)
                            if case_id:
                                repo.replace_status_history(
                                    case_id, detail.get("status_history") or []
                                )
                                stats["properties_upserted"] += 1
                                county_upserted += 1
                            else:
                                stats["properties_failed"] += 1
                                msg = f"No upsert key for property {listing.get('civilview_property_id') or listing.get('sheriff_number')}"
                                errors.append(msg)
                                log.warning(msg)
                        except Exception as e:
                            stats["properties_failed"] += 1
                            msg = f"Detail failed {listing.get('detail_url')}: {e}"
                            errors.append(msg)
                            log.warning(msg)

                    repo.mark_county_scrape(county_uuid, "active")
                    stats["counties_ok"] += 1
                    log.info(
                        "Finished %s — %d listings, %d saved this county (%d total)",
                        county["display_name"],
                        len(listings),
                        county_upserted,
                        stats["properties_upserted"],
                    )
                except Exception as e:
                    stats["counties_failed"] += 1
                    msg = f"County failed {county['display_name']}: {e}"
                    errors.append(msg)
                    log.error(msg)
                    if county_uuid:
                        repo.mark_county_scrape(county_uuid, "failed")

                await asyncio.sleep(POLITE_DELAY)

            await browser.close()

        repo.finish_run(run_id, stats, errors)
        log.info(
            "=== Scraper complete — counties ok=%s failed=%s | upserted=%s failed=%s | geocoded=%s ===",
            stats["counties_ok"],
            stats["counties_failed"],
            stats["properties_upserted"],
            stats["properties_failed"],
            stats.get("geocoded", 0),
        )
        if errors:
            log.info("First errors: %s", errors[:5])

    except Exception as e:
        repo.fail_run(run_id, str(e))
        log.exception("Scraper aborted: %s", e)
        sys.exit(1)
    finally:
        if geocoder:
            await geocoder.close()


if __name__ == "__main__":
    asyncio.run(run())
