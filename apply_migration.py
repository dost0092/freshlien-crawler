#!/usr/bin/env python3
"""Apply migration 004 to Supabase Postgres (DDL). Requires database password."""

from __future__ import annotations

import os
import re
import sys
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent
load_dotenv(ROOT / ".env")

SQL_FILE = ROOT / "sql" / "004_scraper_civilview_fields.sql"


def build_database_url() -> str:
    direct = (os.environ.get("DATABASE_URL") or "").strip()
    if direct:
        return direct

    supabase_url = (os.environ.get("SUPABASE_URL") or "").strip()
    password = (os.environ.get("SUPABASE_DB_PASSWORD") or "").strip()
    if not supabase_url or not password:
        return ""

    m = re.search(r"https://([a-z0-9]+)\.supabase\.co", supabase_url)
    if not m:
        return ""
    ref = m.group(1)
    host = os.environ.get("SUPABASE_DB_HOST", f"aws-0-us-east-1.pooler.supabase.com")
    port = os.environ.get("SUPABASE_DB_PORT", "6543")
    user = os.environ.get("SUPABASE_DB_USER", f"postgres.{ref}")
    db = os.environ.get("SUPABASE_DB_NAME", "postgres")
    return f"postgresql://{user}:{password}@{host}:{port}/{db}"


def main() -> int:
    if not SQL_FILE.exists():
        print(f"Missing {SQL_FILE}", file=sys.stderr)
        return 1

    db_url = build_database_url()
    if not db_url:
        print(
            "Add your database password to .env, then re-run:\n\n"
            "  SUPABASE_DB_PASSWORD=your-database-password\n\n"
            "Find it: Supabase Dashboard → Project Settings → Database → Database password\n"
            "Or set full DATABASE_URL (Connection string → URI, mode Transaction pooler).\n\n"
            "Manual alternative: open SQL Editor and paste sql/004_scraper_civilview_fields.sql",
            file=sys.stderr,
        )
        return 1

    try:
        import psycopg2
    except ImportError:
        print("Install psycopg2: pip install psycopg2-binary", file=sys.stderr)
        return 1

    sql = SQL_FILE.read_text(encoding="utf-8")
    statements = [s.strip() for s in re.split(r";\s*\n", sql) if s.strip() and not s.strip().startswith("--")]

    print(f"Applying {SQL_FILE.name} ({len(statements)} statements)...")
    conn = psycopg2.connect(db_url)
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            for stmt in statements:
                cur.execute(stmt)
        print("Migration 004 applied successfully.")
        return 0
    except Exception as e:
        print(f"Migration failed: {e}", file=sys.stderr)
        return 1
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
