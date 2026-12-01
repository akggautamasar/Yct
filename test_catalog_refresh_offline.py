"""Offline regression tests: never contact YCT or open the production catalogue."""
import asyncio
import os
import sqlite3
import sys
import tempfile
import types
from unittest.mock import AsyncMock

with tempfile.TemporaryDirectory(prefix="airyct-catalog-test-") as work:
    dbpath = os.path.join(work, "old.sqlite3")
    with sqlite3.connect(dbpath) as db:
        db.execute("CREATE TABLE categories (id INTEGER PRIMARY KEY, name TEXT NOT NULL, indexed_at INTEGER NOT NULL DEFAULT 0)")
        db.execute("INSERT INTO categories VALUES(1,'Cached',100)")
    os.environ["CATALOG_DB_PATH"] = dbpath
    sys.modules["config"] = types.SimpleNamespace(WORK_DIR=work)
    sys.modules["scraper"] = types.SimpleNamespace(
        ensure_login=AsyncMock(return_value=True),
        get_books_in_category=AsyncMock(),
        get_book_details=AsyncMock(return_value=("Example", 99)),
    )
    import catalog
    import httpx

    async def check():
        catalog._upsert_categories([{"id": 2, "name": "Unavailable"}, {"id": 3, "name": "Failure"}])
        catalog._save_books(1, [{"detail_id": 7, "book_id": 8, "name": "Cached book"}])
        indexed_at = next(c["indexed_at"] for c in catalog.categories() if c["id"] == 1)
        catalog.scraper.get_books_in_category.side_effect = RuntimeError("No book detail links found for category 1; upstream layout, access or category may have changed")
        assert await catalog.sync_category(1) == 0
        assert len(catalog.books(1)) == 1
        assert next(c["indexed_at"] for c in catalog.categories() if c["id"] == 1) == indexed_at
        catalog.scraper.get_books_in_category.side_effect = RuntimeError("No book detail links found for category 2; upstream layout, access or category may have changed")
        assert await catalog.ensure_books(2) == []
        calls = catalog.scraper.get_books_in_category.call_count
        assert await catalog.ensure_books(2) == []
        assert catalog.scraper.get_books_in_category.call_count == calls
        assert not catalog._indexed(2)
        catalog.scraper.get_books_in_category.side_effect = RuntimeError("YCT redirected category request to login")
        try:
            await catalog.sync_category(3)
            raise AssertionError("Authentication error suppressed")
        except RuntimeError as e:
            assert "redirected" in str(e)
        assert catalog.status()["failed_categories"] == 1
        assert catalog.status()["no_listing_categories"] == 2
        catalog.scraper.get_books_in_category.side_effect = [httpx.ConnectError("temporary"), [{"detail_id": 9}]]
        assert await catalog.sync_category(2) == 0
        assert len(catalog.books(2)) == 1
        assert catalog._indexed(2)
        assert catalog.status()["no_listing_categories"] == 1
        print("PASS: migration, cached books, no-listing cooldown, authentication failure, retry and recovery.")

    asyncio.run(check())
