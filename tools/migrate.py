"""Applies db/migrations/*.sql in order, once each.  python -m tools.migrate"""

import asyncio
from pathlib import Path

import asyncpg

from blinkut.common.config import settings

MIGRATIONS = Path(__file__).resolve().parent.parent / "db" / "migrations"


async def migrate(dsn: str | None = None) -> None:
    conn = await asyncpg.connect(dsn or settings.database_url)
    try:
        await conn.execute("CREATE TABLE IF NOT EXISTS public.schema_migrations "
                           "(name text PRIMARY KEY, applied_at timestamptz DEFAULT now())")
        done = {r["name"] for r in await conn.fetch("SELECT name FROM public.schema_migrations")}
        for path in sorted(MIGRATIONS.glob("*.sql")):
            if path.name in done:
                continue
            async with conn.transaction():
                await conn.execute(path.read_text(encoding="utf-8"))
                await conn.execute("INSERT INTO public.schema_migrations (name) VALUES ($1)", path.name)
            print(f"applied {path.name}")
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(migrate())
