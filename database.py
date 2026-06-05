"""Database engine, session factory, and init_db for city_watcher v2."""
from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy import create_engine, event, text
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import NullPool, StaticPool

load_dotenv(Path(__file__).parent / ".env")

_DEFAULT_DB = f"sqlite:///{Path(__file__).parent / 'local.db'}"
DATABASE_URL = os.getenv("DATABASE_URL", _DEFAULT_DB)

# SQLite compatibility: swap postgres:// prefix, enable WAL mode
if DATABASE_URL.startswith("postgres://"):
    DATABASE_URL = DATABASE_URL.replace("postgres://", "postgresql://", 1)

_is_sqlite = DATABASE_URL.startswith("sqlite")

connect_args = {"check_same_thread": False} if _is_sqlite else {}

if _is_sqlite:
    import json as _json
    engine = create_engine(
        DATABASE_URL,
        connect_args={"check_same_thread": False},
        poolclass=NullPool,   # new connection per operation — no cross-thread locking
        json_serializer=_json.dumps,
        json_deserializer=_json.loads,
    )
else:
    engine = create_engine(DATABASE_URL, pool_pre_ping=True)

if _is_sqlite:
    @event.listens_for(engine, "connect")
    def _set_sqlite_pragma(dbapi_conn, _):
        cur = dbapi_conn.cursor()
        cur.execute("PRAGMA foreign_keys=ON")
        cur.close()

SessionLocal = sessionmaker(bind=engine, autocommit=False, autoflush=False)


def get_db():
    """Dependency-style DB session (used in Flask routes)."""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def init_db() -> None:
    """Create all tables (idempotent)."""
    # Import models so metadata is populated
    from models import Base  # noqa: F401

    if not _is_sqlite:
        # Ensure uuid-ossp / pgcrypto is available for gen_random_uuid
        with engine.connect() as conn:
            try:
                conn.execute(text('CREATE EXTENSION IF NOT EXISTS "pgcrypto"'))
                conn.commit()
            except Exception:
                conn.rollback()

    Base.metadata.create_all(bind=engine)
