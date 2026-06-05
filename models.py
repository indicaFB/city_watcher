"""SQLAlchemy models for city_watcher v2.

Uses portable types (JSON, String) that work with both SQLite (dev) and PostgreSQL (prod).
On PostgreSQL the JSON columns store as JSONB transparently via the dialect.
"""
from __future__ import annotations

import uuid
from datetime import datetime, timezone

from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    Float,
    ForeignKey,
    Integer,
    JSON,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import DeclarativeBase, relationship


class Base(DeclarativeBase):
    pass


def _now() -> datetime:
    return datetime.now(timezone.utc)


class Session(Base):
    __tablename__ = "sessions"

    id = Column(Integer, primary_key=True, autoincrement=True)
    name = Column(String(100), unique=True, nullable=False)
    city = Column(String(200), nullable=False)
    dept_code = Column(String(10), nullable=True)
    keywords = Column(JSON, nullable=True, default=list)   # list[str]
    rss_feeds = Column(JSON, nullable=True, default=list)  # list[{name, url}]
    interval_minutes = Column(Integer, default=30)
    active = Column(Boolean, default=True)
    created_at = Column(DateTime(timezone=True), default=_now)

    alerts = relationship("Alert", back_populates="session", cascade="all, delete-orphan")
    seen_ids = relationship("SeenId", back_populates="session", cascade="all, delete-orphan")

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "name": self.name,
            "city": self.city,
            "dept_code": self.dept_code,
            "keywords": self.keywords or [],
            "rss_feeds": self.rss_feeds or [],
            "interval_minutes": self.interval_minutes,
            "active": self.active,
            "created_at": self.created_at.isoformat() if self.created_at else None,
        }


class Alert(Base):
    __tablename__ = "alerts"

    id = Column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))
    session_id = Column(Integer, ForeignKey("sessions.id", ondelete="CASCADE"), nullable=False)
    title = Column(Text, nullable=False)
    url = Column(Text, nullable=True)
    source_name = Column(Text, nullable=True)
    published_at = Column(DateTime(timezone=True), nullable=True)
    text = Column(Text, nullable=True)
    category = Column(String(50), nullable=True)
    criticite = Column(Float, nullable=True)
    scores_5d = Column(JSON, nullable=True)  # {urgence, politique, financier, citoyen, juridique}
    summary = Column(Text, nullable=True)
    justification = Column(Text, nullable=True)
    scored_by = Column(String(20), nullable=True)  # 'claude' | 'fallback'
    created_at = Column(DateTime(timezone=True), default=_now)

    session = relationship("Session", back_populates="alerts")

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "session_id": self.session_id,
            "title": self.title,
            "url": self.url,
            "source_name": self.source_name,
            "published_at": self.published_at.isoformat() if self.published_at else None,
            "text": self.text,
            "category": self.category,
            "criticite": self.criticite,
            "scores_5d": self.scores_5d or {},
            "summary": self.summary,
            "justification": self.justification,
            "scored_by": self.scored_by,
            "created_at": self.created_at.isoformat() if self.created_at else None,
        }


class SeenId(Base):
    __tablename__ = "seen_ids"
    __table_args__ = (UniqueConstraint("session_id", "uid"),)

    session_id = Column(Integer, ForeignKey("sessions.id", ondelete="CASCADE"), primary_key=True)
    uid = Column(String(64), primary_key=True)

    session = relationship("Session", back_populates="seen_ids")
