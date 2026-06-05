"""RSS collector for city_watcher v2."""
from __future__ import annotations

import hashlib
import logging
from datetime import datetime, timezone
from typing import Generator

import feedparser
import requests

logger = logging.getLogger(__name__)

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (compatible; CityWatcher/2.0; +https://github.com/indica)"
    )
}
FETCH_TIMEOUT = 15


def _hash_uid(url: str) -> str:
    return hashlib.sha256(url.encode()).hexdigest()[:64]


def _parse_dt(entry) -> datetime | None:
    for attr in ("published_parsed", "updated_parsed"):
        val = getattr(entry, attr, None)
        if val:
            try:
                import time as _time
                ts = _time.mktime(val)
                return datetime.fromtimestamp(ts, tz=timezone.utc)
            except Exception:
                pass
    return None


def _entry_text(entry) -> str:
    parts = []
    if hasattr(entry, "summary"):
        parts.append(entry.summary)
    if hasattr(entry, "content"):
        for c in entry.content:
            parts.append(c.get("value", ""))
    return " ".join(parts).strip()


def fetch_feed(url: str) -> list[dict]:
    """Fetch a single RSS feed and return raw items."""
    try:
        resp = requests.get(url, headers=HEADERS, timeout=FETCH_TIMEOUT)
        resp.raise_for_status()
        feed = feedparser.parse(resp.content)
    except Exception as exc:
        logger.warning("Feed fetch error %s: %s", url, exc)
        return []

    items = []
    feed_title = getattr(feed.feed, "title", url)
    for entry in feed.entries:
        link = getattr(entry, "link", "") or ""
        title = getattr(entry, "title", "") or ""
        uid = _hash_uid(link or title)
        items.append(
            {
                "uid": uid,
                "title": title,
                "url": link,
                "source_name": feed_title,
                "published_at": _parse_dt(entry),
                "text": _entry_text(entry),
            }
        )
    return items


def prefilter(item: dict, keywords: list[str]) -> bool:
    """Return True if at least one keyword appears in title or text."""
    if not keywords:
        return True
    haystack = (item.get("title", "") + " " + item.get("text", "")).lower()
    return any(kw.lower() in haystack for kw in keywords)


class RSSCollector:
    def __init__(self, feeds: list[dict], keywords: list[str], seen_uids: set[str]):
        self.feeds = feeds  # list of {name, url}
        self.keywords = keywords
        self.seen_uids = seen_uids

    def collect(self) -> Generator[dict, None, None]:
        """Yield new items not yet seen and matching keyword filter."""
        for feed in self.feeds:
            url = feed.get("url", "")
            if not url:
                continue
            items = fetch_feed(url)
            for item in items:
                uid = item["uid"]
                if uid in self.seen_uids:
                    continue
                if not prefilter(item, self.keywords):
                    continue
                self.seen_uids.add(uid)
                yield item


def check_feed_url(url: str) -> dict:
    """Verify a feed URL is reachable and parseable. Returns {ok, count, title}."""
    try:
        resp = requests.get(url, headers=HEADERS, timeout=FETCH_TIMEOUT)
        resp.raise_for_status()
        feed = feedparser.parse(resp.content)
        title = getattr(feed.feed, "title", url)
        return {"ok": True, "count": len(feed.entries), "title": title}
    except Exception as exc:
        return {"ok": False, "count": 0, "title": str(exc)}
