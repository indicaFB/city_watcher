"""Flask app for city_watcher v2 — all routes + SSE."""
from __future__ import annotations

import json
import logging
import os
import queue
import threading
import uuid
from pathlib import Path

import requests as http_requests
from dotenv import load_dotenv
from flask import Flask, Response, jsonify, request, send_file, stream_with_context
from sqlalchemy import select

# Load .env from this dir, then parent dir as fallback (shares creds with v1)
load_dotenv(Path(__file__).parent / ".env")
load_dotenv(Path(__file__).parent.parent / ".env")

from collector import check_feed_url
from database import SessionLocal, init_db
from models import Alert, SeenId
from models import Session as SessionModel
from pipeline import (
    get_run_status,
    rescore_alerts,
    run_pipeline_background,
    stop_run,
    _run_states,
    _states_lock,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)

app = Flask(__name__)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _json_ok(data, status: int = 200):
    return jsonify(data), status


def _json_err(msg: str, status: int = 400):
    return jsonify({"error": msg}), status


def _build_google_news_feeds(city: str, dept_code: str | None) -> list[dict]:
    base = "https://news.google.com/rss/search?hl=fr&gl=FR&ceid=FR:fr&q="
    feeds = [
        {"name": f"Google News — {city}", "url": f"{base}{http_requests.utils.quote(city)}"},
        {"name": f"Google News — {city} mairie", "url": f"{base}{http_requests.utils.quote(city + ' mairie')}"},
    ]
    if dept_code:
        feeds.append({
            "name": f"Google News — {city} département {dept_code}",
            "url": f"{base}{http_requests.utils.quote(city + ' département ' + dept_code)}",
        })
    return feeds


# ---------------------------------------------------------------------------
# Sessions
# ---------------------------------------------------------------------------

@app.get("/api/sessions")
def list_sessions():
    db = SessionLocal()
    try:
        sessions = db.execute(select(SessionModel).order_by(SessionModel.id)).scalars().all()
        return _json_ok([s.to_dict() for s in sessions])
    finally:
        db.close()


@app.post("/api/sessions")
def create_session():
    data = request.get_json(force=True) or {}
    name = str(data.get("name", "")).strip()
    city = str(data.get("city", "")).strip()
    if not name or not city:
        return _json_err("name and city are required")

    db = SessionLocal()
    try:
        existing = db.execute(select(SessionModel).where(SessionModel.name == name)).scalar_one_or_none()
        if existing:
            return _json_err(f"Session '{name}' already exists", 409)

        dept_code = str(data.get("dept_code", "") or "").strip() or None
        keywords = data.get("keywords") or []
        rss_feeds = data.get("rss_feeds") or _build_google_news_feeds(city, dept_code)
        interval = int(data.get("interval_minutes", 30))

        session = SessionModel(
            name=name,
            city=city,
            dept_code=dept_code,
            keywords=keywords,
            rss_feeds=rss_feeds,
            interval_minutes=interval,
            active=True,
        )
        db.add(session)
        db.commit()
        # Build response dict from known values; avoid any post-commit ORM reload
        result = {
            "id": session.id,
            "name": name, "city": city, "dept_code": dept_code,
            "keywords": keywords, "rss_feeds": rss_feeds,
            "interval_minutes": interval, "active": True, "created_at": None,
        }

        # Sync scheduler
        try:
            from scheduler import sync_jobs
            sync_jobs()
        except Exception:
            pass

        return _json_ok(result, 201)
    finally:
        db.close()


@app.get("/api/sessions/<int:sid>")
def get_session(sid: int):
    db = SessionLocal()
    try:
        session = db.get(SessionModel, sid)
        if not session:
            return _json_err("Session not found", 404)
        return _json_ok(session.to_dict())
    finally:
        db.close()


@app.patch("/api/sessions/<int:sid>")
def update_session(sid: int):
    data = request.get_json(force=True) or {}
    db = SessionLocal()
    try:
        session = db.get(SessionModel, sid)
        if not session:
            return _json_err("Session not found", 404)

        for field in ("city", "dept_code", "keywords", "rss_feeds", "interval_minutes", "active"):
            if field in data:
                setattr(session, field, data[field])

        result = session.to_dict()
        db.commit()

        try:
            from scheduler import sync_jobs
            sync_jobs()
        except Exception:
            pass

        return _json_ok(result)
    finally:
        db.close()


@app.delete("/api/sessions/<int:sid>")
def delete_session(sid: int):
    db = SessionLocal()
    try:
        session = db.get(SessionModel, sid)
        if not session:
            return _json_err("Session not found", 404)
        db.delete(session)
        db.commit()

        try:
            from scheduler import sync_jobs
            sync_jobs()
        except Exception:
            pass

        return _json_ok({"deleted": sid})
    finally:
        db.close()


# ---------------------------------------------------------------------------
# Utilities
# ---------------------------------------------------------------------------

@app.get("/api/lookup/city")
def lookup_city():
    postal = request.args.get("postal", "").strip()
    if not postal:
        return _json_err("postal parameter required")
    try:
        resp = http_requests.get(
            "https://geo.api.gouv.fr/communes",
            params={"codePostal": postal, "fields": "nom,codesPostaux,codeDepartement,codeRegion", "limit": 10},
            timeout=10,
        )
        return _json_ok(resp.json())
    except Exception as exc:
        return _json_err(str(exc), 502)


@app.get("/api/feeds/check")
def check_feed():
    url = request.args.get("url", "").strip()
    if not url:
        return _json_err("url parameter required")
    return _json_ok(check_feed_url(url))


@app.get("/api/suggest/feeds")
def suggest_feeds():
    city = request.args.get("city", "").strip()
    dept = request.args.get("dept", "").strip() or None
    if not city:
        return _json_err("city parameter required")
    feeds = _build_google_news_feeds(city, dept)
    return _json_ok(feeds)


# ---------------------------------------------------------------------------
# Run / pipeline
# ---------------------------------------------------------------------------

@app.post("/api/sessions/<int:sid>/run")
def trigger_run(sid: int):
    db = SessionLocal()
    try:
        session = db.get(SessionModel, sid)
        if not session:
            return _json_err("Session not found", 404)
    finally:
        db.close()

    current = get_run_status(sid)
    if current == "running":
        return _json_err("Already running", 409)

    # Queue-based SSE: background thread pushes events, stream endpoint reads them
    # For POST trigger without streaming: just start background pipeline
    q: queue.Queue = queue.Queue()

    def emit(event_type: str, data):
        if isinstance(data, dict):
            data = json.dumps(data, ensure_ascii=False)
        q.put((event_type, data))

    run_pipeline_background(sid, emit)
    return _json_ok({"status": "started"})


@app.get("/api/sessions/<int:sid>/run/stream")
def stream_run(sid: int):
    """SSE stream for a pipeline run. Launches pipeline inline."""
    db = SessionLocal()
    try:
        session = db.get(SessionModel, sid)
        if not session:
            return _json_err("Session not found", 404)
        sid_int = session.id
    finally:
        db.close()

    current = get_run_status(sid_int)
    if current == "running":
        return _json_err("Already running", 409)

    q: queue.Queue = queue.Queue()
    stop_event = threading.Event()

    def emit(event_type: str, data):
        if isinstance(data, dict):
            data = json.dumps(data, ensure_ascii=False)
        q.put((event_type, str(data)))

    with _states_lock:
        _run_states[sid_int] = {"status": "running", "stop_event": stop_event}

    from pipeline import run_pipeline

    def _pipeline_thread():
        run_pipeline(sid_int, emit, stop_event)
        q.put(None)  # sentinel

    t = threading.Thread(target=_pipeline_thread, daemon=True)
    with _states_lock:
        _run_states[sid_int]["thread"] = t
    t.start()

    def generate():
        while True:
            msg = q.get()
            if msg is None:
                yield "event: end\ndata: done\n\n"
                break
            event_type, data = msg
            yield f"event: {event_type}\ndata: {data}\n\n"

    return Response(
        stream_with_context(generate()),
        content_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )


@app.get("/api/sessions/<int:sid>/run/status")
def run_status(sid: int):
    return _json_ok({"status": get_run_status(sid)})


@app.delete("/api/sessions/<int:sid>/run")
def cancel_run(sid: int):
    stopped = stop_run(sid)
    return _json_ok({"stopped": stopped})


# ---------------------------------------------------------------------------
# Alerts
# ---------------------------------------------------------------------------

@app.get("/api/sessions/<int:sid>/alerts")
def list_alerts(sid: int):
    db = SessionLocal()
    try:
        alerts = db.execute(
            select(Alert)
            .where(Alert.session_id == sid)
            .order_by(Alert.criticite.desc(), Alert.created_at.desc())
        ).scalars().all()
        return _json_ok([a.to_dict() for a in alerts])
    finally:
        db.close()


@app.delete("/api/sessions/<int:sid>/alerts/<aid>")
def delete_alert(sid: int, aid: str):
    db = SessionLocal()
    try:
        alert = db.get(Alert, uuid.UUID(aid))
        if not alert or alert.session_id != sid:
            return _json_err("Alert not found", 404)
        db.delete(alert)
        db.commit()
        return _json_ok({"deleted": aid})
    finally:
        db.close()


# Rescore stop events per session
_rescore_stops: dict[int, threading.Event] = {}
_rescore_lock = threading.Lock()


@app.post("/api/sessions/<int:sid>/alerts/rescore")
def start_rescore(sid: int):
    data = request.get_json(force=True) or {}
    alert_ids: list[str] = data.get("ids", [])
    if not alert_ids:
        return _json_err("ids required")

    stop_event = threading.Event()
    with _rescore_lock:
        _rescore_stops[sid] = stop_event

    q: queue.Queue = queue.Queue()

    def emit(event_type: str, data):
        if isinstance(data, dict):
            data = json.dumps(data, ensure_ascii=False)
        q.put((event_type, str(data)))

    def _rescore_thread():
        rescore_alerts(sid, alert_ids, emit, stop_event)
        q.put(None)

    t = threading.Thread(target=_rescore_thread, daemon=True)
    t.start()

    def generate():
        while True:
            msg = q.get()
            if msg is None:
                yield "event: end\ndata: done\n\n"
                break
            event_type, data = msg
            yield f"event: {event_type}\ndata: {data}\n\n"

    return Response(
        stream_with_context(generate()),
        content_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.delete("/api/sessions/<int:sid>/alerts/rescore")
def stop_rescore(sid: int):
    with _rescore_lock:
        ev = _rescore_stops.get(sid)
    if ev:
        ev.set()
        return _json_ok({"stopped": True})
    return _json_ok({"stopped": False})


# ---------------------------------------------------------------------------
# Frontend
# ---------------------------------------------------------------------------

@app.get("/")
def index():
    return send_file(Path(__file__).parent / "index.html")


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    init_db()
    try:
        from scheduler import start as scheduler_start
        scheduler_start()
    except Exception as exc:
        logger.warning("Scheduler not started: %s", exc)

    port = int(os.getenv("PORT", 8080))
    app.run(host="0.0.0.0", port=port, debug=False, use_reloader=False)
