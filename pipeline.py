"""Pipeline orchestration for city_watcher v2: collect → score → save → SSE events."""
from __future__ import annotations

import logging
import threading
import uuid
from datetime import datetime, timedelta, timezone
from typing import Callable, Generator

from sqlalchemy import select

from collector import RSSCollector
from database import SessionLocal
from models import Alert, SeenId
from models import Session as SessionModel
from scorer import WEIGHTS, score_batch

logger = logging.getLogger(__name__)

SCORE_THRESHOLD = 0.30
BATCH_SIZE = 5

# In-memory run state: {session_id: {status, thread, stop_event, stats}}
_run_states: dict[int, dict] = {}
_states_lock = threading.Lock()


def get_run_status(session_id: int) -> str:
    with _states_lock:
        state = _run_states.get(session_id)
        if not state:
            return "idle"
        return state.get("status", "idle")


def stop_run(session_id: int) -> bool:
    """Signal a running pipeline to stop. Returns True if a run was active."""
    with _states_lock:
        state = _run_states.get(session_id)
        if state and state.get("status") == "running":
            state["stop_event"].set()
            return True
        return False


def _set_status(session_id: int, status: str) -> None:
    with _states_lock:
        if session_id in _run_states:
            _run_states[session_id]["status"] = status


def run_pipeline(
    session_id: int,
    emit: Callable[[str, str], None],
    stop_event: threading.Event | None = None,
) -> None:
    """Execute the full pipeline and emit SSE events via `emit(event_type, data)`."""
    if stop_event is None:
        stop_event = threading.Event()

    with _states_lock:
        _run_states[session_id] = {
            "status": "running",
            "stop_event": stop_event,
        }

    db = SessionLocal()
    try:
        session = db.get(SessionModel, session_id)
        if not session:
            emit("error", f"Session {session_id} not found")
            return

        emit("log", f"Démarrage de la collecte pour {session.city}…")

        # Load seen UIDs
        seen_uids: set[str] = set(
            db.execute(
                select(SeenId.uid).where(SeenId.session_id == session_id)
            ).scalars().all()
        )

        feeds = session.rss_feeds or []
        keywords = session.keywords or []
        collector = RSSCollector(feeds, keywords, seen_uids)

        raw_items: list[dict] = []
        emit("log", f"Collecte de {len(feeds)} feed(s) RSS…")

        for item in collector.collect():
            if stop_event.is_set():
                emit("log", "Collecte interrompue.")
                break
            raw_items.append(item)

        emit("progress", f"collected:{len(raw_items)}")

        # Exclure les articles de plus de 48h
        cutoff = datetime.now(timezone.utc) - timedelta(hours=48)
        before = len(raw_items)
        raw_items = [
            it for it in raw_items
            if it.get("published_at") is None or it["published_at"] >= cutoff
        ]
        skipped = before - len(raw_items)
        if skipped:
            emit("log", f"{skipped} article(s) ignoré(s) (> 48h).")

        emit("log", f"{len(raw_items)} article(s) nouveaux à scorer.")

        if not raw_items:
            emit("done", "Aucun nouvel article.")
            _set_status(session_id, "done")
            return

        # Save new seen UIDs immediately
        for item in raw_items:
            db.merge(SeenId(session_id=session_id, uid=item["uid"]))
        db.commit()

        # Score in batches
        emit("log", f"Scoring 5D (batch={BATCH_SIZE})…")
        scored_count = 0
        saved_count = 0

        for i in range(0, len(raw_items), BATCH_SIZE):
            if stop_event.is_set():
                emit("log", "Scoring interrompu.")
                break
            batch = raw_items[i : i + BATCH_SIZE]
            scores = score_batch(batch, BATCH_SIZE)

            for item, score in zip(batch, scores):
                scored_count += 1
                criticite = score.get("criticite", 0.0)
                if criticite < SCORE_THRESHOLD:
                    continue

                alert_id = str(uuid.uuid4())
                pub = item.get("published_at")
                alert = Alert(
                    id=alert_id,
                    session_id=session_id,
                    title=item["title"],
                    url=item.get("url"),
                    source_name=item.get("source_name"),
                    published_at=pub,
                    text=item.get("text"),
                    category=score.get("category", "autre"),
                    criticite=criticite,
                    scores_5d=score.get("scores_5d"),
                    summary=score.get("summary"),
                    justification=score.get("justification"),
                    scored_by=score.get("scored_by", "claude"),
                )
                db.add(alert)
                db.commit()
                saved_count += 1
                # Build dict without re-querying (avoids NullPool/SQLite issues)
                emit("alert", {
                    "id": alert_id,
                    "session_id": session_id,
                    "title": item["title"],
                    "url": item.get("url"),
                    "source_name": item.get("source_name"),
                    "published_at": pub.isoformat() if pub else None,
                    "text": item.get("text"),
                    "category": score.get("category", "autre"),
                    "criticite": criticite,
                    "scores_5d": score.get("scores_5d") or {},
                    "summary": score.get("summary"),
                    "justification": score.get("justification"),
                    "scored_by": score.get("scored_by", "claude"),
                    "created_at": None,
                })

            emit("progress", f"scored:{scored_count}/{len(raw_items)}")

        emit("progress", f"saved:{saved_count}")
        emit("log", f"Terminé : {scored_count} scorés, {saved_count} alertes sauvegardées.")
        emit("done", f"{saved_count}")
        _set_status(session_id, "done")

    except Exception as exc:
        logger.exception("Pipeline error for session %d", session_id)
        emit("error", str(exc))
        _set_status(session_id, "error")
    finally:
        db.close()


def run_pipeline_background(session_id: int, emit: Callable[[str, str], None]) -> None:
    """Launch pipeline in a background thread."""
    stop_event = threading.Event()
    with _states_lock:
        _run_states[session_id] = {
            "status": "running",
            "stop_event": stop_event,
        }

    def _target():
        run_pipeline(session_id, emit, stop_event)

    t = threading.Thread(target=_target, daemon=True)
    with _states_lock:
        _run_states[session_id]["thread"] = t
    t.start()


def rescore_alerts(
    session_id: int,
    alert_ids: list[str],
    emit: Callable[[str, str], None],
    stop_event: threading.Event,
) -> None:
    """Rescore specific alerts and emit SSE events."""
    db = SessionLocal()
    try:
        alerts = [db.get(Alert, str(aid)) for aid in alert_ids]
        alerts = [a for a in alerts if a and a.session_id == session_id]

        emit("log", f"Rescoring {len(alerts)} alerte(s)…")
        items = [{"title": a.title, "text": a.text or ""} for a in alerts]
        scores = score_batch(items, BATCH_SIZE)

        for alert, score in zip(alerts, scores):
            if stop_event.is_set():
                emit("log", "Rescore interrompu.")
                break
            alert.scores_5d = score.get("scores_5d")
            alert.criticite = score.get("criticite", 0.0)
            alert.summary = score.get("summary")
            alert.category = score.get("category", "autre")
            alert.justification = score.get("justification")
            alert.scored_by = score.get("scored_by", "claude")
            db.commit()
            db.refresh(alert)
            emit("alert", alert.to_dict())

        emit("done", str(len(alerts)))
    except Exception as exc:
        logger.exception("Rescore error")
        emit("error", str(exc))
    finally:
        db.close()
