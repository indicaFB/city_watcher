"""APScheduler integration for city_watcher v2."""
from __future__ import annotations

import logging

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.interval import IntervalTrigger
from sqlalchemy import select

from database import SessionLocal
from models import Session as SessionModel

logger = logging.getLogger(__name__)

scheduler = BackgroundScheduler(timezone="Europe/Paris")


def _run_session(session_id: int, city: str) -> None:
    """Run pipeline for a session (scheduled context, no SSE streaming)."""
    import json

    from pipeline import run_pipeline

    def emit(event_type: str, data) -> None:
        if isinstance(data, dict):
            data = json.dumps(data, ensure_ascii=False)
        logger.info("[scheduler][session=%d] %s: %s", session_id, event_type, data)

    run_pipeline(session_id, emit)


def sync_jobs() -> None:
    """Sync APScheduler jobs with active sessions in DB."""
    db = SessionLocal()
    try:
        sessions = db.execute(
            select(SessionModel).where(SessionModel.active == True)  # noqa: E712
        ).scalars().all()

        current_job_ids = {job.id for job in scheduler.get_jobs()}
        desired_job_ids = set()

        for session in sessions:
            job_id = f"session_{session.id}"
            desired_job_ids.add(job_id)
            interval = max(5, session.interval_minutes or 30)

            if job_id in current_job_ids:
                job = scheduler.get_job(job_id)
                # Reschedule if interval changed
                existing_interval = getattr(job.trigger, "interval", None)
                if existing_interval and existing_interval.total_seconds() != interval * 60:
                    scheduler.reschedule_job(
                        job_id,
                        trigger=IntervalTrigger(minutes=interval),
                    )
            else:
                scheduler.add_job(
                    _run_session,
                    trigger=IntervalTrigger(minutes=interval),
                    id=job_id,
                    args=[session.id, session.city],
                    replace_existing=True,
                )
                logger.info("Scheduled session %d (%s) every %d min", session.id, session.city, interval)

        # Remove jobs for deactivated/deleted sessions
        for job_id in current_job_ids - desired_job_ids:
            scheduler.remove_job(job_id)
            logger.info("Removed job %s", job_id)

    finally:
        db.close()


def start() -> None:
    scheduler.start()
    sync_jobs()
    logger.info("Scheduler started.")


def stop() -> None:
    if scheduler.running:
        scheduler.shutdown(wait=False)
