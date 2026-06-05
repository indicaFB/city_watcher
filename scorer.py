"""Claude 5D scorer for city_watcher v2."""
from __future__ import annotations

import json
import logging
import re
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any

import anthropic

logger = logging.getLogger(__name__)

WEIGHTS = {
    "urgence": 0.30,
    "politique": 0.25,
    "financier": 0.20,
    "citoyen": 0.15,
    "juridique": 0.10,
}

CATEGORIES = "urbanisme|culture|politique|sécurité|économie|transport|environnement|sport|autre"

SYSTEM_PROMPT = """Tu es un assistant expert en veille pour les collectivités locales françaises.
Tu analyses des articles de presse et tu retournes UNIQUEMENT du JSON valide, sans backticks ni texte autour."""

USER_PROMPT_TEMPLATE = """Analyse cet article de presse pour une collectivité locale française.

Titre: {title}
Texte: {text}

Retourne UNIQUEMENT ce JSON (sans markdown, sans backticks):
{{"scores_5d": {{"urgence": 0.0-1.0, "politique": 0.0-1.0, "financier": 0.0-1.0, "citoyen": 0.0-1.0, "juridique": 0.0-1.0}}, "summary": "résumé en 1-2 phrases", "category": "{categories}", "justification": "1 phrase sur le pilier dominant"}}

Critères:
- urgence (0.30): action rapide requise par la mairie?
- politique (0.25): impact sur les politiques publiques locales?
- financier (0.20): implications budgétaires pour la commune?
- citoyen (0.15): impact sur la vie quotidienne des habitants?
- juridique (0.10): obligations légales pour la commune?"""


def _strip_markdown(text: str) -> str:
    """Remove markdown code fences and surrounding whitespace."""
    text = text.strip()
    text = re.sub(r"^```[a-z]*\n?", "", text)
    text = re.sub(r"\n?```$", "", text)
    return text.strip()


def _compute_criticite(scores: dict) -> float:
    total = sum(WEIGHTS.get(k, 0) * v for k, v in scores.items())
    return round(min(1.0, max(0.0, total)), 4)


def _fallback_result() -> dict:
    scores = {k: 0.5 for k in WEIGHTS}
    return {
        "scores_5d": scores,
        "criticite": _compute_criticite(scores),
        "summary": "",
        "category": "autre",
        "justification": "",
        "scored_by": "fallback",
    }


def _score_one(client: anthropic.Anthropic, item: dict) -> dict:
    title = item.get("title", "")
    text = (item.get("text", "") or "")[:2000]
    prompt = USER_PROMPT_TEMPLATE.format(
        title=title, text=text, categories=CATEGORIES
    )
    try:
        message = client.messages.create(
            model="claude-haiku-4-5",
            max_tokens=512,
            system=SYSTEM_PROMPT,
            messages=[{"role": "user", "content": prompt}],
        )
        raw = message.content[0].text
        cleaned = _strip_markdown(raw)
        data = json.loads(cleaned)
        scores = data.get("scores_5d", {})
        # Ensure all keys present and clamped
        for k in WEIGHTS:
            scores[k] = float(min(1.0, max(0.0, scores.get(k, 0.5))))
        return {
            "scores_5d": scores,
            "criticite": _compute_criticite(scores),
            "summary": str(data.get("summary", "")),
            "category": str(data.get("category", "autre")),
            "justification": str(data.get("justification", "")),
            "scored_by": "claude",
        }
    except Exception as exc:
        logger.warning("Scoring error for '%s': %s", title[:60], exc)
        return _fallback_result()


def score_batch(items: list[dict], batch_size: int = 5) -> list[dict]:
    """Score a list of items in parallel batches. Returns list of score dicts."""
    if not items:
        return []

    client = anthropic.Anthropic()
    results: dict[int, dict] = {}

    with ThreadPoolExecutor(max_workers=batch_size) as executor:
        futures = {executor.submit(_score_one, client, item): idx for idx, item in enumerate(items)}
        for future in as_completed(futures):
            idx = futures[future]
            try:
                results[idx] = future.result()
            except Exception as exc:
                logger.error("Unexpected scoring error at index %d: %s", idx, exc)
                results[idx] = _fallback_result()

    return [results[i] for i in range(len(items))]
