# CLAUDE.md — city_watcher v2

## Commandes essentielles

```bash
# Environnement (Python 3.9 système — ne pas upgrader)
cd city_watcher/v2
.venv/bin/python app.py          # → http://localhost:8080

# load_dotenv cherche .env dans v2/ puis dans le répertoire parent (v1 legacy)
# Ne pas lancer depuis un autre répertoire
```

## Architecture du pipeline

```
Session (PostgreSQL)
  city + keywords + rss_feeds + interval_minutes
        │
        ▼
RSSCollector (collector.py)
  feedparser — Google News RSS uniquement
  pré-filtre : au moins 1 mot-clé dans titre+texte
  déduplication : SHA-256 de l'URL → seen_ids (PostgreSQL)
        │
        ▼
Filtre 48h : articles publiés > 48h ignorés
        │
        ▼
Scorer Claude (scorer.py)
  modèle : claude-haiku-4-5
  batch de 5, ThreadPoolExecutor
  fallback si erreur : scores à 0.5, scored_by="fallback"
        │
        ▼
PostgreSQL → table alerts
```

## Scoring 5D

`scorer.py` — poids :

| Pilier | Poids | Question |
|---|---|---|
| urgence | 0.30 | Action rapide requise ? |
| politique | 0.25 | Impact politiques publiques ? |
| financier | 0.20 | Implications budgétaires ? |
| citoyen | 0.15 | Impact vie quotidienne ? |
| juridique | 0.10 | Obligations légales ? |

`criticite` = somme pondérée. Seuil de sauvegarde : `>= 0.30`.

## Modèle de données (SQLAlchemy — `models.py`)

- `Session` : id, name, city, dept_code, keywords (JSON), rss_feeds (JSON), interval_minutes, active
- `Alert` : id (UUID string), session_id, title, url, source_name, published_at, text, category, criticite, scores_5d (JSON), summary, justification, scored_by
- `SeenId` : session_id + uid (PK composite) — déduplication

**SQLite en dev** (NullPool + chemin absolu `Path(__file__).parent / "local.db"`).  
**PostgreSQL en prod** via `DATABASE_URL` (Railway).  
Pas de `ARRAY` ni `JSONB` : types portables `JSON` + `String(36)` pour UUID.  
Ne jamais appeler `db.refresh()` après commit — utiliser `db.flush()` + dict manuel.

## Sources RSS

Google News uniquement. 3 feeds pré-remplis à la création de session :

```
https://news.google.com/rss/search?q=<ville>&hl=fr&gl=FR&ceid=FR:fr
https://news.google.com/rss/search?q=<ville>+mairie&hl=fr&gl=FR&ceid=FR:fr
https://news.google.com/rss/search?q=<ville>+département+<dept>&hl=fr&gl=FR&ceid=FR:fr
```

## API (`app.py`)

| Route | Description |
|---|---|
| `GET/POST /api/sessions` | liste / création |
| `GET/PATCH/DELETE /api/sessions/<id>` | détail / mise à jour / suppression |
| `GET /api/lookup/city?postal=60500` | proxy geo.api.gouv.fr |
| `GET /api/suggest/feeds?city=<v>&dept=<d>` | suggestions Google News |
| `GET /api/feeds/check?url=<u>` | vérifie une URL RSS live |
| `POST /api/sessions/<id>/run` | lance collecte (SSE via stream) |
| `GET /api/sessions/<id>/run/stream` | SSE : `log\|progress\|alert\|done\|error` |
| `GET /api/sessions/<id>/run/status` | statut : idle\|running\|done\|error |
| `GET /api/sessions/<id>/alerts` | alertes triées criticité desc |
| `DELETE /api/sessions/<id>/alerts/<aid>` | supprime une alerte |
| `POST /api/sessions/<id>/alerts/rescore` | rescore SSE (body: `{ids:[...]}`) |
| `DELETE /api/sessions/<id>/alerts/rescore` | annule rescore en cours |

## Scheduler (`scheduler.py`)

APScheduler `BackgroundScheduler` — 1 job par session active, relancé toutes les `interval_minutes`.  
`sync_jobs()` appelé après chaque création/modification de session.

## Frontend (`index.html`)

Vanilla JS, Material Design dark, 4 onglets :

1. **Sessions** — liste avec dernier run (localStorage) + countdown prochain run + bouton ⏸ pause. Clic sur carte → navigue vers Config.
2. **Configuration** — titre = nom de session, bouton ▶ Exécuter en haut (navigue vers Exécuter + lance automatiquement).
3. **Exécuter** — stats SSE temps réel, bouton ■ Arrêter, bouton 📊 Voir Résultats (apparaît après run terminé).
4. **Résultats** — grille alertes, scores 5D en ligne (URG/POL/FIN/CIT/JUR colorés), filtres catégorie/source, tri ⬇ Criticité / 🕐 Date, rescore.

`last_run_at` stocké dans `localStorage` (clé `cw_last_run_<session_id>`).

## Variables d'environnement (`.env`)

| Variable | Obligatoire |
|---|---|
| `ANTHROPIC_API_KEY` | Oui |
| `DATABASE_URL` | Non (SQLite local par défaut) |
| `PORT` | Non (8080 par défaut) |

## Déploiement Railway

- `Procfile` : `web: python app.py`
- Root directory : `city_watcher/v2`
- Ajouter PostgreSQL plugin → `DATABASE_URL` injectée automatiquement
- Variable : `ANTHROPIC_API_KEY`

## GitHub

[github.com/indicaFB/city_watcher](https://github.com/indicaFB/city_watcher)
