# RL Coach Agent : analyse de matchs Rocket League avec un agent RAG

Projet personnel. Les statistiques de mes matchs Rocket League sont stockées dans PostgreSQL ; un agent Gemini (pydantic-ai) rédige un diagnostic à partir de ces statistiques et d'un référentiel de joueurs professionnels. Le prompt demande à l'agent de s'appuyer sur ces données.

![Interface](assets/Dashboard1.png)

![Suite du diagnostic](assets/Dashboard2.png)

[Démo vidéo](https://www.youtube.com/watch?v=XF85Hh900gc)

## Fonctionnement

```
Fichier .replay
   │  src/tools/replay_watcher.py (watchdog) : envoi à l'API Ballchasing
   ▼
Statistiques du match (JSON Ballchasing), tous les joueurs de la partie
   │
   ▼
PostgreSQL : table player_stats ──► agent Gemini 2.5 Flash ──► diagnostic
                                        ▲
                       référentiel pro : data/benchmarks/{2v2,3v3}
```

- **Ingestion** : le script de surveillance détecte chaque nouveau fichier `.replay`, l'envoie à Ballchasing, attend l'analyse puis enregistre les statistiques de tous les joueurs de la partie dans la table `player_stats`.
- **Agent** (`src/agents/coach_logic.py`) : deux outils, `get_last_match_metrics` (dernier match en base, filtré par mode) et `get_comparison_data` (référentiel pro du mode). Le prompt système demande de ne s'appuyer que sur ces données, d'écrire « Data unavailable » quand une métrique manque, et de répondre avec un tableau comparatif, 3 points clés au maximum et 2 exercices de Freeplay.
- **Score de similarité** : `get_comparison_data` peut calculer, si l'agent lui transmet les statistiques du joueur, les 3 joueurs pros les plus proches (distance entre les deux profils sur 12 métriques réparties en trois axes, chaque écart étant divisé par la moyenne du groupe). Ce score n'est pas affiché dans l'interface.
- **Interface** (Reflex) : choix du mode et du joueur, liste des replays récents, diagnostic, graphique radar et courbe de tendance.

## Référentiel pro

`data/benchmarks/{2v2,3v3}/pro_reference_data.json`, généré par `src/tools/fetch_pro_benchmarks.py` à partir de groupes de replays professionnels sur Ballchasing (moyennes par match et par joueur), le 6 mars 2026.

| Mode | Source | Joueurs |
|---|---|---|
| 2v2 | 5 groupes de matchs | 106 |
| 3v3 | groupe « Boston Major » | 39 |

Pour le régénérer : renseigner `PRO_2V2_IDS` / `PRO_3V3_IDS` dans `.env`, puis `uv run src/tools/fetch_pro_benchmarks.py --mode 2v2` (ou `3v3`).

## Stack

Python 3.12, pydantic-ai et Gemini 2.5 Flash, Reflex (graphiques Recharts), PostgreSQL 16 dans Docker (psycopg2), API Ballchasing, watchdog, uv.

## Installation

Prérequis : Docker, Python 3.12+, uv, une clé API Gemini, une clé API Ballchasing, Rocket League (dossier des replays).

1. Copier `.env.example` en `.env` et renseigner `GEMINI_API_KEY`, `BALLCHASING_API_KEY`, `PLAYER_NAME` (pseudo en jeu) et `REPLAY_DIR`.
2. `docker compose up -d` (base PostgreSQL sur le port 5432).
3. `uv run python src/database/init_db.py` (crée la table `player_stats`).
4. `uv run python src/tools/replay_watcher.py` (dans un terminal, à laisser ouvert).
5. `uv run reflex run` (dans un autre terminal), puis ouvrir http://localhost:3000.

## Limites

- Dans l'interface, la colonne « Pro Avg » et le radar sont calculés à partir des autres joueurs des parties enregistrées en base (même file de jeu), et non du référentiel pro ; la ligne « Pro Avg » de la courbe est une valeur fixe.
- Au-delà de 20 matchs enregistrés, la courbe « Last 10 Matches » n'affiche plus les 10 derniers.
- Le référentiel pro est une photographie du 6 mars 2026, sans mise à jour automatique.
- L'analyse dépend de deux services externes : Ballchasing et Gemini.
- Pensé pour un seul joueur (`PLAYER_NAME`). Pas de tests automatisés.

## Auteur

Pierre-Olivier Binet, Master Data Analytics (Ingémédia, Université de Toulon).
Ancien joueur professionnel de Rocket League (2x champion de France).
[LinkedIn](https://www.linkedin.com/in/pierre-olivier-binet/) · [Portfolio](https://portfolio-pierreolivier-binet.netlify.app)
