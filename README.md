# DurableFlow

DurableFlow est un projet de moteur de workflows Python conçu pour reprendre l’exécution après la panne d’un worker. PostgreSQL conserve l’état des tâches et les résultats. FastAPI permet de lancer un workflow et d’en consulter la progression.

## Démarrage local · v0.1, étape 2

Cette étape permet de soumettre un workflow et de consulter son état. L’API tourne dans le terminal et PostgreSQL dans Docker. Utiliser Bash (Linux ou WSL), Python 3.11 ou supérieur et Docker Compose v2 avec le port local 5432 disponible.

Depuis la racine du dépôt, préparer l’environnement une fois. Les identifiants de démonstration sont réservés au développement local. Si le mot de passe change, adapter aussi l’URL avant la première initialisation du volume.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[test]"
cp -n .env.example .env
```

Dans chaque nouveau terminal, activer l’environnement et exporter la configuration.

```bash
source .venv/bin/activate
set -a
source .env
set +a
docker compose up -d --wait postgres
alembic upgrade head
python -m pytest -v
uvicorn durableflow.api:app --reload
```

Ouvrir [Swagger](http://127.0.0.1:8000/docs) et appeler `GET /health`. Une requête SQL réussie donne HTTP 200 et `{"database":"ok"}`. Dans un second terminal, exécuter `docker compose stop postgres` et vérifier HTTP 503. Relancer `docker compose up -d --wait postgres` et vérifier le retour à HTTP 200.

## Premier jalon

Soumettre un workflow à une seule tâche avec `POST /workflows`, le faire exécuter par un worker, puis consulter le résultat enregistré avec `GET /workflows/{id}`.

## Feuille de route

- [ ] Démarrer l’API, le worker et PostgreSQL avec Docker Compose.
- [ ] Exécuter un workflow selon les dépendances entre ses tâches.
- [ ] Reprendre les tâches après expiration de leur réservation et limiter le nombre de tentatives.
- [ ] Rendre l’écriture du rapport idempotente avec une clé stable et une contrainte d’unicité.
- [ ] Ajouter le journal d’événements, l’annulation, la relance manuelle et le suivi via WebSocket.
- [ ] Tester les pannes et les accès concurrents avec pytest et GitHub Actions.

## Démonstration prévue

Le workflow lit une candidature fictive, extrait les compétences et enregistre un rapport. On arrête le premier worker après l’écriture du rapport et avant qu’il déclare la tâche terminée. Un second worker reprend la dernière tâche. Le workflow se termine avec deux tentatives pour cette tâche et un seul rapport en base.

## Essayer la persistance

Dans Swagger, appeler `POST /workflows` avec le corps suivant.

```json
{"name": "extract_skills", "input": {"text": "Python et PostgreSQL"}}
```

La réponse HTTP 202 contient un identifiant. Le copier dans `GET /workflows/{run_id}` pour consulter la tâche, son entrée et son état `pending`. Redémarrer Uvicorn et refaire le GET avec le même identifiant. L’exécution par un worker est prévue à l’étape 3.
