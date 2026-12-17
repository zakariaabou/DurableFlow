# DurableFlow

DurableFlow est un projet de moteur de workflows Python conçu pour reprendre l’exécution après la panne d’un worker. PostgreSQL conserve l’état des tâches et les résultats. FastAPI permet de lancer un workflow et d’en consulter la progression.

## Démarrage local · v0.1, étape 3

Dans Bash ou WSL avec Docker Compose v2, libérer les ports 5432 et 8000. Conserver le fichier .env existant si PostgreSQL contient déjà des données. Compose utilise POSTGRES_PASSWORD pour joindre le service postgres. Utiliser un mot de passe local alphanumérique pour cette URL.

```bash
cp -n .env.example .env
docker compose up --build -d
```

Le service migrate applique les migrations Alembic avant le démarrage de l’API et du worker. Le worker traite aussi les anciennes demandes en attente de l’étape 2.

Dans [Swagger](http://127.0.0.1:8000/docs), envoyer ce JSON à `POST /workflows`.

```json
{"name":"extract_skills","input":{"text":"Python, FastAPI et PostgreSQL"}}
```

Copier l’identifiant de la réponse 202 dans `GET /workflows/{run_id}`. Une fois le statut à `succeeded`, vérifier que `tasks[0].result` contient `["Python", "FastAPI", "PostgreSQL"]`. Le worker reconnaît six mots entiers, sans distinction de casse, dans l’ordre Python, FastAPI, PostgreSQL, SQL, Docker, Redis.

Pour observer l’attente, lancer `docker compose stop worker`, soumettre une nouvelle demande et vérifier le statut `pending`. Relancer avec `docker compose start worker`. Un arrêt brutal pendant le traitement peut laisser la tâche en `running`. La reprise automatique est prévue à l’étape 5.

## Tests avec Python 3.11 ou supérieur

Utiliser une base locale de développement. Les tests de persistance supposent que le worker est arrêté. Les commandes suivantes conservent le volume PostgreSQL.

```bash
docker compose stop worker
docker compose up -d --wait postgres
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[test]"
set -a
source .env
set +a
alembic upgrade head
python -m pytest -v
docker compose up -d
```

La CI exécute ensuite `python tests/check_compose.py` sur une pile isolée. Ce scénario soumet une demande, vérifie le résultat, redémarre l’API et le worker et compare les données relues.

## Feuille de route

- [x] Démarrer l’API, le worker et PostgreSQL avec Docker Compose.
- [ ] Exécuter un workflow selon les dépendances entre ses tâches.
- [ ] Reprendre les tâches après expiration de leur réservation et limiter le nombre de tentatives.
- [ ] Rendre l’écriture du rapport idempotente avec une clé stable et une contrainte d’unicité.
- [ ] Ajouter le journal d’événements, l’annulation, la relance manuelle et le suivi via WebSocket.
- [ ] Tester les pannes et les accès concurrents avec pytest et GitHub Actions.

## Démonstration prévue

Le workflow lit une candidature fictive, extrait les compétences et enregistre un rapport. On arrête le premier worker après l’écriture du rapport et avant qu’il déclare la tâche terminée. Un second worker reprend la dernière tâche. Le workflow se termine avec deux tentatives pour cette tâche et un seul rapport en base.

