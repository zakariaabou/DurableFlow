# DurableFlow

DurableFlow est un projet de moteur de workflows Python conçu pour reprendre l’exécution après la panne d’un worker. PostgreSQL conserve l’état des tâches et les résultats. FastAPI permet de lancer un workflow et d’en consulter la progression.

## Reproduire une panne en une commande

Depuis un clone neuf, avec Python 3.11+ et Docker Compose v2 en cours d’exécution, lancer depuis la racine du dépôt sous Linux ou WSL.

```bash
python3 scripts/demo_crash.py
```

Sous Windows avec le lanceur Python, utiliser `py -3 scripts/demo_crash.py`. Le script utilise la bibliothèque standard sur l’hôte. Docker installe les dépendances dans l’image et démarre une base PostgreSQL temporaire ainsi qu’une API accessible uniquement dans le conteneur de démo. Le premier lancement inclut la construction de l’image.

Le premier worker quitte volontairement avec le code 73 après le commit du rapport. Le script interroge PostgreSQL et l’API avant de démarrer le second worker. La réservation expire au bout de 15 secondes, puis le moteur reprogramme la tâche. Le script compare le rapport initial au résultat final et retourne un code non nul si une vérification échoue.

| Vérification | Résultat attendu |
| --- | --- |
| Lecture de la candidature | 1 tentative |
| Extraction des compétences | 1 tentative |
| Enregistrement du rapport | 2 tentatives, expired puis succeeded |
| Rapport PostgreSQL | 1 ligne, même identifiant et mêmes compétences |
| Workflow | succeeded |

Le script supprime les conteneurs et volumes de son propre projet Compose à la sortie. Pour consulter les workflows dans Swagger, utiliser le démarrage local ci-dessous.

## Démarrage local · v1.0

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

Pour observer l’attente, lancer `docker compose stop worker`, soumettre une nouvelle demande et vérifier le statut `pending`. Relancer avec `docker compose start worker`. Pour une mise à niveau depuis l’étape 4, arrêter les anciens workers avant de lancer les migrations. Les tâches en cours de l’ancienne version sont considérées comme expirées.

## Reprise après panne

Chaque worker réserve une tâche pour 15 secondes et renouvelle sa réservation toutes les 5 secondes. Un autre worker détecte une réservation expirée lors de son prochain passage. Une expiration, un TimeoutError ou un ConnectionError pendant le traitement déclenche une nouvelle tentative après 1 puis 2 secondes, avec 3 tentatives au total. Les autres erreurs de traitement sont définitives.

Le GET expose `attempts`, `lease_expires_at` et `next_attempt_at`. Une tentative expirée perd le droit de renouveler sa réservation et d’écrire le résultat. Cette protection couvre les écritures effectuées par le moteur dans sa transaction de fin de tâche.

Pour reproduire la panne dans l’environnement de test décrit ci-dessous, arrêter le service worker puis exécuter `python -m pytest -v tests/test_recovery.py`. Le test de panne lance deux processus dédiés et tue le premier après un renouvellement. Les deux scénarios de panne prennent environ 40 secondes au total.

## Dépendances

Dans Swagger, envoyer à `POST /workflows` la demande suivante.

```json
{"name":"candidate_report","input":{"text":"Python et Docker"}}
```

`read_candidate` transmet le texte à `extract_skills`. Ensuite `save_report` écrit un rapport dans PostgreSQL. Dans `GET /workflows/{run_id}`, repérer les tâches par nom. Le champ `depends_on` liste leurs parents directs. Le champ `input` reçoit les résultats des parents à la réservation.

Remplacer le nom du workflow par `candidate_summary` pour ajouter le comptage des mots. Pour essayer les deux branches avec deux workers, lancer `docker compose up -d --scale worker=2`.

```mermaid
flowchart TD
    A[read_candidate] --> B[extract_skills]
    A --> C[count_words]
    B --> D[save_report]
    C --> D
```

Le rapport contient les compétences Python et Docker et un total de trois mots. Si une tâche échoue, les tâches encore en attente passent à `skipped`. Les branches déjà en cours terminent avant le passage du workflow à `failed`.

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
- [x] Exécuter un workflow selon les dépendances entre ses tâches.
- [x] Reprendre les tâches après expiration de leur réservation et limiter le nombre de tentatives.
- [x] Rendre l’écriture du rapport idempotente avec une clé stable et une contrainte d’unicité.
- [x] Ajouter le journal d’événements, l’annulation, la relance manuelle et le suivi via WebSocket.
- [x] Tester les pannes et les accès concurrents avec pytest et GitHub Actions.

## Vérifier la reprise après écriture du rapport

La migration 0004 impose une contrainte unique sur `reports.task_run_id`. L’identifiant de la tâche reste stable entre deux tentatives. Chaque tentative reçoit son propre jeton de réservation.

Le worker vérifie sa réservation, écrit le rapport et valide cette transaction. Il vérifie de nouveau la réservation avant de confirmer la réussite. Si le premier processus meurt entre ces deux opérations, la tentative suivante retrouve l’identifiant et le contenu du rapport initial grâce à `ON CONFLICT DO NOTHING` puis `SELECT`. Cette garantie concerne les rapports PostgreSQL.

Après installation des dépendances de test et chargement du fichier .env dans Bash, exécuter les commandes suivantes avec PostgreSQL démarré.

```bash
docker compose stop worker
alembic upgrade head
python -m pytest -v tests/test_recovery.py::test_crash_after_report_commit
docker compose start worker
```

Le test arrête un processus dédié juste après la validation du rapport. Il vérifie que le rapport existe pendant que la tâche est encore en cours, puis lance un second processus. Après expiration, la lecture et l’extraction comptent chacune une tentative. L’écriture en compte deux et le rapport conserve son identifiant initial.

## Supervision

La migration 0005 enregistre les changements de statut dans la transaction PostgreSQL qui les effectue. Pour les anciennes exécutions, le premier événement décrit l’état au moment de la migration. Les identifiants sont croissants et peuvent comporter des intervalles.

| Route | Utilisation |
| --- | --- |
| GET /workflows/{id}/events?after=0 | Lire au plus 100 événements, puis reprendre après le dernier identifiant reçu |
| GET /workflows/{id}/replay | Reconstruire les statuts du workflow et de ses tâches depuis le journal |
| POST /workflows/{id}/cancel | Annuler les tâches en attente et invalider les réservations en cours |
| GET /workflows/dead-letter | Consulter les tâches en échec définitif |
| POST /workflows/{id}/retry | Relancer les tâches échouées et ignorées avec trois nouvelles tentatives chacune |

Pour observer le flux, ouvrir la console du navigateur sur la page Swagger et remplacer UUID par l’identifiant obtenu à la soumission.

```js
const stream = new WebSocket("ws://127.0.0.1:8000/workflows/UUID/ws?after=0")
stream.onmessage = event => console.log(JSON.parse(event.data))
```

À la reconnexion, remplacer 0 par le dernier identifiant traité. Le serveur lit le journal toutes les 500 ms lorsqu’il attend de nouveaux événements. Redis réveille les workers après une soumission, une relance ou une réussite. Si Redis devient indisponible, les workers continuent à consulter PostgreSQL.

L’annulation préserve les résultats déjà validés. Un traitement Python peut continuer jusqu’à son prochain contrôle du signal d’arrêt ou jusqu’à son retour. Son ancien jeton empêche la validation d’un résultat tardif.
