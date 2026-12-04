# DurableFlow

DurableFlow est un projet de moteur de workflows Python conçu pour reprendre l’exécution après la panne d’un worker. PostgreSQL conserve l’état des tâches et les résultats. FastAPI permet de lancer un workflow et d’en consulter la progression.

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
