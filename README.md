# TP 5 — Industrialisation d'un pipeline Airflow Open-Meteo

## Description du pipeline

Ce pipeline Airflow récupère quotidiennement des données météo horaires depuis l'API publique **Open-Meteo** pour plusieurs villes configurables (Paris, London, New York par défaut). Il les archive brutes, les transforme, contrôle leur qualité, puis les charge dans PostgreSQL uniquement si les contrôles passent.

---

## Schéma du workflow

```
start
  │
  ├─► extract_paris ──► transform_paris ──► quality_check_paris ──┬─► load_paris      ──┐
  │                                                                 └─► skip_load_paris ──┤
  │                                                                                       │
  ├─► extract_london ─► transform_london ─► quality_check_london ─┬─► load_london     ──┤
  │                                                                 └─► skip_load_london ─┤
  │                                                                                       │
  └─► extract_new_york ► transform_new_york ► quality_check_new_york ┬─► load_new_york ──┤
                                                                      └─► skip_new_york ──┘
                                                                                          │
                                                                                         end
```

Chaque ville est traitée en parallèle. Le branchement conditionnel (`BranchPythonOperator`) décide après le contrôle qualité si on charge ou si on trace l'anomalie.

---

## Variables Airflow utilisées

| Variable          | Type   | Description                                  | Exemple                          |
|-------------------|--------|----------------------------------------------|----------------------------------|
| `weather_cities`  | JSON   | Liste des villes à traiter                   | `["Paris", "London", "New York"]`|

---

## Connexions Airflow utilisées

| Conn ID            | Type     | Description                        |
|--------------------|----------|------------------------------------|
| `postgres_weather` | Postgres | Base PostgreSQL cible du pipeline  |

---

## Description des tâches du DAG

| Task ID                        | Type                  | Description                                                     |
|--------------------------------|-----------------------|-----------------------------------------------------------------|
| `start`                        | EmptyOperator         | Point de départ du DAG                                          |
| `extract_{city}`               | PythonOperator        | Appel API Open-Meteo + archivage en base dans `weather_raw_archive` |
| `transform_{city}`             | PythonOperator        | Mise à plat des données horaires en liste de records            |
| `quality_check_{city}`         | BranchPythonOperator  | Contrôles qualité → décide `load` ou `skip_load`                |
| `load_{city}`                  | PythonOperator        | INSERT idempotent dans `weather_data` + log `success`           |
| `skip_load_{city}`             | PythonOperator        | Log `quality_failure` dans `ingestion_log`, aucune donnée chargée |
| `end`                          | EmptyOperator         | Point de fin (`trigger_rule=none_failed_min_one_success`)        |

---

## Stratégie de robustesse

- **Retries** : 3 tentatives par tâche en cas d'échec
- **Retry delay** : 5 minutes entre chaque tentative
- **Execution timeout** : 10 minutes par tâche
- **max_active_runs=1** : une seule exécution simultanée du DAG
- **Timeout API** : 30 secondes sur les appels HTTP (`requests.get(..., timeout=30)`)

---

## Stratégie d'idempotence

- **Archivage brut** : `INSERT ... ON CONFLICT (city, execution_date) DO UPDATE` — rejouer écrase proprement l'archive
- **Chargement final** : `INSERT ... ON CONFLICT (city, measured_at) DO NOTHING` — rejouer n'insère pas de doublons
- **`catchup=False`** : pas de rattrapage automatique des runs passés
- **`max_active_runs=1`** : pas d'exécutions parallèles du même DAG

---

## Contrôles qualité mis en place

| Contrôle                         | Seuil                    | Comportement si échec |
|----------------------------------|--------------------------|----------------------|
| Dataset vide                     | 0 enregistrement         | Blocage + log        |
| Taux de nulls sur température    | > 50%                    | Blocage + log        |
| Température hors plage           | < -60°C ou > 60°C        | Blocage + log        |
| Humidité hors plage              | < 0% ou > 100%           | Blocage + log        |

---

## Règle de branchement conditionnel

La tâche `quality_check_{city}` utilise `BranchPythonOperator` :
- Si `run_quality_checks()` retourne `True` → branche vers `load_{city}`
- Si `False` → branche vers `skip_load_{city}`

Le message d'erreur est passé via XCom (`qc_message_{city}`) pour être tracé dans `ingestion_log`.

---

## Description des logs produits

Chaque tâche utilise `logging.getLogger(__name__)` (logger standard Airflow) :

| Niveau  | Exemple de message                                              |
|---------|-----------------------------------------------------------------|
| INFO    | `Fetching weather for Paris on 2024-01-15`                     |
| INFO    | `Transformed 24 records for Paris`                             |
| INFO    | `[Paris] Quality check PASSED — 24 records validated`          |
| INFO    | `Loaded 24 records for Paris`                                  |
| WARNING | `[Paris] Quality check FAILED: Too many null temperatures`     |
| WARNING | `Load skipped for Paris — quality failure: ...`                |

---

## Description des tables PostgreSQL

### `weather_data` — données transformées chargées

| Colonne           | Type          | Description                        |
|-------------------|---------------|------------------------------------|
| `city`            | VARCHAR(100)  | Nom de la ville (PK partielle)     |
| `measured_at`     | TIMESTAMP     | Heure de mesure (PK partielle)     |
| `execution_date`  | DATE          | Date d'exécution du DAG            |
| `temperature_c`   | NUMERIC(5,2)  | Température en °C                  |
| `humidity_pct`    | NUMERIC(5,2)  | Humidité relative en %             |
| `wind_speed_kmh`  | NUMERIC(6,2)  | Vitesse du vent en km/h            |
| `precipitation_mm`| NUMERIC(6,2)  | Précipitations en mm               |
| `ingested_at`     | TIMESTAMP     | Horodatage d'insertion             |

### `weather_raw_archive` — données brutes JSON

| Colonne           | Type    | Description                          |
|-------------------|---------|--------------------------------------|
| `city`            | VARCHAR | Ville                                |
| `execution_date`  | DATE    | Date d'exécution                     |
| `raw_payload`     | JSONB   | Réponse brute de l'API Open-Meteo    |
| `archived_at`     | TIMESTAMP | Horodatage d'archivage             |

### `ingestion_log` — traçabilité

| Colonne           | Type    | Description                                     |
|-------------------|---------|-------------------------------------------------|
| `dag_id`          | VARCHAR | Identifiant du DAG                              |
| `run_id`          | VARCHAR | Identifiant du run Airflow                      |
| `city`            | VARCHAR | Ville concernée                                 |
| `execution_date`  | DATE    | Date d'exécution                                |
| `status`          | VARCHAR | `success`, `quality_failure`, ou `error`        |
| `records_loaded`  | INTEGER | Nombre de lignes insérées                       |
| `error_message`   | TEXT    | Message d'erreur en cas d'anomalie              |
| `logged_at`       | TIMESTAMP | Horodatage du log                             |

---

## Lancer le projet

```bash
# 1. Démarrer les conteneurs
docker compose up airflow-init
docker compose up -d

# 2. Accéder à l'UI Airflow
# http://localhost:8080  (admin / admin)

# 3. Activer le DAG weather_pipeline dans l'UI
# Déclencher manuellement ou attendre le schedule @daily
```

---

## Simuler une anomalie qualité

Pour forcer un échec qualité, modifier temporairement `plugins/quality/checks.py` :
```python
# Abaisser le seuil pour que le check échoue toujours
NULL_THRESHOLD_PCT = 0.0
```
Puis relancer le DAG — les tâches `skip_load_*` s'exécuteront à la place de `load_*`.

---

## Preuves d'exécution

*(À compléter avec des captures d'écran)*

- `docs/proof_nominal.png` — exécution nominale réussie
- `docs/proof_quality_failure.png` — anomalie qualité détectée
- `docs/proof_idempotence.png` — relance sans doublons

---

## Limites éventuelles

- L'API Open-Meteo est publique et gratuite mais sans garantie de SLA — les retries couvrent les instabilités courtes
- Les données horaires sont récupérées pour la date d'exécution Airflow (`ds`) — si le DAG tourne en cours de journée, les heures futures retournent `null` côté API
- La liste des villes est stockée dans une Variable Airflow (modifiable sans redéploiement), mais les coordonnées GPS sont hardcodées dans `open_meteo.py`
