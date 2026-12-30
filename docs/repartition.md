# Répartition du trinôme

| | Partie 1 - Arij | Partie 2 - membre B | Partie 3 - membre C |
|---|---|---|---|
| Sujet | HDFS + socle Spark | Indicateurs Spark + Hive | HBase + intégration |
| Code | `scripts/load_hdfs.sh`, `scripts/run_events.sh`, `jobs/build_events.py`, `src/dora/{schemas,io,quality,transforms,audit}.py`, tests | `src/dora/metrics.py`, `src/dora/incidents.py`, `jobs/build_metrics.py`, `hive/*.sql`, tests | `hbase/*.rb`, `jobs/export_hbase.py`, `scripts/run_all.sh` |
| Documentation | `docs/partie1-spark.md` | `docs/partie2-hive.md` | `docs/partie3-hbase.md`, architecture |
| Démo (10 min) | HDFS, qualité, audit (3 min) | Hive, partitions (3 min) | HBase, conclusion (3 min) |

L'analyse des résultats et le support de présentation se font à trois.

## Partie 2 : à produire

- Indicateurs par jour et application, et par jour et équipe : volume, erreurs, taux
  d'erreur, dépassements SLA, latence moyenne et p95.
- Budgets : à joindre après agrégation, par équipe et par année. Seul 2026 existe,
  donc décembre 2025 n'a pas de budget.
- Incidents : définir une règle de détection et la justifier.
- Tables externes Hive : logs bruts, 6 référentiels, résultats Spark, audit.
- Les 5 requêtes demandées, dont la comparaison avec et sans filtre de partition (`EXPLAIN`).
- Conseil : déclarer `year`, `month`, `day` en `STRING` pour la table brute, car les
  dossiers sont écrits `month=01` ; puis `MSCK REPAIR TABLE`.

## Partie 3 : à produire

- 2 ou 3 accès rapides, par exemple incident par identifiant, dernier statut d'une
  application, dépassements SLA récents d'une application.
- Tables, RowKey, familles de colonnes, avec justification et limites.
- Chargement d'un sous-ensemble seulement, avec un lien vers le chemin HDFS d'origine.
- `run_all.sh` : enchaîner les trois parties.

La partie 3 peut commencer tout de suite : le statut des applications vient de
`processed/events`, et les incidents peuvent être simulés avec le format ci-dessous.

## Contrat de données

**`processed/events`** (partie 1) - Parquet, partition `event_date DATE`, une ligne par événement.

| Colonnes | Type |
|---|---|
| `event_ts`, `deployed_at` | TIMESTAMP |
| `event_hour`, `status_code`, `response_time_ms`, `bytes_in`, `bytes_out`, `retry_count`, `sla_ms`, `sla_overrun_ms`, `rto_minutes`, `rpo_minutes` | INT |
| `availability_target` | DOUBLE |
| `is_sla_breach` (source), `sla_breached` (calculé), `is_error`, `is_warning`, `is_primary_region` | BOOLEAN |
| `quality_warnings` | ARRAY&lt;STRING&gt; |
| les autres colonnes des logs, plus `app_name`, `app_criticality`, `runtime`, `tier`, `primary_region`, `team_name`, `team_domain`, `team_location`, `service_audience`, `deployment_strategy`, `source_file`, `run_id` | STRING |

**`processed/incidents`** (partie 2 → partie 3) - proposition à valider ensemble :
`incident_id`, `app_id`, `team_id`, `incident_type`, `window_start`, `window_end`,
`event_count`, `error_count`, `sla_breach_count`, `max_response_time_ms`,
`sample_request_id`, `source_path`, partition `event_date`.

## Git

- Chacun pousse **son propre travail**, depuis son compte, sur sa branche :
  `partie1-spark`, `partie2-hive`, `partie3-hbase`.
- Avant le premier commit : `git config user.name` et `git config user.email`, avec l'email
  du compte GitHub, sinon le commit n'est pas rattaché au profil.
- Une pull request par partie, relue par un autre membre, fusionnée avec
  « Create a merge commit » pour garder l'historique de chacun.
