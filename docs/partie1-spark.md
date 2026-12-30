# Partie 1 - HDFS, qualité et enrichissement

## Zones HDFS

| Chemin sous `/user/<id>/datalake` | Contenu |
|---|---|
| `raw/application_logs/year=/month=/day=` | logs fournis, jamais modifiés par Spark |
| `reference/<nom>` | 6 référentiels |
| `processed/events/event_date=` | logs valides, typés et enrichis (Parquet) |
| `audit/daily_controls/run_id=` | volumes par jour (Parquet) |
| `audit/rejected_logs/run_id=` | lignes rejetées avec motifs (Parquet) |
| `audit/runs/run_id=` | résumé d'exécution (JSON) |

## Choix techniques

| Sujet | Décision | Pourquoi |
|---|---|---|
| Schéma | logs lus en texte, puis convertis | une valeur illisible reste visible dans les rejets au lieu de devenir NULL |
| Format | Parquet | colonnes typées, compression, lu par Hive ; 296 Mo de CSV → 74 Mo, malgré les colonnes ajoutées |
| Partitionnement | `event_date` seul | avec `app_id` en plus : 90 × 12 = 1 080 fichiers d'environ 830 lignes. Ici : 90 fichiers de 10 000 lignes, triés par `app_id` |
| Jointures | `left` + `broadcast` | aucun log perdu ; 48 lignes au plus par référentiel, donc pas de shuffle des logs |
| Budgets | non joints aux logs | montant annuel par équipe : le répéter par log fausserait les sommes |
| Relance | écrasement dynamique | relancer un jour ne remplace que ce jour, sans doublon |
| Fuseau | UTC | les horodatages source n'en précisent pas ; UTC est une hypothèse |

## Qualité

**Règles bloquantes** (ligne rejetée) : ligne mal formée, champ obligatoire vide
(`event_id`, `request_id`, `app_id`, `team_id`, `service_name`, `environment`), horodatage
invalide, date ou heure incohérente avec le dossier, sévérité ou code HTTP inconnu, mesure
non entière ou négative, drapeau SLA invalide, application inconnue, `event_id` en double.

**Avertissements** (ligne gardée, code dans `quality_warnings`) : équipe, service ou
déploiement incohérent avec le référentiel, événement antérieur au déploiement cité,
SLA absent, drapeau SLA différent du calcul, erreur sans code.

Si plus de 5 % des lignes sont rejetées, le job s'arrête sans modifier `processed`,
mais l'audit est quand même écrit.

## Résultats sur les données fournies

| Mesure | Valeur |
|---|---:|
| Lignes lues / valides / rejetées | 900 000 / 900 000 / 0 |
| Jours sous 10 000 événements | 0 |
| Dépassements de SLA | 267 149 (29,7 %) |
| Erreurs | 71 619 (8,0 %) |
| Événements antérieurs à leur déploiement | 428 554 (47,6 %) |
| Erreurs sans `error_code` | 35 647 (49,8 % des erreurs) |

- **Zéro rejet** : les données fournies sont propres. Les règles sont démontrées par les
  tests, qui injectent des lignes fausses.
- **Événement avant déploiement** : le premier déploiement date du 5 janvier 2026, donc
  100 % des logs de décembre sont concernés. Le référentiel ne permet pas de relier
  un incident à une mise en production sur cette période.
- **SLA** : le drapeau `is_sla_breach` source correspond toujours au calcul
  `response_time_ms > sla_ms`.

## Limites

- Les doublons ne sont cherchés que dans la période traitée par une exécution.
- Si un jour déjà traité n'a plus aucune ligne valide, son ancienne partition reste en
  place (l'écrasement dynamique ne touche que les jours écrits).
- Environ 0,8 Mo par fichier, loin d'un bloc HDFS de 128 Mo : le partitionnement par jour
  est choisi pour les filtres par date, pas pour la taille des fichiers.
