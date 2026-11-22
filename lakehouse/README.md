# Lakehouse (Personne 2) : Bronze / Silver / Gold

## Chemins (dans le dépôt, ignorés par Git)
| Couche | Chemin | Format |
|---|---|---|
| Bronze clients / cdr | `lakehouse/data/bronze/clients`, `.../cdr` | Parquet (fourni par la personne 1) |
| Silver clients | `lakehouse/data/silver/clients` | Hudi, clé `client_id`, ordre `record_version` |
| Silver cdr | `lakehouse/data/silver/cdr` | Hudi, clé `event_id`, ordre `event_timestamp` |
| **Gold profils d'usage** | `lakehouse/data/gold/usage_profiles` | Parquet |

## Contrat de la table Gold `usage_profiles`
- **Une ligne par client** (7043 clients dans l'échantillon, `client_id` unique et jamais vide).
- Les clients sans activité sont conservés.

### Colonnes d'usage (calculées depuis les CDR)
| Colonne | Type | Unité / sens | Valeur vide |
|---|---|---|---|
| nb_appels | bigint | nombre d'appels vocaux (`call_type = voice`) | 0 si aucun appel |
| duree_totale_s | bigint | secondes, somme des appels vocaux | 0 si aucun appel |
| duree_moyenne_s | double | secondes, moyenne par appel vocal | **NULL** si aucun appel |
| nb_sms | bigint | nombre de SMS | 0 si aucun SMS |
| volume_data_mb | double | mégaoctets, somme des usages de données | 0.0 si aucun usage |
| periode_debut / periode_fin | timestamp | première et dernière date d'événement CDR | |
| date_calcul | timestamp | moment du calcul de Gold | |

### Colonnes de la fiche client (version la plus récente)
`client_id` (string), `event_timestamp` (timestamp), `event_type` (string),
`record_version` (int), `gender`, `partner`, `dependents`, `phone_service`,
`multiple_lines`, `internet_service`, `online_security`, `online_backup`,
`device_protection`, `tech_support`, `streaming_tv`, `streaming_movies`,
`contract`, `paperless_billing`, `payment_method`, `churn` (tous string),
`senior_citizen` (int 0/1), `tenure` (int, mois), `monthly_charges` (double),
`total_charges` (double).

## Points d'attention
- `churn` (Yes/No) est **la cible** du modèle : à ne pas utiliser comme variable explicative (fuite de données). Elle sert aussi au taux de churn observé du tableau de bord.
- `duree_moyenne_s` est NULL pour les clients sans appel : à traiter (imputer ou ajouter un indicateur).
- Les CDR sont **simulés** : leur lien avec le churn n'est pas une validation sur de vrais appels.
- Tous les événements CDR de l'échantillon datent du même jour : il n'y a pas de comparaison entre périodes pour l'instant.

## Lancer les jobs (depuis la racine du dépôt, avec Docker)
Voir `lakehouse/jobs/` : `etape5_hudi_silver.py` (Bronze vers Silver Hudi), puis `etape6_gold.py` (Silver vers Gold).

## Fichiers à télécharger à la main (non versionnés)
Placer dans lakehouse/jars/ :
- hudi-spark3.5-bundle_2.12-0.15.0.jar
- hive-storage-api-2.8.1.jar
- slf4j-api-1.7.36.jar
(à télécharger depuis Maven Central)