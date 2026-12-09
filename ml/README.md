# Machine Learning (Personne 3) : Spark MLlib & Scoring

Entraînement de modèles de prédiction du churn client (Régression Logistique et Gradient-Boosted Trees) avec Spark MLlib et publication des scores de risque dans la couche Gold.

## Entrée et sorties

| Rôle | Chemin | Format | Suivi Git |
|---|---|---|---|
| Entrée (`usage_profiles`) | `lakehouse/data/gold/usage_profiles` | Parquet (produit par Personne 2) | Ignoré |
| Modèles sauvegardés | `artifacts/models/` (`logistic_regression`, `gbt`, `best`) | Spark `PipelineModel` | Ignoré |
| Métriques & importances | `ml/artifacts/metrics.json` | JSON | Versionné |
| Sortie (`churn_scores`) | `lakehouse/data/gold/churn_scores` | Parquet (lu par Personne 4) | Ignoré |

### Contrat de sortie (`churn_scores`)
- `client_id` (string, unique, non nul)
- `score_date` (timestamp)
- `churn_probability` (double, probabilité de la classe `churn = 1`, non nulle)
- `prediction` (int, `0` ou `1`)

## Exécution avec Docker (depuis la racine du dépôt)

Construire l'image et lancer l'entraînement suivi du scoring :

```powershell
docker compose -f docker-compose.ml.yml up --build
```

Ou via le Compose global (après avoir configuré `.env.analytics` si requis) :

```powershell
docker compose up --build ml-train ml-score
```

Pour relancer uniquement le scoring sans ré-entraîner (une fois `artifacts/models/best` généré) :

```powershell
docker compose -f docker-compose.ml.yml run --rm --no-deps ml-score
```

## Structure du module

- `ml/src/features.py` : chemins (`REPO_ROOT`), listes de variables, nettoyage (`a_des_appels`, imputation constante à `0`), prétraitement (`StringIndexer` → `OneHotEncoder` → `VectorAssembler`) et pondération `class_weight`.
- `ml/src/train.py` : split 80/20 (`seed=42`), validation croisée 3 plis sur `LogisticRegression` et `GBTClassifier`, sélection du meilleur modèle selon `roc_auc` sur le test, sauvegarde des modèles et export de `ml/artifacts/metrics.json`.
- `ml/src/score.py` : scoring de tous les clients avec `artifacts/models/best` (`with_label=False`), écriture Parquet dans `lakehouse/data/gold/churn_scores` et contrôles qualité (unicité de `client_id`, absence de probabilité nulle).

## Choix méthodologiques & limites

- **Pas de fuite de données** : `churn`, `client_id` et les colonnes techniques (`event_timestamp`, `event_type`, `record_version`, `periode_debut`, `periode_fin`, `date_calcul`) sont exclus des variables ; `duree_moyenne_s` et `total_charges` sont imputés par `0` (constante) ; `class_weight` est calculé uniquement sur le jeu d'entraînement.
- **CDR simulés** : les variables d'usage issues des CDR sont générées aléatoirement et indépendamment du churn ; elles n'apportent pas de validité prédictive sur de vrais appels.
