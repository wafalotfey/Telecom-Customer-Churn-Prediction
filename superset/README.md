# Telecom Customer Churn Analytics — Superset

Dashboard finalisé dans Superset **4.1.2** :
<http://localhost:8088/superset/dashboard/1/>.

Il utilise la connexion PostgreSQL existante **Telecom Analytics**, base
`telecom_analytics`, schéma `public`. Les six datasets correspondent aux tables
`global_kpis`, `customer_analytics`, `churn_by_contract`,
`churn_by_internet_service`, `churn_by_tenure` et `at_risk_customers`.

Le dashboard contient quatre sections : les neuf KPI, les trois comparatifs
par segment, la distribution des clients et la liste détaillée des clients à
risque. Les graphiques existants conservent leurs identifiants. Les comparatifs
utilisent des barres groupées, une échelle 0–100 et des couleurs communes
(réel : bleu ; prédit : orange). Les groupes d'ancienneté sont classés dans
l'ordre chronologique. La distribution distingue `Yes` (partis) et `No`
(retenus). Le tableau est paginé, interroge les 1 285 clients à risque et les
classe par `churn_probability` décroissante.

Les colonnes `actual_churn_rate`, `predicted_churn_rate` et `risk_percentage`
sont déjà exprimées en pourcentage : format numérique à deux décimales,
sans multiplication par 100. Seule `churn_probability`, comprise entre 0 et 1,
utilise le format d'affichage `.2%`. Le tableau affiche uniquement
`churn_probability` pour le risque ; la colonne redondante `risk_percentage`
reste disponible dans PostgreSQL et le dataset, sans être affichée ni interrogée
par ce graphique. Les montants restent sans symbole monétaire,
car la devise n'est pas définie dans les tables.

## Recréer ou mettre à jour sans doublons

Le script `scripts/finalize_dashboard.py` appelle les API REST Superset pour
créer les objets manquants et mettre à jour les objets existants. Il recherche
la base par son nom, les datasets par base/schéma/table, les graphiques par
nom/dataset et le dashboard par titre. En cas d'ambiguïté, il s'arrête. Les
autres graphiques déjà liés au dashboard sont conservés dans une section
supplémentaire. Aucune table PostgreSQL n'est écrite.

La connexion PostgreSQL doit déjà exister et être accessible depuis Superset.
Pour une nouvelle instance, créer cette connexion via Superset avec les
identifiants fournis par l'environnement. Les tables doivent être alimentées
avant l'exécution du script.

Depuis la racine du projet, sous PowerShell, avec le conteneur existant et un
utilisateur **Admin existant** (ici `wafa`) :

```powershell
docker cp superset/scripts/finalize_dashboard.py telecom-superset:/tmp/finalize_dashboard.py
docker exec telecom-superset python /tmp/finalize_dashboard.py --local-user wafa --output-dir /tmp/telecom_exports --check-reference-kpis
docker cp telecom-superset:/tmp/telecom_exports/telecom_customer_churn_analytics.zip superset/exports/telecom_customer_churn_analytics.zip
```

Ce mode nécessite l'accès administrateur à Docker. Il utilise une session
locale du client de test Flask contre les vrais gestionnaires REST et les
vraies bases Superset/PostgreSQL. Aucun résultat n'est simulé. La désactivation
CSRF est limitée à cette application de test privée, sans changement de la
configuration ni des protections du serveur web en cours d'exécution. Aucun
mot de passe utilisateur n'est requis ou modifié.

Pour utiliser le serveur HTTP depuis Python, installer les dépendances de
`scripts/requirements.txt` dans un environnement Python dédié, puis définir
`SUPERSET_URL`, `SUPERSET_USERNAME` et `SUPERSET_PASSWORD` dans l'environnement
du processus. Ne pas enregistrer les secrets dans le script, le terminal
partagé ou le dépôt. Exécuter ensuite :

```powershell
python superset/scripts/finalize_dashboard.py --check-reference-kpis
```

Ce mode utilise `/security/login`, un jeton Bearer et le jeton CSRF. Il est
fourni pour la réutilisation ; la finalisation locale a été exécutée via le
mode Docker. Omettre `--check-reference-kpis` après un futur rafraîchissement
des données : cette option vérifie les neuf valeurs de référence du projet.
Les contrôles de cohérence entre KPI, distribution et liste à risque restent
actifs. `--database-name` et `--output-dir` permettent de changer la connexion
cible et le dossier de sortie.

## Export et restauration dans une autre instance

`exports/telecom_customer_churn_analytics.zip` est l'export Superset standard
contenant le dashboard, les quatorze graphiques, les six datasets et la
configuration de connexion sans mot de passe. Il ne contient pas les lignes
clients ni les données PostgreSQL. Les UUID Superset sont conservés pour
permettre la mise à jour lors d'une réimportation.

L'export associe aussi chaque emplacement du dashboard à l'UUID du graphique.
Cela évite que Superset 4.1.2 ajoute des emplacements en double aux dispositions
créées par API avec seulement `chartId`. La disposition du dashboard actif
reste inchangée ; le ZIP final contient quatorze emplacements uniques.

Importer le ZIP via **Dashboards → Import** dans une instance Superset
compatible 4.1.2, fournir le mot de passe PostgreSQL à la demande et adapter
l'hôte de connexion si le réseau Docker diffère. La base et ses tables doivent
déjà être disponibles ; cet export ne les restaure pas. Pour mettre à jour
des objets ayant les mêmes UUID, choisir l'option d'écrasement lors de
l'import. Le script permet aussi de recréer les objets supprimés, à partir
de la connexion et des tables existantes.

Une sauvegarde facultative avant mise a jour peut etre demandee avec
`--backup-before CHEMIN_ZIP`. Le script refuse de l'ecraser. Par defaut,
seul l'export final et son rapport sont produits dans le dossier de sortie.
Ne recopier dans `exports/` que le ZIP final.

## Contrôles exécutés

- Inspection du schéma et des données réelles PostgreSQL, sans modification.
- Vérification des neuf KPI : 7 043 ; 1 869 ; 5 174 ; 26,54 % ; 2 809 ;
  39,88 % ; 1 285 ; 94 024,50 ; 64,76.
- Exécution des requêtes des quatorze graphiques via `/api/v1/chart/data`.
- Concordance de la distribution (1 869 partis, 5 174 retenus) avec les KPI.
- Contrôle des 1 285 lignes à risque et du tri décroissant.
- Contrôle des huit colonnes du tableau et du format `.2%` de
  `churn_probability`, sans affichage de `risk_percentage`.
- Réexécution du provisionnement avec conservation des identifiants.
- Chargement dans Chrome sans interface : quatorze réponses de données HTTP
  200, quatre graphiques ECharts rendus, aucune erreur HTTP ou JavaScript.
- Export ZIP inspecté pour vérifier l'absence de mot de passe de connexion.

Les controles courants sont regroupes dans
`analytics/tests/cleanup_validation.json`. Les anciens rapports et captures
ne sont pas necessaires au deploiement. Une nouvelle verification visuelle
peut produire des captures et un rapport dans un dossier temporaire choisi
avec `--output-dir`.

Pour verifier les 14 requetes sans modifier les graphiques :

```powershell
docker cp superset/scripts/finalize_dashboard.py telecom-superset:/tmp/finalize_dashboard.py
docker cp superset/scripts/verify_dashboard_data.py telecom-superset:/tmp/verify_dashboard_data.py
docker exec telecom-superset python -B /tmp/verify_dashboard_data.py --local-user wafa
```

Pour refaire le contrôle visuel sous Windows avec Chrome ou Edge et la
dépendance `websockets` :

```powershell
python -B superset/scripts/verify_dashboard_browser.py --local-user wafa --output-dir "$env:TEMP/telecom-browser-check"
```

Cette commande ouvre un profil navigateur temporaire isolé et garde la session
d'administration en mémoire. Elle n'utilise pas le profil personnel du
navigateur. Ces scripts ne reconstruisent aucune image et ne suppriment aucun
conteneur ou volume. Ils ne modifient ni le DAG Airflow ni les composants
Ingestion, Lakehouse et Machine Learning.
