# Analytics Telecom : execution et partage

Spark 3.5.3, PostgreSQL 16, Airflow 2.10.5 et Superset 4.1.2 sont deployes par
`docker-compose.analytics.yml`, independamment du Compose principal du groupe.
Les commandes suivantes s'executent depuis la racine du depot, sous PowerShell.
La migration est terminee. Les anciens conteneurs arretes et leurs volumes
sont conserves ; ne pas les demarrer en parallele sur les volumes actifs.

## Fichiers utiles

| Chemin | Utilite |
| --- | --- |
| `Dockerfile.analytics`, `Dockerfile.airflow`, `Dockerfile.superset` | Images Spark, Airflow et Superset ; chaque fichier a son `.dockerignore` |
| `docker-compose.analytics.yml` | Services, initialisations, healthchecks, reseau et volumes externes |
| `.env.analytics.example` | Parametres a adapter sur chaque machine |
| `airflow/dags/analytics_dag.py` | Quatre vraies taches Spark, executees dans l'ordre |
| `analytics/jobs/`, `analytics/sql/` | Validation Gold, jointure, KPI et export PostgreSQL |
| `analytics/runtime/` | Initialisation, demarrage et verification des metadonnees restaurees |
| `analytics/scripts/` | Controle Compose, sauvegarde, verification et restauration isolee |
| `analytics/tests/docker-compose.restore.yml` | Restauration sur volumes distincts, reseau interne, sans ports ni socket |
| `analytics/tests/cleanup_validation.json` | Resultats du dernier controle apres nettoyage |
| `analytics/tests/restore_validation.json` | Resultats de la repetition de restauration |
| `superset/scripts/`, `superset/exports/` | Provisionnement sans doublons, controles et dashboard final sans mot de passe |

`lakehouse/data/gold/` contient les donnees locales necessaires et reste exclu
de Git. Aucun nettoyage ne doit supprimer ces donnees ou les volumes actifs.
Les dossiers des autres membres et le Compose principal restent independants.

## Parametres locaux et secrets

Sur une nouvelle machine uniquement :

```powershell
Copy-Item .env.analytics.example .env.analytics
```

Renseigner `.env.analytics` dans l'editeur. Ne jamais ecraser un fichier local
existant. Il est ignore par Git, comme les sauvegardes et les logs Airflow.
Ne pas publier la sortie de `docker compose config` sans `--quiet`, les logs
bruts, les dumps, les bases SQLite ou les fichiers de sauvegarde des secrets.

- `TELECOM_PROJECT_PATH` : chemin absolu du checkout, avec `/`, sans slash final.
- `POSTGRES_PASSWORD` : mot de passe existant, ou nouveau sur volume vide.
- `SUPERSET_SECRET_KEY` : conserver la cle existante pour dechiffrer les connexions.
- `AIRFLOW_WEBSERVER_SECRET_KEY` : conserver la cle du `airflow.cfg` existant.
- `*_ADMIN_USERNAME` : Admin existant pour une reprise ; nom choisi sur installation vide.
- `*_ADMIN_PASSWORD` : requis seulement pour creer le premier Admin sur volume vide.
- `*_VOLUME_NAME` : noms des volumes externes a utiliser. Ne pas changer vers des volumes vides par inadvertance.

Generer des cles distinctes avec `python -c "import secrets; print(secrets.token_hex(32))"`.
Les variables d'environnement sont accessibles aux administrateurs Docker.
Ne pas modifier les secrets d'une installation restauree sans procedure de rotation.

## Demarrage et arret de cette installation

```powershell
python -B analytics/scripts/check_stack.py --audit-existing
docker compose --env-file .env.analytics -f docker-compose.analytics.yml config --quiet
docker compose --env-file .env.analytics -f docker-compose.analytics.yml up -d --no-build --wait --wait-timeout 300
docker compose --env-file .env.analytics -f docker-compose.analytics.yml ps -a
# Arret sans supprimer les conteneurs ni les donnees :
docker compose --env-file .env.analytics -f docker-compose.analytics.yml stop
```

Airflow : <http://localhost:8080>. Superset : <http://localhost:8088>.
PostgreSQL : port hote 5433, base `telecom_analytics`, utilisateur `telecom`.
Les services d'initialisation et `spark-image` terminent normalement avec le code 0.
Aucun serveur Spark permanent n'est necessaire : le DAG utilise `docker run --rm`
et l'image `telecom-spark:3.5.3` avec Spark `local[*]`.

## Installation propre pour un collegue

Prerequis : Docker Desktop en conteneurs Linux sur Windows ou macOS, checkout
partage avec Docker et Python 3.11+ pour les scripts de maintenance.
Le DAG et l'exporteur utilisent `host.docker.internal:5433`, l'utilisateur
`telecom` et la base `telecom_analytics`. Un moteur Linux natif necessite une
adaptation separee. Le Compose ne produit pas les donnees Ingestion, Lakehouse ou ML.

1. Creer et renseigner `.env.analytics`, notamment les mots de passe Admin.
2. Creer les trois volumes externes sur cette machine vierge ; utiliser les
   noms personnalises de `.env.analytics` si les valeurs par defaut sont changees.

```powershell
docker volume create telecom_pgdata
docker volume create telecom_superset_data
docker volume create telecom-customer-churn-prediction_airflow_data
python -B analytics/scripts/check_stack.py --example
python -B analytics/scripts/check_stack.py --preflight
docker compose --env-file .env.analytics -f docker-compose.analytics.yml build spark-image airflow superset
docker compose --env-file .env.analytics -f docker-compose.analytics.yml up -d --no-build --wait --wait-timeout 300 postgres airflow
```

3. Fournir les jeux Gold `usage_profiles` et `churn_scores` dans
   `lakehouse/data/gold/`, puis declencher `telecom_analytics_pipeline` dans Airflow.
   Attendre le succes des quatre taches et la creation des six tables PostgreSQL.
   Une autre possibilite est de restaurer un dump Analytics dans la base vide.
4. Demarrer Superset ; son initialisation importe le ZIP avec les identifiants
   PostgreSQL injectes en memoire, sans ecrire de mot de passe dans l'export.

```powershell
docker compose --env-file .env.analytics -f docker-compose.analytics.yml up -d --no-build --wait --wait-timeout 300
```

Une nouvelle execution conserve le dashboard existant. Les initialisations ne
reinitialisent pas les mots de passe d'utilisateurs existants. Voir
`superset/README.md` pour les controles et le provisionnement explicite.

## Tests fonctionnels

```powershell
python -B analytics/scripts/check_stack.py --audit-existing
python -B analytics/scripts/verify_postgres.py --output analytics/tests/postgres_validation.json
docker exec telecom-airflow python /opt/analytics/airflow_health.py
docker exec telecom-airflow airflow dags list-import-errors
docker run --rm --pull never --entrypoint /opt/spark/bin/spark-submit telecom-spark:3.5.3 --version
```

Dans Airflow, declencher le DAG et attendre `success` pour `validate_data`,
`build_analytics`, `compute_kpis`, `export_to_postgres`. Cela execute les vrais
jobs et reecrit les sorties Gold Analytics et les six tables Analytics.
Ne pas le lancer en concurrence avec un autre rafraichissement.
Les chiffres de reference sont : 7 043 clients, 1 869 partis, 5 174 retenus,
26,54 % reel, 2 809 predits, 39,88 % predit, 1 285 a risque,
94 024,50 de revenu mensuel a risque et 64,76 de charges moyennes.
Les taux PostgreSQL sont deja en pourcentage. Le tableau Superset affiche
`churn_probability` au format `.2%`, trie decroissant, sans `risk_percentage`.
Le controle `verify_postgres.py` et les scripts Superset utilisent ce jeu de reference ;
adapter leurs attentes apres un changement volontaire des donnees.

## Sauvegarde et restauration

```powershell
python -B analytics/scripts/backup_stack.py --include-workspace
# Choisir explicitement le dossier imprime/cree, puis :
python -B analytics/scripts/verify_backup.py analytics/backups/NOM_SAUVEGARDE
```

La sauvegarde a chaud contient un dump PostgreSQL, les copies SQLite coherentes,
`airflow.cfg`, les secrets necessaires, le ZIP et, avec `--include-workspace`,
les sources Analytics et les bind mounts, dont Gold et les logs. GNU tar dans
un conteneur Linux conserve les liens symboliques Linux sous Windows.
Les sauvegardes contiennent des donnees clients et des secrets : aucune
publication Git ; conserver une copie chiffree sur un support protege.

Pour une sauvegarde a froid : mettre le DAG en pause, attendre la fin des
taches et des conteneurs Spark, arreter le Compose, puis :

```powershell
python -B analytics/scripts/backup_stack.py --cold --include-workspace
python -B analytics/scripts/verify_backup.py analytics/backups/NOM_SAUVEGARDE
# Relancer ensuite avec la commande up ci-dessus ; reactiver le DAG apres controle.
```

Le mode froid refuse tout utilisateur actif des volumes. Le manifeste SHA-256
et les controles gzip ne remplacent pas une repetition de restauration :

```powershell
python -B analytics/scripts/restore_check.py analytics/backups/NOM_SAUVEGARDE_FROIDE
```

Ce script cree trois volumes uniques, restaure les archives, verifie PostgreSQL,
les metadonnees Airflow et les 14 requetes Superset, puis arrete les services de
test. Aucun port hote ni socket Docker n'est donne aux services restaures.
Le snapshot Airflow doit avoir ete pris en pause, sans taches actives. Le nom
Admin Superset local doit exister dans le snapshot. Les ressources de test
restent arretees pour inspection ; aucune ressource Docker n'est supprimee.
Les rapports ne contiennent que des agregats et identifiants techniques.

Pour une recuperation reelle, restaurer dans de nouveaux volumes, jamais sur
les volumes actifs. Utiliser PostgreSQL 16 pour les archives physiques, les
cles originales et les bind mounts Gold. Adapter ensuite les variables
`*_VOLUME_NAME` aux copies validees, apres arret des services. Une archive
workspace peut contenir des liens absolus : extraire avec GNU tar Linux dans
un dossier de recuperation distinct et verifier les chemins avant reutilisation.
Ne pas restaurer les scripts anciens du workspace par-dessus le checkout courant.
Ne jamais utiliser `down -v`, `prune` ou supprimer les volumes pour depanner.
La derniere sauvegarde complete est conservee ; sa suppression demande une
confirmation specifique apres validation de sa restauration.

## Limites de securite locales

Airflow s'execute en root avec `/var/run/docker.sock` pour lancer le DAG
existant. Cela lui donne des droits d'administration sur le moteur Docker,
y compris sur les autres projets. Un socket monte en lecture seule ne retire
pas ces pouvoirs. Restreindre l'acces aux DAG, au depot et aux interfaces locales.
SQLite et SequentialExecutor conviennent a cette demonstration locale, sans
haute disponibilite ni isolation de production. Les ports web sont limites a
`127.0.0.1`. N'ouvrir PostgreSQL sur une autre interface qu'apres verification
explicite du besoin et du pare-feu.
