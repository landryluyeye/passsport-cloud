# Pass'Sport cloud · qui l'État aide-t-il à devenir licencié ?

Projet data de bout en bout sur de l'**open data** réelle : 4,25 millions de Pass'Sport activés (saisons 2022-2023 à 2024-2025), licences et clubs sportifs (INJEP 2019 et 2023), population (INSEE), allocataires ARS (CNAF), quartiers prioritaires (ANCT). Soit environ 1,25 Go et 11,6 millions de lignes.

Le projet suit une architecture en **4 étapes** (extraction, traitement, visualisation, machine learning) répartie entre le **cloud** (Google Colab, MongoDB Atlas, Neo4j Aura) et un **poste local** (PyCharm, MongoDB, MySQL, Power BI).

![Schéma du workflow](docs/schemas/workflow.png)

## Les questions

| # | Question | Où la réponse est calculée |
|---|---|---|
| Q1 | Combien de pass, et où le recours reste-t-il faible ? | Spark, pipeline MongoDB `local_02`, procédure `sp_indicateurs_departements` |
| Q2 | Dans quels sports, et pour qui (filles) ? | pipeline `local_03`, Cypher 03-04, requête `q2_poids_pass_licences` |
| Q4 | La rentrée 2024 a-t-elle profité des Jeux de Paris ? | pipeline `local_05`, requête `q4_rentree` (fonction de fenêtrage `LAG`) |
| Q5 | Que change la réforme 2025 ? | pipeline `local_04`, procédure `sp_simuler_reforme_2025` |
| Q6-Q7 | Où agir ? Le pass fait-il des licenciés ? | Spark, requête `q6_departements_peu_couverts`, graphe Neo4j |
| Q8 | Que surveiller chaque mois ? | Spark (règles R1 à R6), procédure `sp_kri_mensuel`, fonction `fn_feu_tricolore` |
| ML | Quels profils de communes ? Combien de pass « devrait » avoir une commune ? | K-means, DBSCAN, régression linéaire, forêt aléatoire |

## Résultats clés

- **4 251 995 activations** en trois saisons (+19,7 % la dernière) ; un enfant éligible sur quatre utilise son pass (recours estimé 26,8 %), de 7,3 % en Guyane à 45,7 % en Lozère.
- **Règle 2025** simulée sur 2024-2025 : **74,6 % des pass** auraient disparu (1 230 250), le coût théorique passant de 82,5 à 29,3 M€.
- **Rentrée 2024** : +18,5 % en septembre-octobre (record de 29 193 activations le 25/09/2024), mais toutes les fédérations progressent, olympiques ou non.
- **Où agir** : 39 départements cumulent peu de clubs et peu de recours au pass ; ils concentrent 2,74 des 4,26 millions de jeunes éligibles non couverts (Nord et Seine-Saint-Denis en tête).
- **Le pass fait-il des licenciés ?** Aucun lien visible entre le poids du pass dans une fédération et la croissance de ses licences jeunes 2019-2023 (51 fédérations, corrélation +0,07). Sans identifiant, l'effet individuel n'est pas mesurable.
- **Surveillance** : 0,35 % d'anomalies réglementaires (R1 à R4) ; 2 mois au rouge sur 3 saisons ; 550 559 alertes mensuelles transmises au projet final (`sorties/pour_projet_final/anomalies_par_mois.csv`).
- **Machine learning** : 4 profils de communes (silhouette 0,17, profils qui se chevauchent) ; 106 communes atypiques pour DBSCAN ; la forêt aléatoire explique environ un quart des écarts de taux de pass entre communes (R² 0,24 dans Colab, 0,26 sur le PC, contre 0,13 pour la régression linéaire et 0 pour la règle naïve). Le taux ARS du département pèse le plus.
- **Contrôles croisés** : MongoDB et Spark trouvent exactement le même total ; MySQL en trouve un de moins, une activation dont l'« âge » vaut 2007 (année de naissance saisie à la place de l'âge), écartée par la jointure sur la dimension bénéficiaire.

## Architecture et volumes

| Base | Où | Contenu | Volume |
|---|---|---|---|
| MongoDB Atlas | cloud, cluster Free, **3 nœuds** (réplication) | 1 document par commune (saisons, licences, résultats ML imbriqués), départements, fédérations | 35 135 documents, 44 Mo sur 512 |
| Neo4j Aura | cloud, AuraDB Free, 1 serveur | Région → Département → Commune ; Fédération -PRATIQUEE→ Département ; Fédération -PROCHE- Fédération | **35 152 nœuds, 53 872 relations** |
| MongoDB local | PC, Community, port 27017 | les 4,25 M d'activations brutes (1,26 Go en BSON, trop pour Atlas Free) | 4 251 995 documents |
| MySQL local | PC, Community 8.0, port 3306 | schéma en étoile (3 faits, 5 dimensions), 5 fonctions, 5 procédures, tables `pbi_*` et `ml_*` | 4,25 M + 1,8 M + 0,2 M lignes |

## Contenu du dépôt

```
notebooks/   4 notebooks Google Colab (générés depuis scripts/ : même code)
  01_extraction_api_colab.ipynb      étape 1 : API data.gouv.fr
  02_traitement_spark_colab.ipynb    étape 2 : nettoyage PySpark, Parquet, couche de service
  03_chargement_cloud_colab.ipynb    étape 2 : MongoDB Atlas, Neo4j Aura, pipelines Atlas
  04_machine_learning_colab.ipynb    étape 4 : K-means, DBSCAN, régressions
scripts/     les mêmes étapes en .py pour PyCharm, numérotées dans l'ordre d'exécution
  00_verifier_installation.py        Python, Java, bibliothèques, 4 connexions
  01_extraction_api.py               API data.gouv.fr -> donnees/brutes
  02 à 04 ..._spark.py               nettoyage, indicateurs, contrôles, couche de service
  05_ingestion_mongodb_local.py      4,25 M de documents
  06_pipelines_mongodb.py            rejoue en Python les pipelines construits dans Compass
  07_chargement_atlas.py · 08_graphe_neo4j.py · 09_chargement_mysql.py
  10_machine_learning.py · 11_graphiques.py
mongodb/pipelines/   12 pipelines exportés de Compass (.json) : 7 sur MongoDB local, 5 sur Atlas
neo4j/requetes.cypher   7 requêtes Cypher
sql/         01 base et utilisateur · 02 schéma en étoile · 03 fonctions · 04 procédures · 05 requêtes d'analyse
powerbi/     rapport Power BI de référence au format projet (.pbip), branché sur MySQL
docs/        schémas (workflow, outils, étoile MySQL), captures d'écran de chaque étape
sorties/     résultats (CSV, graphiques) ; les données brutes ne sont pas versionnées
```

## Lancer le projet

**Prérequis** : Python 3.11, Java 11 ou 17 (et winutils sous Windows), MongoDB Community Server et Compass, MySQL Community Server 8.0 et MySQL Workbench 8.0, Power BI Desktop avec MySQL Connector/NET, un compte Google (Colab), MongoDB Atlas et Neo4j Aura (gratuits).

```bash
pip install -r requirements.txt
copy config.exemple.env .env            # puis remplir les mots de passe (le .env n'est jamais versionné)
python scripts/00_verifier_installation.py
python scripts/01_extraction_api.py     # ou notebook Colab 01
python scripts/02_nettoyage_spark.py    # puis 03, 03b, 03d, 03c, 04 (ou notebook Colab 02)
python scripts/05_ingestion_mongodb_local.py
python scripts/07_chargement_atlas.py   # puis 08 (ou notebook Colab 03)
python scripts/10_machine_learning.py   # ou notebook Colab 04
python scripts/09_chargement_mysql.py   # après sql/01_creer_base.sql dans Workbench
python scripts/06_pipelines_mongodb.py
python scripts/11_graphiques.py
```

Dans Colab, les mots de passe se saisissent dans le panneau **Secrets** (icône clé), et les données restent sur Google Drive (`MyDrive/passsport_cloud`). Colab n'écrit pas directement dans le MySQL du PC : pas de tunnel ngrok, qui exposerait la base sur Internet. Les Parquet passent par Google Drive.

Power BI : le rapport présenté (9 pages : accueil, 7 questions, méthode) a été construit à la main en lisant les tables `pbi_*` de MySQL ; ses pages sont dans `docs/captures/`. Le modèle de référence `powerbi/PassSport/PassSport.pbip` s'ouvre en vérifiant les paramètres **Serveur** (`localhost:3306`) et **Base** (`passsport`), puis Actualiser.

## Captures

| Étape | Capture |
|---|---|
| Power BI · accueil | ![Accueil](docs/captures/pbi_00_accueil.png) |
| Power BI · où agir | ![Où agir](docs/captures/pbi_05_ou_agir.png) |
| Power BI · alertes et passerelle | ![Alertes](docs/captures/pbi_07_alertes.png) |

Toutes les captures (Colab, Atlas, Aura, Compass, Workbench, PyCharm, Power BI) sont listées dans [docs/captures/README.md](docs/captures/README.md).

## Limites

- Une activation n'est pas une personne : pas d'identifiant, pas de suivi d'une saison à l'autre.
- Le recours est une estimation (enfants des foyers ARS par département, population 2021).
- La réforme est simulée : les données 2025-2026 ne sont pas publiées.
- Une anomalie n'est pas une fraude ; une commune « atypique » ou sous la prévision est à regarder, pas à sanctionner.
- Les modèles expliquent une petite part des écarts (R² 0,24) : ils servent à cibler, pas à prédire au pass près.

## Sources (Licence Ouverte 2.0)

data.gouv.fr : *pass Sport – Activations journalières* ; *Données géocodées issues du recensement des licences et clubs* (INJEP) · INSEE : population 2021 par âge, COG 2024 · CNAF : allocataires ARS · ANCT : quartiers prioritaires 2015 et 2024.
