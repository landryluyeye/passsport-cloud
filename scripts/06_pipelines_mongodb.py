# -*- coding: utf-8 -*-
"""
=====================================================================
 PASS'SPORT CLOUD · ÉTAPE 2f : PIPELINES D'AGRÉGATION MONGODB EN PYTHON (pymongo)
=====================================================================
Les pipelines sont rangés dans mongodb/pipelines/*.json : ce sont EXACTEMENT ceux construits
dans Compass (onglet Aggregations > Export pipeline). Ce script les rejoue avec
collection.aggregate(), enregistre les résultats et les compare aux chiffres de Spark.

  local_*  -> MongoDB local, collection activations (4,25 M de documents)
  atlas_*  -> MongoDB Atlas, collection communes (1 document par commune)

Lancement : python scripts/06_pipelines_mongodb.py [local|atlas]   (sans argument : les deux)
"""
import json
import sys
import time

import pandas as pd

from commun import CODE, SORTIES, mongo_local, mongo_atlas, ecrire_csv

DOSSIER = CODE / "mongodb" / "pipelines"
SORTIE = SORTIES / "mongodb"
SORTIE.mkdir(exist_ok=True)
cible = sys.argv[1] if len(sys.argv) > 1 else "les deux"


def executer(db, collection, fichier):
    pipeline = json.loads(fichier.read_text(encoding="utf-8"))
    t0 = time.time()
    # allowDiskUse : autorise MongoDB à trier sur disque (ignoré par Atlas gratuit)
    res = list(db[collection].aggregate(pipeline, allowDiskUse=True))
    duree = time.time() - t0
    etapes = " > ".join(next(iter(s)) for s in pipeline)
    print(f"\n{fichier.stem}  ({etapes})  {len(res)} résultats en {duree:.1f} s")
    if res:
        df = pd.json_normalize(res)
        print(df.head(8).to_string(index=False))
        ecrire_csv(df, fichier.stem + ".csv", SORTIE)
    return {"pipeline": fichier.stem, "etapes": etapes, "resultats": len(res), "secondes": round(duree, 2)}


bilan = []
if cible in ("local", "les deux"):
    db = mongo_local()
    for f in sorted(DOSSIER.glob("local_*.json")):
        bilan.append(executer(db, "activations", f))
    # Contrôle : la somme du pipeline 01 doit égaler le nombre de lignes traitées par Spark
    total_mongo = pd.read_csv(SORTIE / "local_01_activations_par_saison_et_tranche.csv", sep=";").activations.sum()
    spark = pd.read_csv(SORTIES / "powerbi" / "q1_saisons.csv", sep=";").activations.sum()
    print(f"\nContrôle MongoDB / Spark : {total_mongo:,} contre {spark:,} -> écart {total_mongo - spark}".replace(",", " "))
    print(f"communes_resume ($merge) : {db.communes_resume.count_documents({}):,} documents".replace(",", " "))
if cible in ("atlas", "les deux"):
    db = mongo_atlas()
    for f in sorted(DOSSIER.glob("atlas_*.json")):
        bilan.append(executer(db, "communes", f))
ecrire_csv(pd.DataFrame(bilan), "bilan_pipelines.csv", SORTIE)
