# -*- coding: utf-8 -*-
"""
=====================================================================
 PASS'SPORT CLOUD · ÉTAPE 1b : INGESTION DANS MONGODB LOCAL (PyCharm)
=====================================================================
Charge dans MongoDB Community (localhost:27017, base « passsport ») :
  activations    4,25 M de documents, un par Pass'Sport activé (couche propre Parquet)
  departements   100 documents   (population, ARS, pass par saison)
  federations    117 documents   (pass par saison, licences jeunes 2019 et 2023)
puis crée les index utilisés par les pipelines.

Pourquoi en local : 4,25 M de documents pèsent environ 1 Go en BSON, deux fois la limite
d'Atlas gratuit (0,5 Go). Atlas reçoit la version agrégée (07_chargement_atlas.py).

Lancement : python scripts/05_ingestion_mongodb_local.py   (≈ 2 à 4 min)
"""
import time
from datetime import datetime

import pandas as pd
import pyarrow.dataset as ds

from commun import LAC, mongo_local

t0 = time.time()
db = mongo_local()
PROPRE, SERVICE = LAC / "2_propre", LAC / "3_metier" / "service"


def propre(enreg):
    """pandas -> dictionnaires Mongo : supprime les valeurs manquantes (Mongo n'a pas de « NaN »)."""
    out = []
    for r in enreg:
        out.append({k: v for k, v in r.items() if v is not None and not (isinstance(v, float) and v != v)})
    return out


# ------------------------------------------------------------------ 1. Activations, par lots de 50 000
db.activations.drop()
dataset = ds.dataset(str(PROPRE / "activations"), partitioning="hive")
colonnes = ["ligne_id", "saison", "date_activation", "age", "tranche", "sexe", "organisme", "federation_court",
            "code_fede", "region", "code_entite", "dep", "code_commune", "commune"]
n = 0
for lot in dataset.to_batches(columns=colonnes, batch_size=50_000):
    df = lot.to_pandas()
    df["date_activation"] = pd.to_datetime(df.date_activation)     # type date natif de MongoDB
    df = df.rename(columns={"ligne_id": "_id"})
    docs = propre(df.to_dict("records"))
    for d in docs:
        if "date_activation" in d:
            d["date_activation"] = d["date_activation"].to_pydatetime()
    db.activations.insert_many(docs, ordered=False)
    n += len(docs)
    print(f"  activations : {n:,}".replace(",", " "), end="\r")
print(f"  activations : {n:,} documents en {time.time() - t0:.0f} s".replace(",", " "))

# ------------------------------------------------------------------ 2. Référentiels
for nom, cle in (("departements", "dep"), ("federations", "code_fede")):
    df = pd.read_parquet(SERVICE / nom).rename(columns={cle: "_id"})
    db[nom].drop()
    db[nom].insert_many(propre(df.to_dict("records")))
    print(f"  {nom} : {db[nom].count_documents({})} documents")

# ------------------------------------------------------------------ 3. Index (accélèrent $match et $lookup)
db.activations.create_index([("saison", 1), ("dep", 1)])
db.activations.create_index([("code_commune", 1)])
db.activations.create_index([("code_fede", 1)])
db.activations.create_index([("date_activation", 1)])

stats = db.command("collstats", "activations")
print(f"Taille BSON de activations : {stats['size'] / 1e6:.0f} Mo (stockage compressé {stats['storageSize'] / 1e6:.0f} Mo)")
db.journal.insert_one({"etape": "05_ingestion_mongodb_local", "date": datetime.now(), "activations": n})
print(f"Terminé en {time.time() - t0:.0f} s")
