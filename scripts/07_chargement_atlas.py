# -*- coding: utf-8 -*-
"""
=====================================================================
 PASS'SPORT CLOUD · ÉTAPE 2g : CHARGEMENT DE MONGODB ATLAS (Colab ou PyCharm)
=====================================================================
Atlas gratuit = 0,5 Go. On y met la couche de SERVICE, pas le brut :
  communes       34 918 documents : population, QPV, saisons imbriquées (avec top 3 fédérations),
                 licences et clubs 2019 / 2023 ; le notebook ML ajoute ensuite un sous-document « ml »
  departements   100 documents
  federations    117 documents
Le script mesure la taille occupée et s'arrête si elle dépasse 0,45 Go (marge de sécurité).

Avant de charger, le script fait l'inventaire de TOUTES les bases du cluster : le quota de 512 Mo
est partagé par tout le cluster (anciens projets, jeu d'exemple sample_*). S'il ne reste pas assez
de place, il s'arrête et liste les bases à vérifier, sans rien supprimer lui-même.

Lancement : python scripts/07_chargement_atlas.py                (URI dans .env ou dans les secrets Colab)
            python scripts/07_chargement_atlas.py inventaire     (inventaire seul, ne modifie rien)
"""
import sys
import time

import numpy as np
import pandas as pd

from commun import LAC, mongo_atlas

SERVICE = LAC / "3_metier" / "service"
LIMITE_OCTETS = 0.45e9
QUOTA_OCTETS = 512e6
BESOIN_OCTETS = 60e6        # place nécessaire pour la base passsport (≈ 44 Mo mesurés) + marge


def nettoyer(v):
    """Convertit les types numpy / pandas en types Python (pymongo ne connaît pas numpy)."""
    if isinstance(v, dict):
        return {k: nettoyer(x) for k, x in v.items() if x is not None and not (isinstance(x, float) and np.isnan(x))}
    if isinstance(v, (list, np.ndarray)):
        return [nettoyer(x) for x in v]
    if isinstance(v, np.integer):
        return int(v)
    if isinstance(v, np.floating):
        return None if np.isnan(v) else float(v)
    if isinstance(v, np.bool_):
        return bool(v)
    return v


def charger(db, nom, cle):
    df = pd.read_parquet(SERVICE / nom)
    if cle != "_id":
        df = df.rename(columns={cle: "_id"})
    docs = [nettoyer(r) for r in df.to_dict("records")]
    db[nom].drop()
    for i in range(0, len(docs), 5000):          # lots de 5 000 : Atlas gratuit limite à 100 opérations/s
        db[nom].insert_many(docs[i:i + 5000])
    print(f"  {nom} : {db[nom].count_documents({}):,} documents".replace(",", " "))


def inventaire(db):
    """Taille (données + index) de chaque base du cluster. Lecture seule."""
    client, autres = db.client, 0
    print("Inventaire du cluster Atlas (le quota de 512 Mo est commun à toutes les bases) :")
    for nom in sorted(client.list_database_names()):
        if nom in ("admin", "local", "config"):
            continue
        st = client[nom].command("dbstats")
        taille = st["dataSize"] + st["indexSize"]
        print(f"  {nom:<30} {taille / 1e6:8.1f} Mo  ({st['collections']} collections)")
        if nom != db.name:
            autres += taille
    libre = QUOTA_OCTETS - autres
    print(f"  -> autres bases : {autres / 1e6:.1f} Mo ; place disponible pour {db.name} : {libre / 1e6:.1f} Mo")
    return libre


if __name__ == "__main__":
    t0 = time.time()
    db = mongo_atlas()
    libre = inventaire(db)
    if len(sys.argv) > 1 and sys.argv[1] == "inventaire":
        raise SystemExit(0)
    if libre < BESOIN_OCTETS:
        raise SystemExit(f"Arrêt : il faut environ {BESOIN_OCTETS / 1e6:.0f} Mo libres sur le cluster. "
                         "Vérifie puis supprime dans Atlas (Data Explorer) les bases qui ne servent plus, et relance.")
    print("Chargement d'Atlas")
    charger(db, "communes", "_id")
    charger(db, "departements", "dep")
    charger(db, "federations", "code_fede")
    db.communes.create_index("dep")
    db.communes.create_index("region")
    st = db.command("dbstats")
    taille = st["dataSize"] + st["indexSize"]
    print(f"Taille occupée : {taille / 1e6:.1f} Mo (données {st['dataSize'] / 1e6:.1f} + index {st['indexSize'] / 1e6:.1f}) "
          f"sur 512 Mo, soit {100 * taille / 512e6:.0f} %")
    if taille > LIMITE_OCTETS:
        raise SystemExit("Attention : trop près de la limite d'Atlas gratuit")
    exemple = db.communes.find_one({"_id": "11126"}, {"saisons.top_federations": 0})
    print("Exemple (Escales, Aude) :", exemple)
    print(f"Terminé en {time.time() - t0:.0f} s")
