# -*- coding: utf-8 -*-
"""
=====================================================================
 PASS'SPORT CLOUD · LANCER TOUTE LA CHAÎNE (un « job » qui enchaîne les scripts)
=====================================================================
Lance les scripts dans l'ordre, s'arrête à la première erreur, chronomètre chaque étape
et écrit le journal dans sorties/journal_chaine.csv.

Par défaut : traitements et bases locales (MongoDB local, MySQL), sans téléchargement ni cloud.
  python scripts/lancer_chaine.py                      traitements + bases locales
  python scripts/lancer_chaine.py --sans-bases         traitements seuls (Spark, pandas, ML, graphiques)
  python scripts/lancer_chaine.py --extraction         commence par retélécharger les open data (01)
  python scripts/lancer_chaine.py --cloud              ajoute Atlas et Neo4j Aura (07, 08, pipelines Atlas)
  python scripts/lancer_chaine.py --a-partir-de 09     reprend à une étape (après une erreur corrigée)
  python scripts/lancer_chaine.py --liste              affiche les étapes sans rien lancer

C'est la version simple d'un orchestrateur (Airflow, cron, Planificateur de tâches Windows) :
même idée, des étapes ordonnées, un arrêt sur erreur et un journal.
"""
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

import pandas as pd

from commun import SORTIES, ecrire_csv

ICI = Path(__file__).resolve().parent
# (numéro, script, arguments, groupe)
ETAPES = [
    ("00", "00_verifier_installation.py", [], "traitement"),
    ("01", "01_extraction_api.py", [], "extraction"),
    ("02", "02_nettoyage_spark.py", [], "traitement"),
    ("03", "03_indicateurs_spark.py", [], "traitement"),
    ("03b", "03b_controles_spark.py", [], "traitement"),
    ("03c", "03c_densification_spark.py", [], "traitement"),
    ("04", "04_couche_service_spark.py", [], "traitement"),
    ("05", "05_ingestion_mongodb_local.py", [], "bases"),
    ("06", "06_pipelines_mongodb.py", ["local"], "bases"),
    ("06a", "06_pipelines_mongodb.py", ["atlas"], "cloud"),
    ("07", "07_chargement_atlas.py", [], "cloud"),
    ("08", "08_graphe_neo4j.py", [], "cloud"),
    ("09", "09_chargement_mysql.py", [], "bases"),
    ("10", "10_machine_learning.py", [], "traitement"),
    ("11", "11_graphiques.py", [], "traitement"),
    ("13", "13_clustering_sports_territoires.py", [], "traitement"),
]
a = sys.argv[1:]
groupes = {"traitement"} | ({"bases"} if "--sans-bases" not in a else set()) | ({"extraction"} if "--extraction" in a else set()) | ({"cloud"} if "--cloud" in a else set())
choisies = [e for e in ETAPES if e[3] in groupes]
if "--a-partir-de" in a:
    debut = a[a.index("--a-partir-de") + 1]
    choisies = choisies[[e[0] for e in choisies].index(debut):]

print(f"Chaîne Pass'Sport : {len(choisies)} étapes ({', '.join(sorted(groupes))})")
for n, s, arg, g in choisies:
    print(f"  {n:4s} {s} {' '.join(arg)}  [{g}]")
if "--liste" in a:
    sys.exit(0)

journal, t0 = [], time.time()
for n, s, arg, g in choisies:
    print(f"\n===== {n} · {s} {' '.join(arg)} =====", flush=True)
    t = time.time()
    code = subprocess.call([sys.executable, str(ICI / s), *arg], cwd=ICI.parent)
    duree = round(time.time() - t, 1)
    journal.append({"etape": n, "script": s, "arguments": " ".join(arg), "groupe": g, "debut": datetime.now().strftime("%d/%m/%Y %H:%M:%S"),
                    "secondes": duree, "statut": "OK" if code == 0 else f"ERREUR (code {code})"})
    ecrire_csv(pd.DataFrame(journal), "journal_chaine.csv", SORTIES)
    print(f"----- {n} : {'OK' if code == 0 else 'ERREUR'} en {duree} s", flush=True)
    if code != 0:
        print(f"\nArrêt sur erreur à l'étape {n}. Corriger puis relancer : python scripts/lancer_chaine.py --a-partir-de {n}")
        sys.exit(code)

print(f"\nChaîne terminée en {round((time.time() - t0) / 60, 1)} min. Journal : sorties/journal_chaine.csv")
