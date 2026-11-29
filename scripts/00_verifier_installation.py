# -*- coding: utf-8 -*-
"""
=====================================================================
 PASS'SPORT CLOUD · ÉTAPE 0 : VÉRIFIER L'INSTALLATION ET LES 4 CONNEXIONS
=====================================================================
Vérifie Python, Java, les bibliothèques, puis se connecte à MongoDB local, MongoDB Atlas,
Neo4j Aura et MySQL local avec les réglages du fichier .env. Dit quoi corriger en cas d'échec.
Lancement : python scripts/00_verifier_installation.py
"""
import importlib
import os
import shutil
import subprocess
import sys

from commun import RACINE, BRUTES

ok = True


def etape(nom, reussi, conseil=""):
    global ok
    print(f"[{'OK ' if reussi else 'KO '}] {nom}" + ("" if reussi else f"\n      -> {conseil}"))
    ok = ok and reussi


v = sys.version_info
etape(f"Python {v.major}.{v.minor}", (3, 10) <= (v.major, v.minor) <= (3, 12), "Python 3.11 recommandé (PySpark 3.5)")
java = shutil.which("java")
etape("Java présent (Spark en a besoin)", bool(java), "installer Java 11 ou 17 et définir JAVA_HOME")
if os.name == "nt":
    etape("HADOOP_HOME (winutils.exe pour Spark sous Windows)", bool(os.environ.get("HADOOP_HOME")), "voir le guide, étape 0")

for lib, pip in [("pyspark", "pyspark==3.5.3"), ("pandas", "pandas"), ("pyarrow", "pyarrow"), ("requests", "requests"),
                 ("pymongo", "pymongo"), ("neo4j", "neo4j"), ("mysql.connector", "mysql-connector-python"),
                 ("sqlalchemy", "sqlalchemy"), ("sklearn", "scikit-learn"), ("matplotlib", "matplotlib"), ("plotly", "plotly")]:
    try:
        m = importlib.import_module(lib)
        etape(f"bibliothèque {lib} {getattr(m, '__version__', '')}", True)
    except ImportError:
        etape(f"bibliothèque {lib}", False, f"pip install {pip}   (ou pip install -r requirements.txt)")

etape("fichier .env présent", (RACINE / ".env").exists(), "copier config.exemple.env en .env et le remplir")

from commun import mongo_local, mongo_atlas, neo4j_aura, mysql_local, secret

try:
    mongo_local().client.admin.command("ping"); etape("MongoDB local (27017)", True)
except Exception as e:
    etape("MongoDB local (27017)", False, f"démarrer le service MongoDB (services.msc) · {str(e)[:80]}")
try:
    if not secret("MONGO_ATLAS_URI"):
        raise RuntimeError("MONGO_ATLAS_URI vide")
    mongo_atlas().client.admin.command("ping"); etape("MongoDB Atlas", True)
except Exception as e:
    etape("MongoDB Atlas", False, f"vérifier l'URI, l'utilisateur et Network Access (ton adresse IP) · {str(e)[:80]}")
try:
    d = neo4j_aura(); d.verify_connectivity(); d.close(); etape("Neo4j Aura", True)
except Exception as e:
    etape("Neo4j Aura", False, f"vérifier NEO4J_URI (neo4j+s://...) et le mot de passe ; relancer l'instance si elle est en pause · {str(e)[:80]}")
try:
    c = mysql_local(); cur = c.cursor(); cur.execute("SELECT VERSION()"); etape(f"MySQL local {cur.fetchone()[0]}", True)
except Exception as e:
    etape("MySQL local (3306)", False, f"lancer sql/01_creer_base.sql dans Workbench, vérifier le mot de passe · {str(e)[:80]}")

manquants = [p for p in ("passsport/activations_2024.csv", "licences/lic-data-2023.csv", "referentiels/v_commune_2024.csv")
             if not (BRUTES / p).exists()]
etape("données brutes présentes", not manquants, f"lancer 01_extraction_api.py ; manquent : {manquants}")
print("\nTout est prêt." if ok else "\nCorriger les lignes KO, puis relancer ce script.")
