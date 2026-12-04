# -*- coding: utf-8 -*-
"""
Réglages communs du projet Pass'Sport cloud : chemins, connexions aux 4 bases, session Spark.

Les mots de passe ne sont JAMAIS écrits dans le code :
  - sur le PC (PyCharm) : fichier .env à la racine du projet (copie de config.exemple.env), ignoré par Git ;
  - dans Colab : panneau « Secrets » (icône clé), lu avec google.colab.userdata.
"""
import os
import sys
from pathlib import Path

# Colab : module chargé dans le noyau, ou dossier Drive monté (cas d'un script lancé par !python)
EN_COLAB = "google.colab" in sys.modules or Path("/content/drive/MyDrive").is_dir()
CODE = Path(__file__).resolve().parents[1]          # dépôt GitHub : scripts, sql, mongodb, neo4j
if EN_COLAB:                                         # dans Colab, les données vont sur Google Drive (elles survivent à la session)
    RACINE = Path("/content/drive/MyDrive/passsport_cloud")
else:
    RACINE = Path(__file__).resolve().parents[1]

BRUTES = RACINE / "donnees" / "brutes"       # fichiers tels que téléchargés
LAC = RACINE / "donnees" / "lac"             # 2_propre (Parquet nettoyé), 3_metier (agrégats)
SORTIES = RACINE / "sorties"
for d in (BRUTES, LAC, SORTIES, SORTIES / "graphiques", SORTIES / "ml", SORTIES / "powerbi"):
    d.mkdir(parents=True, exist_ok=True)

SAISONS = {"2022": "2022-2023", "2023": "2023-2024", "2024": "2024-2025"}
# Les 5 DRAJES du projet final ; les autres régions relèvent de l'administration centrale (AC)
ENTITES = {"Provence-Alpes-Côte d'Azur": "PAC", "Île-de-France": "IDF", "Auvergne-Rhône-Alpes": "ARA",
           "Occitanie": "OCC", "Nouvelle-Aquitaine": "NAQ"}


def _lire_env():
    """Charge le fichier .env (CLE=valeur) s'il existe, sans bibliothèque supplémentaire."""
    f = RACINE / ".env"
    if f.exists():
        for ligne in f.read_text(encoding="utf-8").splitlines():
            if "=" in ligne and not ligne.strip().startswith("#"):
                k, v = ligne.split("=", 1)
                os.environ[k.strip()] = v.strip()   # le .env du projet passe avant une ancienne variable Windows


_lire_env()


def secret(nom, defaut=None):
    """Valeur d'un réglage : secret Colab, sinon variable d'environnement / .env, sinon défaut."""
    if EN_COLAB:
        try:
            from google.colab import userdata
            return userdata.get(nom)
        except Exception:
            pass
    return os.environ.get(nom, defaut)


# ------------------------------------------------------------------ connexions
def mongo_local():
    """MongoDB Community sur le PC (port 27017)."""
    from pymongo import MongoClient
    return MongoClient(secret("MONGO_LOCAL_URI", "mongodb://localhost:27017"))["passsport"]


def mongo_atlas():
    """Cluster MongoDB Atlas (Free, 3 nœuds). URI du type mongodb+srv://user:mdp@cluster0.xxxx.mongodb.net"""
    from pymongo import MongoClient
    return MongoClient(secret("MONGO_ATLAS_URI"))[secret("MONGO_ATLAS_BASE", "passsport")]


def neo4j_aura():
    """Instance Neo4j Aura Free. URI du type neo4j+s://xxxx.databases.neo4j.io"""
    from neo4j import GraphDatabase
    # Utilisateur : celui du fichier .txt d'Aura (sur les instances récentes, c'est l'ID de l'instance, pas « neo4j »)
    # URI : neo4j+s:// en général ; neo4j+ssc:// si un antivirus inspecte le TLS sur le PC
    return GraphDatabase.driver(secret("NEO4J_URI"), auth=(secret("NEO4J_USER") or secret("NEO4J_USERNAME") or "neo4j", secret("NEO4J_PASSWORD")))


def mysql_local(base="passsport"):
    """MySQL Community 8.4 sur le PC (port 3306)."""
    import mysql.connector
    return mysql.connector.connect(host=secret("MYSQL_HOST", "localhost"), port=int(secret("MYSQL_PORT", "3306")),
                                   user=secret("MYSQL_USER", "root"), password=secret("MYSQL_PASSWORD"),
                                   database=base, allow_local_infile=True, autocommit=True)


# ------------------------------------------------------------------ Java pour Spark
def _version_java(dossier):
    """Numéro de version majeur du Java d'un dossier (11, 17, 21...), ou None."""
    import re
    import subprocess
    exe = Path(dossier) / "bin" / ("java.exe" if os.name == "nt" else "java")
    if not exe.exists():
        return None
    try:
        txt = subprocess.run([str(exe), "-version"], capture_output=True, text=True, timeout=20).stderr
        v = re.search(r'version "(\d+)(?:\.(\d+))?', txt)
        return (int(v.group(2)) if v.group(1) == "1" else int(v.group(1))) if v else None
    except Exception:
        return None


_JAVA_REGLE = None


def regler_java():
    """Spark 3.5 a besoin de Java 8, 11, 17 (ou 21). Un Java plus récent (23, 24, 25...) plante au démarrage
    avec « getSubject is not supported ». On garde JAVA_HOME s'il convient ; sinon on cherche un Java 11 ou 17
    installé (Program Files, AppData) et on l'utilise pour ce script seulement. Rien n'est modifié dans Windows."""
    global _JAVA_REGLE
    if _JAVA_REGLE:
        return _JAVA_REGLE
    bons = (8, 11, 17, 21)
    actuel = os.environ.get("JAVA_HOME")
    v = _version_java(actuel) if actuel else None
    if v not in bons:
        racines = [Path(os.environ[k]) for k in ("ProgramFiles", "ProgramW6432", "LOCALAPPDATA") if os.environ.get(k)] + [Path("/usr/lib/jvm")]
        candidats = set()
        for r in racines:
            if r.is_dir():
                candidats |= {d for d in r.glob("*/*") if d.is_dir() and any(m in d.name.lower() for m in ("jdk", "jre", "java"))}
                candidats |= {d for d in r.glob("*") if d.is_dir() and "jdk" in d.name.lower()}
        trouves = sorted(((_version_java(d), d) for d in candidats), key=lambda x: (x[0] not in (11, 17), str(x[1])))
        trouves = [(vv, d) for vv, d in trouves if vv in bons]
        if trouves:
            v, d = trouves[0]
            actuel = str(d)
            os.environ["JAVA_HOME"] = actuel
            os.environ["PATH"] = str(d / "bin") + os.pathsep + os.environ.get("PATH", "")
        else:  # dernier recours (Java 18 à 23) : réautoriser l'ancien mécanisme de sécurité dont Hadoop a besoin
            os.environ["JDK_JAVA_OPTIONS"] = (os.environ.get("JDK_JAVA_OPTIONS", "") + " -Djava.security.manager=allow").strip()
    print(f"Java pour Spark : {actuel or 'celui du PATH'} (version {v or '?'})" +
          ("" if v in bons else "  -> ATTENTION : Spark 3.5 veut Java 11 ou 17 ; installe-le ou indique son dossier dans JAVA_HOME (fichier .env)"))
    _JAVA_REGLE = (actuel, v)
    return _JAVA_REGLE


def spark_session(nom="passsport_cloud"):
    """Session Spark locale (Colab ou PC). Mémoire réglable : SPARK_MEMOIRE (4g par défaut, 2g sur un PC de 8 Go)."""
    if not EN_COLAB:
        regler_java()
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.appName(nom).master("local[*]")
             .config("spark.driver.memory", os.environ.get("SPARK_MEMOIRE", "4g"))
             .config("spark.sql.shuffle.partitions", "16")
             .config("spark.sql.session.timeZone", "Europe/Paris")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def ecrire_csv(df_pandas, nom, dossier=SORTIES):
    """CSV ';' en UTF-8 avec BOM (s'ouvre proprement dans Excel)."""
    chemin = Path(dossier) / nom
    df_pandas.to_csv(chemin, sep=";", index=False, encoding="utf-8-sig", float_format="%.4f")
    return chemin
