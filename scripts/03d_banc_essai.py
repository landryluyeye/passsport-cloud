# -*- coding: utf-8 -*-
"""
=====================================================================
 PASS'SPORT CLOUD · ÉTAPE 2 (bonus) : BANC D'ESSAI pandas / Spark, CSV / Parquet
=====================================================================
Même traitement, mesuré quatre fois : lire les 4,25 M d'activations, compter par saison et fédération,
puis croiser avec les licences jeunes 2023 par fédération.
  pandas + CSV · pandas + Parquet · Spark + CSV · Spark + Parquet
Le résultat est présenté tel quel : sur un seul PC et quelques millions de lignes, pandas peut être aussi rapide.
Lancement : python scripts/03d_banc_essai.py   (≈ 2 à 3 min)
"""
import time

import sys

import pandas as pd
from pyspark.sql import functions as F

from commun import BRUTES, LAC, spark_session, ecrire_csv


def memoire_max_mo():
    """Pic de mémoire du processus Python, en Mo (Windows, Linux et Mac)."""
    try:
        import resource  # Linux et Mac seulement
        pic = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return round(pic / 1024 / (1024 if sys.platform == "darwin" else 1))
    except ImportError:  # Windows : API PeakWorkingSetSize
        import ctypes
        from ctypes import wintypes

        class Compteurs(ctypes.Structure):
            _fields_ = [("cb", wintypes.DWORD), ("PageFaultCount", wintypes.DWORD),
                        ("PeakWorkingSetSize", ctypes.c_size_t), ("WorkingSetSize", ctypes.c_size_t),
                        ("QuotaPeakPagedPoolUsage", ctypes.c_size_t), ("QuotaPagedPoolUsage", ctypes.c_size_t),
                        ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t), ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                        ("PagefileUsage", ctypes.c_size_t), ("PeakPagefileUsage", ctypes.c_size_t)]
        try:
            c = Compteurs()
            c.cb = ctypes.sizeof(c)
            k32 = ctypes.windll.kernel32
            k32.GetCurrentProcess.restype = wintypes.HANDLE
            psapi = ctypes.windll.psapi
            psapi.GetProcessMemoryInfo.argtypes = [wintypes.HANDLE, ctypes.POINTER(Compteurs), wintypes.DWORD]
            psapi.GetProcessMemoryInfo(k32.GetCurrentProcess(), ctypes.byref(c), c.cb)
            return round(c.PeakWorkingSetSize / 1024 / 1024)
        except Exception:  # mesure facultative : ne jamais faire échouer le banc
            return None


PROPRE = LAC / "2_propre"
mesures = []


def chrono(outil, fmt, f):
    t = time.time(); n = f(); d = time.time() - t
    mesures.append({"outil": outil, "format": fmt, "secondes": round(d, 1), "lignes_resultat": n})
    print(f"  {outil:7s} {fmt:8s} {d:6.1f} s  ({n} lignes)")


lic23 = pd.read_parquet(PROPRE / "licences" / "millesime=2023", columns=["code_fede", "jeunes_5_19"]).groupby("code_fede", as_index=False).sum()
corr = pd.read_csv(BRUTES.parents[1] / "sorties" / "correspondance_federations.csv", sep=";", dtype=str, encoding="utf-8-sig")


def pandas_csv():
    morceaux = []
    for f in sorted((BRUTES / "passsport").glob("activations_*.csv")):
        d = pd.read_csv(f, usecols=["federation"], dtype=str)
        d["saison"] = f.stem[-4:]
        morceaux.append(d)
    a = pd.concat(morceaux)
    a["federation"] = a.federation.str.strip().str.replace(r"\s+", " ", regex=True)
    g = a.groupby(["saison", "federation"], as_index=False).size().merge(corr[["federation", "code_fede"]], on="federation", how="left")
    return len(g.merge(lic23, on="code_fede", how="left"))


def pandas_parquet():
    a = pd.read_parquet(PROPRE / "activations", columns=["saison", "code_fede"])
    g = a.groupby(["saison", "code_fede"], as_index=False, observed=True).size()
    return len(g.merge(lic23, on="code_fede", how="left"))


spark = spark_session("04_banc")
lic_s = spark.createDataFrame(lic23)


def spark_csv():
    a = (spark.read.option("header", True).option("multiLine", True).option("escape", '"').csv(str(BRUTES / "passsport" / "activations_*.csv"))
         .withColumn("saison", F.regexp_extract(F.input_file_name(), r"activations_(\d{4})", 1))
         .withColumn("federation", F.regexp_replace(F.trim("federation"), r"\s+", " ")))
    corr_s = spark.createDataFrame(corr[["federation", "code_fede"]].fillna(""))
    return a.groupBy("saison", "federation").count().join(corr_s, "federation", "left").join(lic_s, "code_fede", "left").count()


def spark_parquet():
    a = spark.read.parquet(str(PROPRE / "activations"))
    return a.groupBy("saison", "code_fede").count().join(lic_s, "code_fede", "left").count()


print("Banc d'essai (une exécution à froid puis une mesurée pour Spark)")
spark_parquet()  # démarrage de la JVM et des exécuteurs, non mesuré
for outil, fmt, f in [("pandas", "CSV", pandas_csv), ("pandas", "Parquet", pandas_parquet), ("Spark", "CSV", spark_csv), ("Spark", "Parquet", spark_parquet)]:
    chrono(outil, fmt, f)
mesures.append({"outil": "pandas", "format": "mémoire max (Mo)", "secondes": None,
                "lignes_resultat": memoire_max_mo()})
ecrire_csv(pd.DataFrame(mesures), "banc_essai.csv")
spark.stop()
