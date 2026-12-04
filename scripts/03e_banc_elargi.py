# -*- coding: utf-8 -*-
"""
=====================================================================
 PASS'SPORT CLOUD · TEST : BANC D'ESSAI ÉLARGI (pandas, PyArrow, Polars, Spark, MongoDB)
=====================================================================
Même traitement que le banc 03d, mesuré avec chaque outil :
  lire les 4,25 M d'activations, compter par saison et fédération, croiser avec les licences jeunes 2023.

  pandas  CSV (moteur C)        · pandas CSV (moteur PyArrow)
  pandas  Parquet               · pandas Parquet, types PyArrow (dtype_backend="pyarrow")
  PyArrow seul (dataset + group_by, sans pandas)
  Polars  CSV                   · Polars Parquet (mode paresseux : scan puis collect)
  Spark   CSV · Spark Parquet   (option --spark)
  MongoDB : $group dans la base · find() vers pandas · find() vers PyArrow (pymongoarrow, si installé)   (option --mongo)

Chaque mesure est faite 3 fois ; on garde la médiane (la première lecture remplit le cache disque).
Rien n'est modifié : résultat dans sorties/test_pandas/banc_elargi.csv.

Lancement :
  python scripts/03e_banc_elargi.py                   (pandas, PyArrow, Polars : ≈ 2 min)
  python scripts/03e_banc_elargi.py --spark --mongo   (tout : ≈ 5 min ; MongoDB local doit tourner)
"""
import statistics
import sys
import time

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.dataset as ds

from commun import BRUTES, LAC, SORTIES, ecrire_csv

PROPRE = LAC / "2_propre"
SORTIE = SORTIES / "test_pandas"; SORTIE.mkdir(parents=True, exist_ok=True)
CSV = sorted((BRUTES / "passsport").glob("activations_*.csv"))
REPET = 3
mesures = []


def chrono(outil, variante, f):
    temps = []
    for _ in range(REPET):
        t = time.perf_counter(); n = f(); temps.append(time.perf_counter() - t)
    med = statistics.median(temps)
    mesures.append({"outil": outil, "variante": variante, "secondes_mediane": round(med, 2),
                    "secondes_min": round(min(temps), 2), "lignes_resultat": n})
    print(f"  {outil:8s} {variante:38s} {med:7.2f} s   ({n} lignes)")


lic23 = (ds.dataset(str(PROPRE / "licences"), partitioning="hive").to_table(columns=["millesime", "code_fede", "jeunes_5_19"])
         .to_pandas())
lic23 = lic23[lic23.millesime == 2023].groupby("code_fede", as_index=False).jeunes_5_19.sum()
corr = pd.read_csv(SORTIES / "correspondance_federations.csv", sep=";", dtype=str, encoding="utf-8-sig")[["federation", "code_fede"]]


# ------------------------------------------------------------------ pandas
def pandas_csv(moteur):
    def f():
        morceaux = []
        for fi in CSV:
            d = pd.read_csv(fi, usecols=["federation"], dtype=str, engine=moteur)
            d["saison"] = fi.stem[-4:]
            morceaux.append(d)
        a = pd.concat(morceaux)
        a["federation"] = a.federation.str.strip().str.replace(r"\s+", " ", regex=True)
        g = a.groupby(["saison", "federation"], as_index=False).size().merge(corr, on="federation", how="left")
        return len(g.merge(lic23, on="code_fede", how="left"))
    return f


def pandas_parquet(backend=None):
    def f():
        kw = {"dtype_backend": backend} if backend else {}
        a = pd.read_parquet(PROPRE / "activations", columns=["saison", "code_fede"], **kw)
        g = a.groupby(["saison", "code_fede"], as_index=False, observed=True, dropna=False).size()
        return len(g.merge(lic23.astype({"code_fede": g.code_fede.dtype}) if backend else lic23, on="code_fede", how="left"))
    return f


# ------------------------------------------------------------------ PyArrow seul
lic_pa = pa.Table.from_pandas(lic23, preserve_index=False)
lic_pa = lic_pa.set_column(0, "code_fede", lic_pa.column("code_fede").cast(pa.string()))


def pyarrow_seul():
    t = ds.dataset(str(PROPRE / "activations"), partitioning="hive").to_table(columns=["saison", "code_fede"])
    t = t.cast(pa.schema([("saison", pa.string()), ("code_fede", pa.string())]))
    g = t.group_by(["saison", "code_fede"], use_threads=True).aggregate([("code_fede", "count", pc.CountOptions(mode="all"))])
    return g.join(lic_pa, "code_fede", join_type="left outer").num_rows


# ------------------------------------------------------------------ Polars
try:
    import polars as pl
except ImportError:
    pl = None
    print("Polars n'est pas installé : pip install polars (les mesures Polars sont sautées)")

if pl is not None:
    lic_pl = pl.from_pandas(lic23)
    corr_pl = pl.from_pandas(corr)

    def polars_csv():
        morceaux = [pl.scan_csv(fi, infer_schema=False).select("federation").with_columns(pl.lit(fi.stem[-4:]).alias("saison")) for fi in CSV]
        a = pl.concat(morceaux).with_columns(pl.col("federation").str.strip_chars().str.replace_all(r"\s+", " "))
        g = a.group_by(["saison", "federation"]).len().join(corr_pl.lazy(), on="federation", how="left")
        return g.join(lic_pl.lazy(), on="code_fede", how="left").collect().height

    def polars_parquet():
        a = pl.scan_parquet(str(PROPRE / "activations" / "**" / "*.parquet"), hive_partitioning=True).select(["saison", "code_fede"])
        g = a.group_by(["saison", "code_fede"]).len()
        return g.join(lic_pl.lazy(), on="code_fede", how="left").collect().height

print(f"Banc d'essai élargi : médiane de {REPET} mesures")
chrono("pandas", "CSV, moteur C (par défaut)", pandas_csv("c"))
chrono("pandas", "CSV, moteur PyArrow", pandas_csv("pyarrow"))
chrono("pandas", "Parquet", pandas_parquet())
chrono("pandas", "Parquet, types PyArrow", pandas_parquet("pyarrow"))
chrono("PyArrow", "Parquet, sans pandas", pyarrow_seul)
if pl is not None:
    chrono("Polars", "CSV (scan paresseux)", polars_csv)
    chrono("Polars", "Parquet (scan paresseux)", polars_parquet)

# ------------------------------------------------------------------ Spark (option)
if "--spark" in sys.argv:
    from pyspark.sql import functions as F
    from commun import regler_java, spark_session
    regler_java()   # Java 11 ou 17 pour Spark, choisi avant de chronométrer le démarrage
    t = time.perf_counter(); spark = spark_session("banc_elargi"); spark.range(1).count()
    mesures.append({"outil": "Spark", "variante": "démarrage de la JVM (une fois)", "secondes_mediane": round(time.perf_counter() - t, 2),
                    "secondes_min": None, "lignes_resultat": None})
    lic_s = spark.createDataFrame(lic23)

    def spark_parquet():
        a = spark.read.parquet(str(PROPRE / "activations"))
        return a.groupBy("saison", "code_fede").count().join(lic_s, "code_fede", "left").count()

    def spark_csv():
        a = (spark.read.option("header", True).option("multiLine", True).option("escape", '"').csv(str(BRUTES / "passsport" / "activations_*.csv"))
             .withColumn("saison", F.regexp_extract(F.input_file_name(), r"activations_(\d{4})", 1))
             .withColumn("federation", F.regexp_replace(F.trim("federation"), r"\s+", " ")))
        corr_s = spark.createDataFrame(corr.fillna(""))
        return a.groupBy("saison", "federation").count().join(corr_s, "federation", "left").join(lic_s, "code_fede", "left").count()

    chrono("Spark", "CSV", spark_csv)
    chrono("Spark", "Parquet", spark_parquet)
    spark.stop()

# ------------------------------------------------------------------ MongoDB (option)
if "--mongo" in sys.argv:
    from commun import mongo_local
    db = mongo_local()

    def mongo_group():
        res = list(db.activations.aggregate([{"$group": {"_id": {"saison": "$saison", "code_fede": "$code_fede"}, "n": {"$sum": 1}}}], allowDiskUse=True))
        g = pd.DataFrame([{**r["_id"], "n": r["n"]} for r in res])
        return len(g.merge(lic23, on="code_fede", how="left"))

    def mongo_pandas():
        a = pd.DataFrame(list(db.activations.find({}, {"_id": 0, "saison": 1, "code_fede": 1})))
        g = a.groupby(["saison", "code_fede"], as_index=False, dropna=False).size()
        return len(g.merge(lic23, on="code_fede", how="left"))

    chrono("MongoDB", "$group dans la base", mongo_group)
    chrono("MongoDB", "find() puis pandas", mongo_pandas)
    try:
        from pymongoarrow.api import find_arrow_all
        from pymongoarrow.schema import Schema

        def mongo_arrow():
            t = find_arrow_all(db.activations, {}, schema=Schema({"saison": pa.string(), "code_fede": pa.string()}))
            g = t.group_by(["saison", "code_fede"]).aggregate([("saison", "count")])
            return g.join(lic_pa, "code_fede", join_type="left outer").num_rows
        chrono("MongoDB", "find() vers PyArrow (pymongoarrow)", mongo_arrow)
    except ImportError:
        print("  pymongoarrow n'est pas installé : pip install pymongoarrow (mesure sautée)")

res = pd.DataFrame(mesures)
ecrire_csv(res, "banc_elargi.csv", SORTIE)
print("\nRésultat écrit dans sorties/test_pandas/banc_elargi.csv")
