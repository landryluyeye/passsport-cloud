# -*- coding: utf-8 -*-
"""
=====================================================================
 PASS'SPORT CLOUD · 12 : TRAITEMENT PARALLÈLE ET MINI-CLUSTER SPARK
=====================================================================
Même calcul que le script 03 (activations par saison et fédération, part des filles), lancé avec :
  local[1]  : 1 cœur, aucun parallélisme
  local[2]  : 2 cœurs
  local[4]  : 4 cœurs
  local[*]  : tous les cœurs du PC (ce que fait le projet)
  cluster   : un vrai cluster Spark « standalone » (1 maître + 2 travailleurs), option --cluster

On mesure le temps (médiane de 3), le nombre de partitions (morceaux de données) et on vérifie que le total reste 4 251 995.
Données lues : les 3 CSV bruts (le plus lourd, là où le parallélisme se voit) puis le Parquet.

Lancement :
  python scripts/12_traitement_parallele.py                                  (modes locaux, ≈ 3 à 6 min)
  python scripts/12_traitement_parallele.py --cluster spark://localhost:7077 (après avoir démarré le cluster, voir docs)
Résultat : sorties/parallele/temps_parallele.csv
Interfaces web pendant le calcul : http://localhost:4040 (le travail en cours), http://localhost:8080 (le maître du cluster)
"""
import os
import statistics
import sys
import time

import pandas as pd

from commun import BRUTES, LAC, SORTIES, ecrire_csv, regler_java

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


regler_java()   # Java 11 ou 17 pour Spark (évite « getSubject is not supported » avec un Java trop récent)
from pyspark.sql import SparkSession, functions as F  # noqa: E402

SORTIE = SORTIES / "parallele"; SORTIE.mkdir(parents=True, exist_ok=True)
CSV = str(BRUTES / "passsport" / "activations_*.csv")
PARQUET = str(LAC / "2_propre" / "activations")
REPET = 3
ATTENDU = 4_251_995

modes = ["local[1]", "local[2]", "local[4]", "local[*]"]
if "--cluster" in sys.argv:
    modes.append(sys.argv[sys.argv.index("--cluster") + 1])


def session(master):
    b = (SparkSession.builder.appName(f"parallele {master}").master(master)
         .config("spark.sql.shuffle.partitions", "16")
         .config("spark.ui.showConsoleProgress", "false"))
    if master.startswith("spark://"):
        # 2 travailleurs : chacun reçoit un exécuteur de 2 cœurs et 1,5 Go
        b = b.config("spark.executor.memory", "1500m").config("spark.executor.cores", "2").config("spark.cores.max", "4")
    else:
        b = b.config("spark.driver.memory", os.environ.get("SPARK_MEMOIRE", "4g"))
    s = b.getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    return s


def calcul_csv(spark):
    a = (spark.read.option("header", True).option("multiLine", True).option("escape", '"').csv(CSV)
         .withColumn("saison", F.regexp_extract(F.input_file_name(), r"activations_(\d{4})", 1))
         .withColumn("federation", F.regexp_replace(F.trim("federation"), r"\s+", " ")))
    g = a.groupBy("saison", "federation").agg(F.count("*").alias("n"), F.avg((F.col("beneficiaire_sexe") == "F").cast("int")).alias("part_filles"))
    return a.rdd.getNumPartitions(), int(g.agg(F.sum("n")).first()[0])


def calcul_parquet(spark):
    a = spark.read.parquet(PARQUET)
    g = a.groupBy("saison", "code_fede").agg(F.count("*").alias("n"))
    return a.rdd.getNumPartitions(), int(g.agg(F.sum("n")).first()[0])


mesures = []
print(f"Traitement parallèle : médiane de {REPET} mesures, total attendu {ATTENDU:,}".replace(",", " "))
for m in modes:
    t = time.perf_counter(); spark = session(m); spark.range(1).count(); demarrage = time.perf_counter() - t
    coeurs = spark.sparkContext.defaultParallelism
    print(f"\n{m}  ({coeurs} tâches en parallèle, démarrage {demarrage:.1f} s)")
    for nom, f in [("CSV bruts (3 saisons)", calcul_csv), ("Parquet (lac 2_propre)", calcul_parquet)]:
        temps = []
        for _ in range(REPET):
            t = time.perf_counter(); parts, total = f(spark); temps.append(time.perf_counter() - t)
        med = statistics.median(temps)
        ok = "OK" if total == ATTENDU else f"ÉCART ({total})"
        print(f"  {nom:24s} {med:7.2f} s   {parts:3d} partitions   total {total:,}  {ok}".replace(",", " "))
        mesures.append({"mode": m, "taches_paralleles": coeurs, "donnees": nom, "secondes_mediane": round(med, 2),
                        "partitions": parts, "total": total, "controle": ok, "demarrage_s": round(demarrage, 1)})
    spark.stop()

res = pd.DataFrame(mesures)
base = res[res["mode"] == "local[1]"].set_index("donnees")["secondes_mediane"]
res["acceleration_vs_1_coeur"] = res.apply(lambda r: round(base[r.donnees] / r.secondes_mediane, 2), axis=1)
ecrire_csv(res, "temps_parallele.csv", SORTIE)
print("\n" + res[["mode", "donnees", "secondes_mediane", "acceleration_vs_1_coeur", "controle"]].to_string(index=False))
print("\nRésultat écrit dans sorties/parallele/temps_parallele.csv")
