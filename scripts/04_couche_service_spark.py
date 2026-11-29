# -*- coding: utf-8 -*-
"""
=====================================================================
 PASS'SPORT CLOUD · ÉTAPE 2e : COUCHE DE SERVICE (Spark) POUR LES 3 BASES ET LE ML
=====================================================================
À partir de la couche propre (Parquet), prépare ce que chaque base va recevoir :

  service/communes        1 document par commune, saisons et licences imbriquées   -> MongoDB Atlas
  service/departements    1 ligne par département (population, ARS, pass par saison) -> Atlas, Neo4j, MySQL
  service/federations     1 ligne par fédération (pass par saison, licences jeunes)  -> Atlas, Neo4j, MySQL
  service/dep_fede        pass et licences par département x fédération x saison     -> Neo4j (relations)
  service/ml_communes     variables par commune pour le machine learning             -> notebook ML

Lancement : python scripts/04_couche_service_spark.py   (≈ 1 min)
"""
import time

from pyspark.sql import functions as F, Window

import pandas as pd

from commun import BRUTES, LAC, ENTITES, spark_session

t0 = time.time()
spark = spark_session("04_service")
PROPRE, SERVICE = LAC / "2_propre", LAC / "3_metier" / "service"
act = spark.read.parquet(str(PROPRE / "activations")).cache()
lic = spark.read.parquet(str(PROPRE / "licences"))
clubs = spark.read.parquet(str(PROPRE / "clubs"))
pop = spark.read.parquet(str(PROPRE / "population"))
ars = spark.read.parquet(str(PROPRE / "ars"))
# Communes ayant au moins un quartier prioritaire (liste officielle 2024, même règle que 03_indicateurs_spark.py)
qpv = pd.read_csv(BRUTES / "referentiels" / "listeqp2024-cog2025.csv", sep=";", dtype=str)
qpv["code_commune"] = qpv.insee_com.str.replace(r'[="]', "", regex=True).str.zfill(5)
com_qpv = spark.createDataFrame(qpv[["code_commune"]].drop_duplicates()).withColumn("qpv_2024", F.lit(True))


def ecrire(df, nom):
    df.write.mode("overwrite").parquet(str(SERVICE / nom))
    n = spark.read.parquet(str(SERVICE / nom)).count()
    print(f"  {nom} : {n:,} lignes".replace(",", " "))


# ------------------------------------------------------------------ Région et entité de chaque département (la plus fréquente dans les activations)
w = Window.partitionBy("dep").orderBy(F.desc("n"))
dep_region = (act.filter(F.col("dep").isNotNull()).groupBy("dep", "region", "departement").agg(F.count("*").alias("n"))
              .withColumn("r", F.row_number().over(w)).filter("r = 1").drop("r", "n"))
carte_entite = F.create_map(*[x for k, v in ENTITES.items() for x in (F.lit(k), F.lit(v))])
dep_region = dep_region.withColumn("code_entite", F.coalesce(carte_entite[F.col("region")], F.lit("AC")))

# ------------------------------------------------------------------ Agrégats par commune et saison
indic = [F.count("*").alias("activations"),
         F.sum((F.col("sexe") == "F").cast("int")).alias("filles"),
         F.sum((F.col("tranche") == "6-13 ans").cast("int")).alias("a_6_13"),
         F.sum((F.col("tranche") == "14-17 ans").cast("int")).alias("a_14_17"),
         F.sum((F.col("tranche") == "18-30 ans").cast("int")).alias("a_18_30")]
com_saison = act.filter(F.col("code_commune").isNotNull()).groupBy("code_commune", "saison").agg(*indic)

# Top 3 fédérations de chaque commune et saison (tableau imbriqué dans le document)
cf = act.filter(F.col("code_commune").isNotNull()).groupBy("code_commune", "saison", "federation_court").count()
w2 = Window.partitionBy("code_commune", "saison").orderBy(F.desc("count"), "federation_court")
top = (cf.withColumn("rang", F.row_number().over(w2)).filter("rang <= 3")
       .groupBy("code_commune", "saison")
       .agg(F.sort_array(F.collect_list(F.struct("rang", F.col("federation_court").alias("federation"), F.col("count").alias("activations")))).alias("top_federations")))
com_saison = com_saison.join(top, ["code_commune", "saison"], "left")
saisons_imbriquees = com_saison.groupBy("code_commune").agg(
    F.sort_array(F.collect_list(F.struct("saison", "activations", "filles", "a_6_13", "a_14_17", "a_18_30", "top_federations"))).alias("saisons"))

# Licences jeunes et clubs par commune et millésime
lic_c = lic.groupBy("code_commune", "millesime").agg(
    F.sum("jeunes_5_19").alias("jeunes_5_19"), F.sum("jeunes_f_5_19").alias("jeunes_f_5_19"),
    F.sum("total").alias("licences"))
clu_c = clubs.groupBy("code_commune", "millesime").agg(F.sum("clubs").alias("clubs"))
lc = lic_c.join(clu_c, ["code_commune", "millesime"], "full")
lic_imb = lc.groupBy("code_commune").agg(
    F.sort_array(F.collect_list(F.struct(F.col("millesime").cast("int").alias("annee"), "licences", "jeunes_5_19", "jeunes_f_5_19", "clubs"))).alias("licences"))

communes = (pop.join(dep_region.select("dep", "region", "code_entite"), "dep", "left")
            .join(saisons_imbriquees, "code_commune", "left").join(lic_imb, "code_commune", "left")
            .join(com_qpv, "code_commune", "left").withColumn("a_qpv", F.coalesce("qpv_2024", F.lit(False)))
            .select(F.col("code_commune").alias("_id"), F.col("libelle_commune").alias("nom"), "dep", "region", "code_entite",
                    F.struct("pop_6_13", "pop_14_17", "pop_5_19", "pop_totale").alias("population"),
                    "a_qpv", "saisons", "licences"))
print("Couche de service")
ecrire(communes, "communes")

# ------------------------------------------------------------------ Départements
ars24 = ars.filter(F.col("annee") == "2024").select("dep", "nom_dep", F.col("enfants_estimes").alias("enfants_ars_2024"), F.col("foyers").alias("foyers_ars_2024"))
dep_pass = act.groupBy("dep").pivot("saison", list(["2022-2023", "2023-2024", "2024-2025"])).count()
for s in ["2022-2023", "2023-2024", "2024-2025"]:
    dep_pass = dep_pass.withColumnRenamed(s, "pass_" + s[:4])
# Pass « ARS » : 6-17 ans venus par la CAF ou la MSA, numérateur du taux de recours (même règle que 03_indicateurs_spark.py)
dep_ars = (act.filter((F.col("saison") == "2024-2025") & F.col("age").between(6, 17) & F.col("organisme").isin("CAF", "MSA"))
           .groupBy("dep").agg(F.count("*").alias("pass_ars_2024")))
dep_pass = dep_pass.join(dep_ars, "dep", "left")
departements = (pop.groupBy("dep").agg(F.sum("pop_6_13").alias("pop_6_13"), F.sum("pop_14_17").alias("pop_14_17"), F.sum("pop_5_19").alias("pop_5_19"),
                                       F.sum("pop_totale").alias("pop_totale"), F.count("*").alias("nb_communes"))
                .join(dep_region, "dep", "left").join(ars24, "dep", "left").join(dep_pass, "dep", "left")
                .withColumn("nom", F.coalesce("nom_dep", "departement")).drop("nom_dep", "departement"))
ecrire(departements, "departements")

# ------------------------------------------------------------------ Fédérations
fed_pass = act.filter(F.col("code_fede").isNotNull()).groupBy("code_fede").pivot("saison", ["2022-2023", "2023-2024", "2024-2025"]).count()
for s in ["2022-2023", "2023-2024", "2024-2025"]:
    fed_pass = fed_pass.withColumnRenamed(s, "pass_" + s[:4])
fed_lic = lic.groupBy("code_fede").pivot("millesime", [2019, 2023]).agg(F.sum("jeunes_5_19"))
fed_lic = fed_lic.withColumnRenamed("2019", "licences_jeunes_2019").withColumnRenamed("2023", "licences_jeunes_2023")
noms = lic.filter("millesime = 2023").groupBy("code_fede").agg(F.first("federation_court").alias("nom"))
federations = noms.join(fed_pass, "code_fede", "full").join(fed_lic, "code_fede", "left")
ecrire(federations, "federations")

# ------------------------------------------------------------------ Département x fédération x saison (relations du graphe)
df_pass = act.filter(F.col("code_fede").isNotNull() & F.col("dep").isNotNull()).groupBy("dep", "code_fede", "saison").agg(
    F.count("*").alias("pass"), F.sum((F.col("sexe") == "F").cast("int")).alias("filles"))
df_lic = (lic.filter("millesime = 2023").withColumn("dep", F.col("dep_lic")).groupBy("dep", "code_fede")
          .agg(F.sum("jeunes_5_19").alias("licences_jeunes_2023")))
ecrire(df_pass.join(df_lic, ["dep", "code_fede"], "left"), "dep_fede")

# ------------------------------------------------------------------ Variables du machine learning (communes d'au moins 100 jeunes de 6 à 17 ans)
a = act.groupBy("code_commune").pivot("saison", ["2022-2023", "2024-2025"]).agg(F.count("*"))
a = a.withColumnRenamed("2022-2023", "pass_2022").withColumnRenamed("2024-2025", "pass_2024")
f24 = act.filter("saison = '2024-2025'").groupBy("code_commune").agg(F.avg((F.col("sexe") == "F").cast("int")).alias("part_filles_pass"))
l23 = (lic_c.filter("millesime = 2023").select("code_commune", F.col("jeunes_5_19").alias("lic_jeunes_2023"))
       .join(com_qpv, "code_commune", "full").withColumn("a_qpv", F.col("qpv_2024")).drop("qpv_2024"))
l19 = lic_c.filter("millesime = 2019").select("code_commune", F.col("jeunes_5_19").alias("lic_jeunes_2019"))
c23 = clu_c.filter("millesime = 2023").select("code_commune", F.col("clubs").alias("clubs_2023"))
ars_dep = departements.select("dep", (F.col("enfants_ars_2024") / (F.col("pop_6_13") + F.col("pop_14_17"))).alias("taux_ars_dep"))
ml = (pop.join(a, "code_commune", "left").join(f24, "code_commune", "left").join(l23, "code_commune", "left")
      .join(l19, "code_commune", "left").join(c23, "code_commune", "left").join(ars_dep, "dep", "left")
      .fillna(0, ["pass_2022", "pass_2024", "lic_jeunes_2023", "lic_jeunes_2019", "clubs_2023"])
      .withColumn("a_qpv", F.coalesce(F.col("a_qpv").cast("int"), F.lit(0)))
      .withColumn("pop_6_17", F.col("pop_6_13") + F.col("pop_14_17"))
      .filter("pop_6_17 >= 100")
      .withColumn("pass_pour_1000", 1000 * F.col("pass_2024") / F.col("pop_6_17"))
      .withColumn("licences_pour_100", 100 * F.col("lic_jeunes_2023") / F.col("pop_5_19"))
      .withColumn("clubs_pour_1000", 1000 * F.col("clubs_2023") / F.col("pop_5_19"))
      .withColumn("evolution_pass", (F.col("pass_2024") + 1) / (F.col("pass_2022") + 1))
      .withColumn("evolution_licences", (F.col("lic_jeunes_2023") + 1) / (F.col("lic_jeunes_2019") + 1))
      .withColumn("part_14_17", F.col("pop_14_17") / F.col("pop_6_17"))
      .select("code_commune", "libelle_commune", "dep", "pop_6_13", "pop_14_17", "pop_6_17", "pop_5_19", "pop_totale",
              "pass_2022", "pass_2024", "lic_jeunes_2019", "lic_jeunes_2023", "clubs_2023", "a_qpv", "taux_ars_dep",
              "part_filles_pass", "pass_pour_1000", "licences_pour_100", "clubs_pour_1000", "evolution_pass",
              "evolution_licences", "part_14_17"))
ecrire(ml, "ml_communes")
print(f"Terminé en {time.time() - t0:.0f} s")
spark.stop()
