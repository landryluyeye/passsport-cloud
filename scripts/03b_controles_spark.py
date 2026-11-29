# -*- coding: utf-8 -*-
"""
=====================================================================
 PASS'SPORT CLOUD · ÉTAPE 2c : CONTRÔLE DE COHÉRENCE (6 règles, Spark)
=====================================================================
L'open data ne dit pas quel pass est frauduleux : pas d'identifiant, pas de résultat de contrôle.
On applique donc, comme un contrôle interne, six règles qui repèrent les activations qui
MÉRITERAIENT une vérification. Le résultat est un TAUX D'ANOMALIES, pas un taux de fraude.

  R1 Âge hors règle          âge incompatible avec l'organisme (CAF/MSA 6-30 ans, CNOUS-CROUS 16-28 ans)
  R2 Activation tardive      activation après le 31 janvier de la saison (codes valables jusqu'au 31 décembre ;
                             un mois de tolérance pour la saisie par le club)
  R3 Sur-recours local       commune où les pass 6-17 ans dépassent 60 % des jeunes de 6-17 ans (≥ 50 jeunes)
  R4 Fédération absente      fédération sans aucun club dans le département (recensement des clubs 2023)
  R5 Pic atypique            jour où une commune active plus de 10 fois ce que prévoit la courbe nationale (et ≥ 30)
  R6 Lignes identiques       au moins 5 activations strictement identiques le même jour (âge, sexe, organisme,
                             fédération, commune) : saisie groupée d'un club ou doublon, à vérifier

Sorties : sorties/coherence_*.csv, donnees/lac/3_metier/anomalies, et la passerelle vers le projet final
(sorties/pour_projet_final/anomalies_par_mois.csv, colonnes code_entite;scenario;mois;nb_alertes).
Lancement : python scripts/03b_controles_spark.py   (≈ 1 min)
"""
import time

import pandas as pd
from pyspark.sql import functions as F, Window

from commun import LAC, SORTIES, spark_session, ecrire_csv

SEUIL_R3, POP_MIN_R3 = 0.60, 50
RATIO_R5, MIN_R5 = 10, 30
MIN_R6 = 5

t0 = time.time()
spark = spark_session("03_coherence")
PROPRE, METIER = LAC / "2_propre", LAC / "3_metier"
act = spark.read.parquet(str(PROPRE / "activations")).cache()
pop = spark.read.parquet(str(PROPRE / "population"))
clubs = spark.read.parquet(str(PROPRE / "clubs")).filter(F.col("millesime") == 2023)
total = act.count()

# R1 · âge hors règle
r1 = act.withColumn("R1", (F.col("organisme").isin("CAF", "MSA") & ~F.col("age").between(6, 30)) |
                    ((F.col("organisme") == "CNOUS-CROUS") & ~F.col("age").between(16, 28)))
# R2 · activation tardive : après le 31 janvier de l'année de fin de saison
fin = F.to_date(F.concat(F.substring("saison", 6, 4), F.lit("-01-31")))
r2 = r1.withColumn("R2", F.col("date_activation") > fin)

# R3 · sur-recours communal
com = (act.filter(F.col("age").between(6, 17)).groupBy("saison", "code_commune").count()
       .join(pop.select("code_commune", (F.col("pop_6_13") + F.col("pop_14_17")).alias("pop_6_17")), "code_commune")
       .filter(F.col("pop_6_17") >= POP_MIN_R3)
       .withColumn("taux", F.col("count") / F.col("pop_6_17")))
com_r3 = com.filter(F.col("taux") > SEUIL_R3).select("saison", "code_commune", F.lit(True).alias("R3"))
r3 = r2.join(F.broadcast(com_r3), ["saison", "code_commune"], "left").fillna({"R3": False})

# R4 · fédération sans club dans le département
dep_fede = clubs.filter(F.col("clubs") > 0).select(F.col("dep_lic").alias("dep"), "code_fede").distinct().withColumn("club_present", F.lit(True))
r4 = (r3.join(F.broadcast(dep_fede), ["dep", "code_fede"], "left")
      .withColumn("R4", F.col("code_fede").isNotNull() & F.col("dep").isNotNull() & F.col("club_present").isNull()).drop("club_present"))

# R5 · pic journalier atypique : on compare chaque jour d'une commune à ce qu'elle « devrait » faire si elle
# suivait la courbe nationale (forte saisonnalité de rentrée) : attendu = total commune x part nationale du jour
jour = act.groupBy("saison", "code_commune", "date_activation").count()
nat = act.groupBy("saison", "date_activation").count().withColumnRenamed("count", "n_nat")
nat = nat.withColumn("part_jour", F.col("n_nat") / F.sum("n_nat").over(Window.partitionBy("saison")))
jour = (jour.join(F.broadcast(nat), ["saison", "date_activation"])
        .withColumn("total_commune", F.sum("count").over(Window.partitionBy("saison", "code_commune")))
        .withColumn("attendu", F.col("total_commune") * F.col("part_jour")))
pics = jour.filter((F.col("count") >= MIN_R5) & (F.col("count") > RATIO_R5 * F.col("attendu"))) \
           .select("saison", "code_commune", "date_activation", F.lit(True).alias("R5"))
r5 = r4.join(F.broadcast(pics), ["saison", "code_commune", "date_activation"], "left").fillna({"R5": False})

# R6 · lignes identiques le même jour
cle6 = ["saison", "date_activation", "age", "sexe", "organisme", "federation", "code_commune"]
r6 = r5.withColumn("n_identiques", F.count("*").over(Window.partitionBy(*cle6))).withColumn("R6", F.col("n_identiques") >= MIN_R6)

regles = ["R1", "R2", "R3", "R4", "R5", "R6"]
anom = r6.withColumn("nb_regles", sum(F.col(r).cast("int") for r in regles)).withColumn("mois", F.date_format("date_activation", "yyyy-MM"))
anom.select("ligne_id", "saison", "mois", "code_entite", "region", "dep", "code_commune", "federation_court", "age", "organisme", *regles, "nb_regles") \
    .write.mode("overwrite").parquet(str(METIER / "anomalies"))
anom = spark.read.parquet(str(METIER / "anomalies")).cache()

LIB = {"R1": "R1 Âge hors règle", "R2": "R2 Activation tardive", "R3": "R3 Sur-recours local",
       "R4": "R4 Fédération absente du département", "R5": "R5 Pic journalier atypique", "R6": "R6 Lignes identiques (≥ 5)"}
syn = anom.agg(*[F.sum(F.col(r).cast("int")).alias(r) for r in regles], F.sum((F.col("nb_regles") > 0).cast("int")).alias("au_moins_une"),
               F.sum((F.col("nb_regles") > 1).cast("int")).alias("plusieurs")).first().asDict()
lignes = [{"regle": LIB[r], "activations": syn[r], "taux_pct": round(100 * syn[r] / total, 2)} for r in regles]
lignes.append({"regle": "Au moins une règle", "activations": syn["au_moins_une"], "taux_pct": round(100 * syn["au_moins_une"] / total, 2)})
# Deux niveaux : règles « réglementaires » (R1 à R4) et signaux de saisie groupée par les clubs (R5, R6)
n14 = anom.filter(F.col("R1") | F.col("R2") | F.col("R3") | F.col("R4")).count()
lignes.append({"regle": "Anomalies réglementaires (R1 à R4)", "activations": n14, "taux_pct": round(100 * n14 / total, 2)})
n56 = anom.filter(F.col("R5") | F.col("R6")).count()
lignes.append({"regle": "Signaux de saisie groupée (R5 ou R6)", "activations": n56, "taux_pct": round(100 * n56 / total, 2)})
lignes.append({"regle": "Plusieurs règles à la fois", "activations": syn["plusieurs"], "taux_pct": round(100 * syn["plusieurs"] / total, 2)})
synthese = pd.DataFrame(lignes)
ecrire_csv(synthese, "coherence_synthese.csv")
print(synthese.to_string(index=False))
ecrire_csv(pd.DataFrame([{"total_activations": total, "communes_R3": com_r3.count(), "jours_pics_R5": pics.count()}]), "coherence_volumes.csv")

par = (anom.groupBy("saison", "code_entite").agg(F.count("*").alias("activations"),
       *[F.sum(F.col(r).cast("int")).alias(r) for r in regles], F.sum((F.col("nb_regles") > 0).cast("int")).alias("au_moins_une"))
       .withColumn("taux_anomalies_pct", F.round(100 * F.col("au_moins_une") / F.col("activations"), 2))
       .withColumn("taux_r1_r4_pct", F.round(100 * (F.col("R1") + F.col("R2") + F.col("R3") + F.col("R4")) / F.col("activations"), 3))
       .orderBy("saison", "code_entite"))
ecrire_csv(par.toPandas(), "coherence_par_entite.csv", SORTIES / "powerbi")
fed = (anom.filter(F.col("saison") == "2024-2025").groupBy("federation_court").agg(F.count("*").alias("activations"),
       F.sum((F.col("nb_regles") > 0).cast("int")).alias("au_moins_une"), F.sum(F.col("R4").cast("int")).alias("R4"))
       .withColumn("taux_anomalies_pct", F.round(100 * F.col("au_moins_une") / F.col("activations"), 2)).orderBy(F.desc("activations")))
ecrire_csv(fed.toPandas(), "coherence_par_federation_2024_2025.csv", SORTIES / "powerbi")

# Passerelle vers le projet final : une « alerte » = une activation signalée par une règle, par entité et par mois
flux = None
for r in regles:
    x = anom.filter(F.col(r)).groupBy("code_entite", "mois").count().withColumn("scenario", F.lit(LIB[r]))
    flux = x if flux is None else flux.unionByName(x)
flux = flux.withColumnRenamed("count", "nb_alertes").select("code_entite", "scenario", "mois", "nb_alertes").orderBy("mois", "code_entite", "scenario")
(SORTIES / "pour_projet_final").mkdir(exist_ok=True)
ecrire_csv(flux.toPandas(), "anomalies_par_mois.csv", SORTIES / "pour_projet_final")
print(f"Terminé en {time.time() - t0:.0f} s")
spark.stop()
