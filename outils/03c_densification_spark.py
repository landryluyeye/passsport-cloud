# -*- coding: utf-8 -*-
"""
=====================================================================
 PASS'SPORT CLOUD · ÉTAPE 2d : DENSIFICATION (Spark)
=====================================================================
Trois analyses de plus, construites sur la couche propre et la couche métier :
  Q6 Où agir ?        profil de chaque département : licences (pont avec l'étude dataviz), offre de clubs,
                      recours au pass, jeunes éligibles non couverts, et une typologie en quatre profils
  Q7 Le pass fait-il des licenciés ?
                      évolution des licences jeunes 2019 -> 2023 par fédération, comparée au poids du pass
  Q8 Que surveiller chaque mois ?  (passerelle vers le projet final)
                      un indicateur de risque mensuel par entité (AC + 5 DRAJES), avec feu tricolore,
                      et la liste des communes à contrôler en priorité
Plus deux tables « qualité » pour Power BI : journal de nettoyage et banc d'essai.

Sorties : donnees/lac/3_metier/q6_*, q7_*, q8_* (Parquet), sorties/powerbi/*.csv, sorties/chiffres_densification.csv
Lancement : python scripts/03c_densification_spark.py   (≈ 1 à 2 min)
"""
import time
from pathlib import Path

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql import Window

from commun import LAC, SORTIES, ENTITES, spark_session, ecrire_csv

# Seuils du feu tricolore mensuel (taux d'anomalies réglementaires R1 à R4, en % des activations du mois)
SEUIL_ORANGE, SEUIL_ROUGE = 0.5, 1.0
MIN_ACTIVATIONS_MOIS = 200   # en dessous, le taux du mois n'est pas significatif (statut « volume faible »)
MIN_LIC_JEUNES_FEDE = 10000  # fédérations retenues pour Q7
MIN_PASS_FEDE = 100  # Q7 : en dessous, le pass n'est pas utilisé (fédérations scolaires UNSS, UGSEL, USEP)

t0 = time.time()
spark = spark_session("06_densification")
PROPRE, METIER = LAC / "2_propre", LAC / "3_metier"
act = spark.read.parquet(str(PROPRE / "activations")).cache()
lic = spark.read.parquet(str(PROPRE / "licences"))
clubs = spark.read.parquet(str(PROPRE / "clubs"))
pop = spark.read.parquet(str(PROPRE / "population"))
ars = spark.read.parquet(str(PROPRE / "ars"))
ano = spark.read.parquet(str(METIER / "anomalies"))
cles = []


def cle(nom, valeur, unite=""):
    cles.append({"indicateur": nom, "valeur": valeur, "unite": unite})
    print(f"  {nom} : {valeur} {unite}")


def sortir(df, nom):
    df.write.mode("overwrite").parquet(str(METIER / nom))
    pdf = pd.read_parquet(METIER / nom)
    ecrire_csv(pdf, f"{nom}.csv", SORTIES / "powerbi")
    return pdf


entite = F.coalesce(F.create_map([F.lit(x) for kv in ENTITES.items() for x in kv])[F.col("region")], F.lit("AC"))

# ================================================================== Q6 · Où agir ?
print("Q6 Où agir ? Profil des départements")
pop_dep = pop.groupBy("dep").agg(F.sum("pop_totale").alias("pop_totale"), F.sum("pop_5_19").alias("pop_5_19"),
                                 (F.sum("pop_6_13") + F.sum("pop_14_17")).alias("pop_6_17"))
lic_dep = (lic.groupBy(F.col("dep_lic").alias("dep"), "millesime")
           .agg(F.sum("total").alias("licences"), F.sum("femmes").alias("femmes"), F.sum("jeunes_5_19").alias("jeunes"),
                F.first("region", ignorenulls=True).alias("region")))
l23 = lic_dep.filter("millesime = 2023").select("dep", "region", F.col("licences").alias("licences_2023"),
                                                 F.col("femmes").alias("femmes_2023"), F.col("jeunes").alias("lic_jeunes_2023"))
l19 = lic_dep.filter("millesime = 2019").select("dep", F.col("jeunes").alias("lic_jeunes_2019"))
cl23 = clubs.filter("millesime = 2023").groupBy(F.col("dep_lic").alias("dep")).agg(F.sum("clubs").alias("clubs_2023"))
a24 = (act.filter((F.col("saison") == "2024-2025") & F.col("dep").isNotNull())
       .groupBy("dep").agg(F.count("*").alias("activations_2024"),
                           F.sum(F.col("age").between(6, 17).cast("int")).alias("a_6_17"),
                           F.sum((F.col("age").between(6, 17) & F.col("organisme").isin("CAF", "MSA")).cast("int")).alias("a_6_17_ars"),
                           F.sum((F.col("sexe") == "F").cast("int")).alias("filles_2024")))
ars24 = ars.filter(F.col("annee") == "2024").select("dep", "enfants_estimes")
noms = act.filter(F.col("dep").isNotNull()).groupBy("dep").agg(F.first("departement", ignorenulls=True).alias("nom_dep"))

prof = (l23.join(l19, "dep", "left").join(cl23, "dep", "left").join(pop_dep, "dep", "left")
        .join(a24, "dep", "left").join(ars24, "dep", "left").join(noms, "dep", "left")
        .withColumn("code_entite", entite)
        .withColumn("licences_pour_1000_hab", F.round(1000 * F.col("licences_2023") / F.col("pop_totale"), 1))
        .withColumn("part_femmes_licences_pct", F.round(100 * F.col("femmes_2023") / F.col("licences_2023"), 1))
        .withColumn("lic_jeunes_pour_100_jeunes", F.round(100 * F.col("lic_jeunes_2023") / F.col("pop_5_19"), 1))
        .withColumn("evol_lic_jeunes_2019_2023_pct", F.round(100 * (F.col("lic_jeunes_2023") / F.col("lic_jeunes_2019") - 1), 1))
        .withColumn("clubs_pour_10000_jeunes", F.round(10000 * F.col("clubs_2023") / F.col("pop_5_19"), 1))
        .withColumn("penetration_pour_1000", F.round(1000 * F.col("a_6_17") / F.col("pop_6_17"), 1))
        .withColumn("recours_ars_pct", F.round(100 * F.col("a_6_17_ars") / F.col("enfants_estimes"), 1))
        .withColumn("non_couverts", F.round(F.col("enfants_estimes") - F.col("a_6_17_ars"), 0))
        .withColumn("part_filles_pass_pct", F.round(100 * F.col("filles_2024") / F.col("activations_2024"), 1)))

# Typologie : recours au pass (demande) contre offre de clubs, chacun comparé à la médiane des départements
pdf = prof.toPandas()
ok = pdf.recours_ars_pct.notna() & pdf.clubs_pour_10000_jeunes.notna()
med_rec = pdf.loc[ok, "recours_ars_pct"].median()
med_off = pdf.loc[ok, "clubs_pour_10000_jeunes"].median()


def profil(r):
    if pd.isna(r.recours_ars_pct) or pd.isna(r.clubs_pour_10000_jeunes):
        return "Non classé (données manquantes)"
    bas_rec, bas_off = r.recours_ars_pct < med_rec, r.clubs_pour_10000_jeunes < med_off
    if bas_rec and bas_off:
        return "1. Priorité : peu de clubs, peu de recours"
    if bas_rec:
        return "2. Faire connaître le pass"
    if bas_off:
        return "3. Renforcer l'offre de clubs"
    return "4. Bien couvert"


pdf["profil"] = pdf.apply(profil, axis=1)
pdf["lieu"] = pdf.nom_dep + ", France"
pdf = pdf.sort_values("dep")
spark.createDataFrame(pdf.astype({"enfants_estimes": "float64"})).write.mode("overwrite").parquet(str(METIER / "q6_profils_departements"))
ecrire_csv(pdf, "q6_profils_departements.csv", SORTIES / "powerbi")
cle("Médiane départementale du recours ARS", round(med_rec, 1), "%")
cle("Médiane départementale de l'offre", round(med_off, 1), "clubs pour 10 000 jeunes de 5-19 ans")
for p, n in pdf.profil.value_counts().sort_index().items():
    cle(f"Départements « {p} »", int(n), "départements")
prio = pdf[pdf.profil.str.startswith("1.")]
cle("Jeunes éligibles ARS non couverts, départements prioritaires", int(prio.non_couverts.sum()), "jeunes")
cle("Jeunes éligibles ARS non couverts, France", int(pdf.non_couverts.sum()), "jeunes")
corr = pdf.loc[ok, ["licences_pour_1000_hab", "penetration_pour_1000"]].corr().iloc[0, 1]
cle("Corrélation licences pour 1 000 hab. (dataviz) / pénétration du pass", round(corr, 2), "")

# ================================================================== Q7 · Le pass fait-il des licenciés ?
print("Q7 Le pass fait-il des licenciés ? Licences jeunes 2019 -> 2023 par fédération")
lf = (lic.groupBy("code_fede", "millesime").agg(F.sum("jeunes_5_19").alias("jeunes"), F.sum("jeunes_f_5_19").alias("jeunes_f"),
                                                 F.first("federation_court", ignorenulls=True).alias("federation_court"))
      .groupBy("code_fede").pivot("millesime", [2019, 2023]).agg(F.first("jeunes").alias("j"), F.first("jeunes_f").alias("f"),
                                                                 F.first("federation_court").alias("nom")))
pass23 = (act.filter((F.col("saison") == "2022-2023") & F.col("age").between(5, 19) & F.col("code_fede").isNotNull())
          .groupBy("code_fede").count().withColumnRenamed("count", "pass_2022_2023"))
q7 = (lf.join(pass23, "code_fede", "left").fillna({"pass_2022_2023": 0})
      .select("code_fede", F.coalesce("2023_nom", "2019_nom").alias("federation_court"),
              F.col("2019_j").alias("lic_jeunes_2019"), F.col("2023_j").alias("lic_jeunes_2023"),
              F.round(100 * F.col("2019_f") / F.col("2019_j"), 1).alias("part_filles_2019_pct"),
              F.round(100 * F.col("2023_f") / F.col("2023_j"), 1).alias("part_filles_2023_pct"), "pass_2022_2023")
      .filter(F.col("lic_jeunes_2019") >= MIN_LIC_JEUNES_FEDE)
      # correction du 29/11 : sans licences 2023 (code fédération changé), la fédération compterait pour -100 %
      .filter(F.col("lic_jeunes_2023").isNotNull() & (F.col("pass_2022_2023") >= MIN_PASS_FEDE))
      .withColumn("evol_lic_jeunes_pct", F.round(100 * (F.col("lic_jeunes_2023") / F.col("lic_jeunes_2019") - 1), 1))
      .withColumn("poids_pass_pct", F.round(100 * F.col("pass_2022_2023") / F.col("lic_jeunes_2023"), 1))
      .withColumn("groupe_poids", F.when(F.col("poids_pass_pct") >= 20, "Pass ≥ 20 % des licences jeunes")
                  .when(F.col("poids_pass_pct") >= 10, "Pass 10 à 20 %").otherwise("Pass < 10 %")))
q7p = sortir(q7.orderBy(F.desc("lic_jeunes_2023")), "q7_federations_croissance")
cle("Fédérations retenues (≥ 10 000 licences jeunes en 2019, présentes en 2023, ≥ 100 pass)", len(q7p), "fédérations")
g = q7p.groupby("groupe_poids").agg(lic19=("lic_jeunes_2019", "sum"), lic23=("lic_jeunes_2023", "sum"), n=("code_fede", "count"))
for nom, r in g.iterrows():
    cle(f"Évolution des licences jeunes 2019-2023, fédérations « {nom} » ({int(r.n)})", round(100 * (r.lic23 / r.lic19 - 1), 1), "%")
cle("Corrélation poids du pass / évolution des licences jeunes", round(q7p[["poids_pass_pct", "evol_lic_jeunes_pct"]].corr().iloc[0, 1], 2), "")

# ================================================================== Q8 · Que surveiller chaque mois ? (passerelle)
print("Q8 Que surveiller chaque mois ? Indicateur de risque mensuel (passerelle vers le projet final)")
mens = (ano.groupBy("code_entite", "mois")
        .agg(F.count("*").alias("activations"),
             F.sum((F.col("R1") | F.col("R2") | F.col("R3") | F.col("R4")).cast("int")).alias("alertes_r1_r4"),
             F.sum((F.col("R5") | F.col("R6")).cast("int")).alias("signaux_r5_r6"),
             F.sum(F.col("R2").cast("int")).alias("tardives_r2"))
        .withColumn("taux_r1_r4_pct", F.round(100 * F.col("alertes_r1_r4") / F.col("activations"), 3))
        .withColumn("taux_r5_r6_pct", F.round(100 * F.col("signaux_r5_r6") / F.col("activations"), 2))
        .withColumn("statut", F.when(F.col("tardives_r2") == F.col("activations"), "Hors campagne")
                    .when(F.col("activations") < MIN_ACTIVATIONS_MOIS, "Volume faible")
                    .when(F.col("taux_r1_r4_pct") >= SEUIL_ROUGE, "Rouge")
                    .when(F.col("taux_r1_r4_pct") >= SEUIL_ORANGE, "Orange").otherwise("Vert"))
        .withColumn("date_mois", F.to_date(F.concat("mois", F.lit("-01")))))
mp = sortir(mens.orderBy("code_entite", "mois"), "q8_kri_mensuel")
sig = mp[~mp.statut.isin(["Volume faible", "Hors campagne"])]
cle("Mois x entité « hors campagne » (toutes les activations après le 31 janvier)", int((mp.statut == "Hors campagne").sum()), "")
for s in ["Vert", "Orange", "Rouge"]:
    cle(f"Mois x entité au statut {s}", int((sig.statut == s).sum()), f"sur {len(sig)}")

com = (ano.filter(F.col("saison") == "2024-2025").join(act.select("ligne_id", "commune"), "ligne_id")
       .groupBy("code_commune", "commune", "dep", "code_entite")
       .agg(F.count("*").alias("activations"),
            *[F.sum(F.col(r).cast("int")).alias(r) for r in ["R1", "R2", "R3", "R4", "R5", "R6"]],
            F.sum((F.col("R1") | F.col("R2") | F.col("R3") | F.col("R4")).cast("int")).alias("alertes_r1_r4"))
       .join(pop.select("code_commune", (F.col("pop_6_13") + F.col("pop_14_17")).alias("pop_6_17")), "code_commune", "left")
       .withColumn("taux_r1_r4_pct", F.round(100 * F.col("alertes_r1_r4") / F.col("activations"), 2))
       .withColumn("pass_pour_100_jeunes", F.round(100 * F.col("activations") / F.col("pop_6_17"), 1))
       .filter(F.col("alertes_r1_r4") > 0)
       .withColumn("rang", F.row_number().over(Window.orderBy(F.desc("alertes_r1_r4"), F.desc("taux_r1_r4_pct"))))
       .filter(F.col("rang") <= 100))
cp = sortir(com.orderBy("rang"), "q8_communes_a_controler")
cle("Communes à contrôler (top 100) : part des alertes R1-R4 de 2024-2025", round(100 * cp.alertes_r1_r4.sum() / ano.filter((F.col("saison") == "2024-2025") & (F.col("R1") | F.col("R2") | F.col("R3") | F.col("R4"))).count(), 1), "%")

# ================================================================== Tables « qualité » pour Power BI
jn = pd.read_csv(SORTIES / "journal_nettoyage.csv", sep=";", encoding="utf-8-sig")
ecrire_csv(jn, "q9_journal_nettoyage.csv", SORTIES / "powerbi")
if (SORTIES / "banc_essai.csv").exists():
    banc = pd.read_csv(SORTIES / "banc_essai.csv", sep=";", encoding="utf-8-sig")
    ecrire_csv(banc[banc.format.isin(["CSV", "Parquet"])], "q9_banc_essai.csv", SORTIES / "powerbi")
else:
    print("  banc_essai.csv absent : lancer d'abord scripts/03d_banc_essai.py (page Méthode du rapport Power BI)")

ecrire_csv(pd.DataFrame(cles), "chiffres_densification.csv")
# (les graphiques sont produits par 11_graphiques.py)

print(f"Terminé en {time.time() - t0:.0f} s")
