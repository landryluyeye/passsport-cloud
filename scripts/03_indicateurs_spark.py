# -*- coding: utf-8 -*-
"""
=====================================================================
 PASS'SPORT CLOUD · ÉTAPE 2b : INDICATEURS Q1 À Q5 (couche métier, Spark)
=====================================================================
Lit la couche propre et calcule les indicateurs des cinq questions :
  Q1 Combien et où ?        activations par saison, pénétration et recours par département
  Q2 Dans quels sports ?    activations par fédération, poids du pass dans les licences jeunes 2023
  Q3 Qui ?                  âge, sexe, part des filles (pass contre licences)
  Q4 Quand ?                courbe journalière, rentrée 2024 (après les JO) contre 2023
  Q5 Que change la réforme ? part des 6-13 ans en 2024-2025 (règle 2025 : ARS limitée aux 14-17 ans)
plus les contrôles de cohérence avec les totaux officiels (licences 2023, Pass'Sport 2024 par fédération).

Sorties : donnees/lac/3_metier/ (Parquet), sorties/*.csv, sorties/chiffres_cles.csv
Lancement : python scripts/03_indicateurs_spark.py   (≈ 1 min)
"""
import time

import pandas as pd
from pyspark.sql import functions as F

from commun import BRUTES, LAC, SORTIES, spark_session, ecrire_csv

t0 = time.time()
spark = spark_session("02_indicateurs")
PROPRE, METIER = LAC / "2_propre", LAC / "3_metier"
act = spark.read.parquet(str(PROPRE / "activations")).cache()
lic = spark.read.parquet(str(PROPRE / "licences")).cache()
pop = spark.read.parquet(str(PROPRE / "population"))
ars = spark.read.parquet(str(PROPRE / "ars"))
cles = []


def cle(nom, valeur, unite=""):
    cles.append({"indicateur": nom, "valeur": valeur, "unite": unite})
    print(f"  {nom} : {valeur} {unite}")


def sortir(df, nom):
    """Écrit un résultat en Parquet (couche métier) et en CSV (Power BI, graphiques)."""
    df.write.mode("overwrite").parquet(str(METIER / nom))
    pdf = pd.read_parquet(METIER / nom)
    ecrire_csv(pdf, f"{nom}.csv", SORTIES / "powerbi")
    return pdf


# ------------------------------------------------------------------ Contrôles de cohérence avec les sources officielles
print("Contrôles")
tot_lic = lic.groupBy("millesime").agg(F.sum("total").alias("licences"), F.sum("femmes").alias("femmes")).toPandas().set_index("millesime")
cle("Licences 2023 (somme des lignes INJEP)", int(tot_lic.loc[2023, "licences"]), "licences")
cle("Licences 2019 (somme des lignes INJEP)", int(tot_lic.loc[2019, "licences"]), "licences")
cle("Part des femmes dans les licences 2023", round(100 * tot_lic.loc[2023, "femmes"] / tot_lic.loc[2023, "licences"], 1), "%")

fede = pd.read_csv(BRUTES / "passsport" / "passsport_fede_2024.csv", sep=";", dtype={"DEP_CODE": str})
fede_dep = fede.groupby("DEP_CODE", as_index=False).PSP_Inscrits.sum().rename(columns={"DEP_CODE": "dep", "PSP_Inscrits": "officiel_2024"})
a24 = act.filter(F.col("saison") == "2024-2025").groupBy("dep").count().toPandas().rename(columns={"count": "activations_2024_2025"})
ctrl = fede_dep.merge(a24, on="dep", how="outer").fillna({"officiel_2024": 0, "activations_2024_2025": 0, "dep": "inconnu"})
ctrl["ecart_pct"] = 100 * (ctrl.activations_2024_2025 - ctrl.officiel_2024) / ctrl.officiel_2024.where(ctrl.officiel_2024 > 0)
ecrire_csv(ctrl.sort_values("dep"), "controle_passsport_fede_2024.csv")
cle("Pass'Sport 2024 officiel (fichier par fédération)", int(fede.PSP_Inscrits.sum()), "jeunes")
cle("Activations 2024-2025 (fichier ligne à ligne)", int(ctrl.activations_2024_2025.sum()), "activations")
cle("Écart absolu médian par département (2024)", round(ctrl.ecart_pct.abs().median(), 2), "%")

# ------------------------------------------------------------------ Q1 · Combien et où ?
print("Q1 Combien et où ?")
saisons = sortir(act.groupBy("saison").agg(
    F.count("*").alias("activations"),
    F.sum((F.col("sexe") == "F").cast("int")).alias("filles"),
    F.sum(F.col("tranche").isin("6-13 ans").cast("int")).alias("a_6_13"),
    F.sum(F.col("tranche").isin("14-17 ans").cast("int")).alias("a_14_17"),
    F.sum(F.col("tranche").isin("18-30 ans").cast("int")).alias("a_18_30"),
    F.countDistinct("code_commune").alias("communes"),
    F.countDistinct("federation").alias("federations")).orderBy("saison"), "q1_saisons")
for _, r in saisons.iterrows():
    cle(f"Activations {r.saison}", int(r.activations), "activations")
cle("Activations sur 3 saisons", int(saisons.activations.sum()), "activations")
cle("Évolution 2023-2024 -> 2024-2025", round(100 * (saisons.activations.iloc[2] / saisons.activations.iloc[1] - 1), 1), "%")

pop_dep = pop.groupBy("dep").agg(F.sum("pop_6_13").alias("pop_6_13"), F.sum("pop_14_17").alias("pop_14_17"))
ars24 = ars.filter(F.col("annee") == "2024").select("dep", "nom_dep", "foyers", "enfants_estimes")
dep = (act.filter(F.col("saison") == "2024-2025").groupBy("dep").agg(
    F.max("region").alias("region"), F.max("code_entite").alias("code_entite"),
    F.count("*").alias("activations"),
    F.sum(F.col("tranche").isin("6-13 ans", "14-17 ans").cast("int")).alias("a_6_17"),
    F.sum((F.col("tranche").isin("6-13 ans", "14-17 ans") & F.col("organisme").isin("CAF", "MSA")).cast("int")).alias("a_6_17_ars"))
       .join(pop_dep, "dep", "left").join(ars24, "dep", "left")
       .withColumn("penetration_6_17_pour_1000", F.round(1000 * F.col("a_6_17") / (F.col("pop_6_13") + F.col("pop_14_17")), 1))
       .withColumn("recours_ars_pct", F.round(100 * F.col("a_6_17_ars") / F.col("enfants_estimes"), 1)))
dep_pd = sortir(dep.filter(F.col("dep").isNotNull()).orderBy("dep"), "q1_departements_2024_2025")
nat = dep_pd[dep_pd.enfants_estimes.notna() & dep_pd.pop_6_13.notna()][["a_6_17", "pop_6_13", "pop_14_17", "a_6_17_ars", "enfants_estimes"]].sum()
cle("Pénétration nationale 2024-2025 (pass 6-17 ans pour 1 000 jeunes de 6-17 ans)", round(1000 * nat.a_6_17 / (nat.pop_6_13 + nat.pop_14_17), 1), "pour 1 000")
cle("Recours national estimé (pass 6-17 CAF/MSA / enfants des foyers ARS 2024)", round(100 * nat.a_6_17_ars / nat.enfants_estimes, 1), "%")
dep_ok = dep_pd[dep_pd.recours_ars_pct.notna()].sort_values("recours_ars_pct")
cle("Département au recours le plus faible", f"{dep_ok.iloc[0].nom_dep} ({dep_ok.iloc[0].recours_ars_pct} %)")
cle("Département au recours le plus fort", f"{dep_ok.iloc[-1].nom_dep} ({dep_ok.iloc[-1].recours_ars_pct} %)")

com = (act.filter(F.col("saison") == "2024-2025").filter(F.col("tranche").isin("6-13 ans", "14-17 ans"))
       .groupBy("code_commune").agg(F.count("*").alias("a_6_17"))
       .join(pop.select("code_commune", "libelle_commune", "dep", "pop_6_13", "pop_14_17", "pop_totale"), "code_commune", "right")
       .fillna({"a_6_17": 0})
       .withColumn("penetration_6_17_pour_1000", F.round(1000 * F.col("a_6_17") / (F.col("pop_6_13") + F.col("pop_14_17")), 1)))
sortir(com, "q1_communes_2024_2025")

# Communes avec au moins un QPV (liste 2024) : le pass y est-il plus utilisé ?
qpv = pd.read_csv(BRUTES / "referentiels" / "listeqp2024-cog2025.csv", sep=";", dtype=str)
qpv["code_commune"] = qpv.insee_com.str.replace(r'[="]', "", regex=True).str.zfill(5)
com_qpv = spark.createDataFrame(qpv[["code_commune"]].drop_duplicates()).withColumn("commune_avec_qpv", F.lit(True))
qc = (com.join(com_qpv, "code_commune", "left").fillna({"commune_avec_qpv": False})
      .groupBy("commune_avec_qpv").agg(F.sum("a_6_17").alias("a_6_17"), F.sum(F.col("pop_6_13") + F.col("pop_14_17")).alias("pop_6_17"),
                                       F.count("*").alias("communes"))
      .withColumn("penetration_6_17_pour_1000", F.round(1000 * F.col("a_6_17") / F.col("pop_6_17"), 1)))
qc_pd = sortir(qc, "q1_communes_qpv")
for _, r in qc_pd.iterrows():
    cle(f"Pénétration 2024-2025, communes {'avec' if r.commune_avec_qpv else 'sans'} QPV", r.penetration_6_17_pour_1000, "pour 1 000")

# ------------------------------------------------------------------ Q2 · Dans quels sports ?
print("Q2 Dans quels sports ?")
fed = act.groupBy("saison", "federation_court", "code_fede").count().withColumnRenamed("count", "activations")
fed_pd = sortir(fed, "q2_federations_saisons")
lic_j = (lic.filter(F.col("millesime") == 2023).groupBy("code_fede").agg(
    F.sum("jeunes_5_19").alias("licences_5_19_2023"), F.sum("jeunes_f_5_19").alias("licences_f_5_19_2023"),
    F.sum("total").alias("licences_2023")))
poids = (act.filter(F.col("saison") == "2022-2023").filter(F.col("age").between(5, 19)).groupBy("code_fede", "federation_court")
         .agg(F.count("*").alias("pass_2022_2023"), F.sum((F.col("sexe") == "F").cast("int")).alias("pass_filles_2022_2023"))
         .join(lic_j, "code_fede", "left")
         .withColumn("poids_pass_pct", F.round(100 * F.col("pass_2022_2023") / F.col("licences_5_19_2023"), 1))
         .withColumn("part_filles_pass_pct", F.round(100 * F.col("pass_filles_2022_2023") / F.col("pass_2022_2023"), 1))
         .withColumn("part_filles_licences_pct", F.round(100 * F.col("licences_f_5_19_2023") / F.col("licences_5_19_2023"), 1)))
poids_pd = sortir(poids.orderBy(F.desc("pass_2022_2023")), "q2_poids_pass_licences_2023")
top = fed_pd[fed_pd.saison == "2024-2025"].sort_values("activations", ascending=False)
tot24 = top.activations.sum()
cle("1re fédération 2024-2025", f"{top.iloc[0].federation_court} ({100 * top.iloc[0].activations / tot24:.1f} %)")
cle("Part des 5 premières fédérations 2024-2025", round(100 * top.head(5).activations.sum() / tot24, 1), "%")
cle("Activations 2024-2025 hors fédération (loisir marchand, agréments)", int(top[top.code_fede.isna()].activations.sum()), "activations")
p = poids_pd[poids_pd.licences_5_19_2023 > 0]
cle("Poids du pass dans les licences 5-19 ans 2023 (toutes fédérations)", round(100 * p.pass_2022_2023.sum() / p.licences_5_19_2023.sum(), 1), "%")

# ------------------------------------------------------------------ Q3 · Qui ?
print("Q3 Qui ?")
pyr = sortir(act.groupBy("saison", "age", "sexe").count().withColumnRenamed("count", "activations").orderBy("saison", "age"), "q3_age_sexe")
cle("Part des filles (3 saisons)", round(100 * saisons.filles.sum() / saisons.activations.sum(), 1), "%")
lj = lic.filter(F.col("millesime") == 2023).agg(F.sum("jeunes_f_5_19"), F.sum("jeunes_5_19")).first()
cle("Part des filles dans les licences 5-19 ans 2023", round(100 * lj[0] / lj[1], 1), "%")
org = sortir(act.groupBy("saison", "organisme").count().withColumnRenamed("count", "activations"), "q3_organismes")

# ------------------------------------------------------------------ Q4 · Quand ?
print("Q4 Quand ?")
jour = sortir(act.groupBy("saison", "date_activation").count().withColumnRenamed("count", "activations").orderBy("date_activation"), "q4_jours")
pic = jour.sort_values("activations").iloc[-1]
cle("Jour record", f"{pic.date_activation} ({int(pic.activations)} activations)")
sept_oct = act.filter(F.month("date_activation").isin(9, 10)).groupBy(F.year("date_activation").alias("annee")).count().toPandas().set_index("annee")["count"]
cle("Activations sept.-oct. 2024 contre sept.-oct. 2023", round(100 * (sept_oct.loc[2024] / sept_oct.loc[2023] - 1), 1), "%")
olymp = sortir(fed.filter(F.col("saison").isin("2023-2024", "2024-2025")).groupBy("federation_court", "code_fede")
               .pivot("saison").sum("activations").withColumnRenamed("2023-2024", "s2023_2024").withColumnRenamed("2024-2025", "s2024_2025")
               .withColumn("evolution_pct", F.round(100 * (F.col("s2024_2025") / F.col("s2023_2024") - 1), 1)), "q4_federations_avant_apres_jo")
# Licences jeunes 2019 (avant le pass) -> 2023 (après). Les QPV ont changé de liste entre les deux millésimes
# (2015 -> 2024) : on compare donc à géographie constante les communes qui ont un QPV (liste 2024) et les autres.
lq = sortir(lic.join(com_qpv, "code_commune", "left").fillna({"commune_avec_qpv": False})
            .groupBy("millesime", "commune_avec_qpv").agg(F.sum("jeunes_5_19").alias("licences_5_19"), F.sum("total").alias("licences")),
            "q4_licences_qpv_2019_2023")
for q in (True, False):
    v = lq[lq.commune_avec_qpv == q].set_index("millesime")
    cle(f"Licences 5-19 ans, communes {'avec' if q else 'sans'} QPV, 2019 -> 2023", round(100 * (v.loc[2023, 'licences_5_19'] / v.loc[2019, 'licences_5_19'] - 1), 1), "%")
v = lic.groupBy("millesime").agg(F.sum("jeunes_5_19").alias("j")).toPandas().set_index("millesime").j
cle("Licences 5-19 ans France 2019 -> 2023", round(100 * (v.loc[2023] / v.loc[2019] - 1), 1), "%")

# ------------------------------------------------------------------ Q5 · Que change la réforme ?
print("Q5 Réforme 2025")
s = act.filter(F.col("saison") == "2024-2025")
ref = (s.groupBy("dep").agg(
    F.max("region").alias("region"), F.max("code_entite").alias("code_entite"),
    F.count("*").alias("activations"),
    F.sum(((F.col("tranche") == "6-13 ans") & F.col("organisme").isin("CAF", "MSA")).cast("int")).alias("exclus_6_13"))
       .withColumn("part_exclus_pct", F.round(100 * F.col("exclus_6_13") / F.col("activations"), 1)))
ref_pd = sortir(ref.filter(F.col("dep").isNotNull()), "q5_reforme_departements")
# Exclus et total comptés sur toutes les lignes, y compris celles sans département (comme la procédure MySQL)
tot_ex = ref.agg(F.sum("activations"), F.sum("exclus_6_13")).first(); tot, ex = int(tot_ex[0]), int(tot_ex[1])
cle("Activations 2024-2025 de 6-13 ans (CAF/MSA) que la règle 2025 aurait exclues", ex, "activations")
cle("Part des activations 2024-2025 exclues par la règle 2025", round(100 * ex / tot, 1), "%")
cle("Coût théorique 2024-2025 (activations x 50 €)", round(tot * 50 / 1e6, 1), "M€")
cle("Coût théorique règle 2025 sur le même public ((total - exclus) x 70 €)", round((tot - ex) * 70 / 1e6, 1), "M€")
ref_fed = sortir(s.groupBy("federation_court").agg(
    F.count("*").alias("activations"),
    F.sum(((F.col("tranche") == "6-13 ans") & F.col("organisme").isin("CAF", "MSA")).cast("int")).alias("exclus_6_13"))
    .withColumn("part_exclus_pct", F.round(100 * F.col("exclus_6_13") / F.col("activations"), 1)).orderBy(F.desc("activations")), "q5_reforme_federations")

ecrire_csv(pd.DataFrame(cles), "chiffres_cles.csv")
print(f"Terminé en {time.time() - t0:.0f} s")
spark.stop()
