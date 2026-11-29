# -*- coding: utf-8 -*-
"""
=====================================================================
 PASS'SPORT CLOUD · ÉTAPE 2a : NETTOYAGE SPARK, DES CSV BRUTS À LA COUCHE PROPRE
=====================================================================
Lit les fichiers open data tels que téléchargés (donnees/brutes/), les nettoie et
écrit la couche « propre » du lac en Parquet (donnees/lac/2_propre/) :

  activations   4,25 M de Pass'Sport activés (3 saisons), partitionnés par saison
  licences      licences 2019 et 2023 par commune-QPV et fédération (jeunes 5-19 ans)
  clubs         clubs 2019 et 2023 par commune et fédération
  population    population 2021 par commune et âge (6-13, 14-17 ans)
  ars           foyers et enfants couverts par l'ARS, par département et année
  federations   table de correspondance nom Pass'Sport -> code fédération INJEP

Chaque règle de nettoyage est comptée dans sorties/journal_nettoyage.csv.
Lancement : python scripts/02_nettoyage_spark.py (ou notebook Colab 02)   (≈ 1 à 2 min)
"""
import time
import zipfile

import pandas as pd
from pyspark.sql import functions as F, Window

from commun import BRUTES, LAC, SORTIES, SAISONS, ENTITES, spark_session, ecrire_csv

t0 = time.time()
spark = spark_session("01_preparer")
PROPRE = LAC / "2_propre"
journal = []


def note(source, regle, n, detail=""):
    journal.append({"source": source, "regle": regle, "lignes": int(n), "detail": detail})
    print(f"  [{source}] {regle} : " + f"{n:,}".replace(",", " "))


# ------------------------------------------------------------------ Référentiel des communes (COG 2024)
# Arrondissements (ARM) et communes déléguées ou associées (COMD, COMA) -> commune de rattachement
cog = pd.read_csv(BRUTES / "referentiels" / "v_commune_2024.csv", dtype=str)
cog["code_commune"] = cog.COMPARENT.where(cog.TYPECOM != "COM", cog.COM).fillna(cog.COM)
passage = spark.createDataFrame(cog[["COM", "code_commune"]].drop_duplicates("COM").rename(columns={"COM": "code_origine", "code_commune": "code_rattache"}))
communes = spark.createDataFrame(cog.loc[cog.TYPECOM == "COM", ["COM", "LIBELLE", "DEP", "REG"]]
                                 .rename(columns={"COM": "code_commune", "LIBELLE": "libelle_commune", "DEP": "dep", "REG": "reg"}))


def rattacher(df, col):
    """Remplace un code commune par sa commune de rattachement (COG 2024) ; garde le code s'il est inconnu."""
    return (df.join(F.broadcast(passage), df[col] == passage.code_origine, "left")
              .withColumn(col, F.coalesce("code_rattache", col)).drop("code_origine", "code_rattache"))


# ------------------------------------------------------------------ 1. Activations Pass'Sport
print("1. Activations Pass'Sport")
brut = (spark.read.option("header", True).option("multiLine", True).option("escape", '"')
        .csv(str(BRUTES / "passsport" / "activations_*.csv"))
        .withColumn("fichier", F.regexp_extract(F.input_file_name(), r"activations_(\d{4})", 1)))
n_brut = brut.count()
note("activations", "Lignes lues (enregistrements, lecture multiLine)", n_brut,
     "Le fichier 2024 contient 1 097 noms de fédération coupés par un retour à la ligne : multiLine les recolle")

carte_saison = F.create_map(*[x for k, v in SAISONS.items() for x in (F.lit(k), F.lit(v))])
a = (brut
     .withColumn("saison", carte_saison[F.col("fichier")])
     .withColumn("age", F.col("beneficiaire_age").cast("int"))
     .withColumn("sexe", F.upper(F.trim("beneficiaire_sexe")))
     .withColumn("organisme", F.upper(F.trim("organisme")))
     .withColumn("organisme", F.when(F.col("organisme").isin("CNOUS", "CROUS"), "CNOUS-CROUS").otherwise(F.col("organisme")))
     .withColumn("date_activation", F.to_date("date_recours_pass_sport", "yyyy-MM-dd"))
     .withColumn("federation", F.regexp_replace(F.trim("federation"), r"\s+", " "))
     .withColumn("code_insee", F.lpad(F.trim("code_insee"), 5, "0")))

note("activations", "Organisme CNOUS / CROUS harmonisé en CNOUS-CROUS",
     brut.filter(F.upper("organisme").isin("CNOUS", "CROUS")).count())
note("activations", "Organisme hors CAF / MSA / CNOUS-CROUS (valeur conservée, signalée)",
     a.filter(~F.col("organisme").isin("CAF", "MSA", "CNOUS-CROUS")).count())
note("activations", "Âge manquant", a.filter(F.col("age").isNull()).count())
note("activations", "Code INSEE manquant", a.filter(F.col("code_insee").isNull()).count())
note("activations", "Date illisible", a.filter(F.col("date_activation").isNull()).count())

a = rattacher(a, "code_insee").withColumnRenamed("code_insee", "code_commune")
a = a.join(F.broadcast(communes.select("code_commune", "dep")), "code_commune", "left")
note("activations", "Commune absente du COG 2024 après rattachement", a.filter(F.col("dep").isNull() & F.col("code_commune").isNotNull()).count())

# Correspondance fédérations : nom long Pass'Sport -> nom court (fichier passsport_fede) -> code INJEP
fede = pd.read_csv(BRUTES / "passsport" / "passsport_fede_2024.csv", sep=";", dtype=str)
fede["federation"] = fede["PSP_Fédérations"].str.strip().str.replace(r"\s+", " ", regex=True)
corr = fede[["federation", "PSP_Fédérations_Court"]].drop_duplicates("federation").rename(columns={"PSP_Fédérations_Court": "federation_court"})
lic_noms = pd.read_csv(BRUTES / "licences" / "lic-data-2023.csv", sep=";", usecols=["Code", "Fédération"], dtype=str).drop_duplicates()
corr = corr.merge(lic_noms, left_on="federation_court", right_on="Fédération", how="left").drop(columns="Fédération")
manuel = {"UFOLEP": "413", "FFEPGV": "402", "UGSEL": "602", "2FOPEN": "415", "FFCU (ex UNCU)": "603"}
corr["Code"] = corr.Code.fillna(corr.federation_court.map(manuel))
corr = pd.concat([corr, pd.DataFrame([{"federation": "FEDERATION FRANCAISE DE PULKA ET TRAINEAU A CHIENS",
                                        "federation_court": "FF de Pulka et Traineau à Chiens", "Code": "244"}])])
corr = corr.rename(columns={"Code": "code_fede"})
ecrire_csv(corr, "correspondance_federations.csv")
a = a.join(F.broadcast(spark.createDataFrame(corr.fillna(""))), "federation", "left").withColumn(
    "code_fede", F.when(F.col("code_fede") == "", None).otherwise(F.col("code_fede")))
sans_code = a.filter(F.col("code_fede").isNull()).count()
note("activations", "Activations sans code fédération INJEP (structures non fédérales ou agrément)", sans_code,
     "Loisir sportif marchand, Agrément Sport, Agrément JEP, Junior Stars, FNOMS, Sports populaires")

a = a.withColumn("region", F.trim("region")).withColumn(
    "code_entite", F.coalesce(F.create_map(*[x for k, v in ENTITES.items() for x in (F.lit(k), F.lit(v))])[F.col("region")], F.lit("AC")))
a = a.withColumn("tranche", F.when(F.col("age").between(6, 13), "6-13 ans").when(F.col("age").between(14, 17), "14-17 ans")
                 .when(F.col("age").between(18, 30), "18-30 ans").otherwise("hors 6-30 ans"))
a = a.withColumn("ligne_id", F.monotonically_increasing_id())
cols = ["ligne_id", "saison", "date_activation", "age", "tranche", "sexe", "organisme", "federation", "federation_court",
        "code_fede", "region", "code_entite", "departement", "dep", "commune", "code_commune"]
a.select(*cols).write.mode("overwrite").partitionBy("saison").parquet(str(PROPRE / "activations"))
n_propre = spark.read.parquet(str(PROPRE / "activations")).count()
note("activations", "Lignes écrites en couche propre (aucune supprimée : pas d'identifiant pour dédoublonner)", n_propre)

# ------------------------------------------------------------------ 2. Licences 2019 et 2023
print("2. Licences et clubs INJEP")
for annee in (2019, 2023):
    lic = spark.read.option("header", True).option("sep", ";").csv(str(BRUTES / "licences" / f"lic-data-{annee}.csv"))
    n = lic.count()
    note(f"licences {annee}", "Lignes lues", n)
    jeunes = {f"{s}_{t}": f"{s} - {t} ans" for s in ("F", "H") for t in ("5 à 9", "10 à 14", "15 à 19")}
    lic = lic.select(
        F.col("Code Commune").alias("code_commune"), F.col("Code QPV").alias("code_qpv"), F.col("Département").alias("dep_lic"),
        F.col("Région").alias("region"), F.col("Statut géo").alias("statut_geo"), F.col("Code").alias("code_fede"),
        F.col("Fédération").alias("federation_court"),
        *[F.col(v).cast("long").alias(k.replace(" à ", "_")) for k, v in jeunes.items()],
        F.col("Total").cast("long").alias("total"),
        sum(F.coalesce(F.col(c).cast("long"), F.lit(0)) for c in lic.columns if c.startswith("F - ")).alias("femmes"))
    nr = lic.filter(F.col("code_commune").startswith("NR") | F.col("statut_geo").startswith("NR") | (F.col("code_qpv") == "NR - Non réparti"))
    note(f"licences {annee}", "Lignes « non réparties » (NR) conservées à part, hors cartes", nr.count())
    lic = (rattacher(lic, "code_commune")
           .withColumn("en_qpv", F.col("code_qpv").startswith("Q"))
           .withColumn("jeunes_5_19", sum(F.coalesce(F.col(c), F.lit(0)) for c in lic.columns if c[:2] in ("F_", "H_")))
           .withColumn("jeunes_f_5_19", sum(F.coalesce(F.col(c), F.lit(0)) for c in lic.columns if c[:2] == "F_"))
           .withColumn("millesime", F.lit(annee)))
    lic.write.mode("overwrite").parquet(str(PROPRE / "licences" / f"millesime={annee}"))

    clubs = spark.read.option("header", True).option("sep", ";").csv(str(BRUTES / "licences" / f"clubs-data-{annee}.csv"))
    note(f"clubs {annee}", "Lignes lues", clubs.count())
    clubs = rattacher(clubs.select(F.col("Code Commune").alias("code_commune"), F.col("Département").alias("dep_lic"),
                                   F.col("Code").alias("code_fede"), F.col("Total").cast("long").alias("clubs")), "code_commune")
    clubs.write.mode("overwrite").parquet(str(PROPRE / "clubs" / f"millesime={annee}"))

# ------------------------------------------------------------------ 3. Population INSEE 2021 par âge
print("3. Population INSEE 2021")
pop_csv = BRUTES / "referentiels" / "pop" / "TD_POP1B_2021.csv"
if not pop_csv.exists():
    with zipfile.ZipFile(BRUTES / "referentiels" / "TD_POP1B_2021_csv.zip") as z:
        z.extractall(pop_csv.parent)
pop = spark.read.option("header", True).option("sep", ";").csv(str(pop_csv))
note("population", "Lignes lues (commune x sexe x âge)", pop.count())
pop = pop.filter(F.col("NIVGEO") == "COM").withColumn("age", F.col("AGED100").cast("int")).withColumn("nb", F.col("NB").cast("double"))
pop = rattacher(pop.withColumnRenamed("CODGEO", "code_commune"), "code_commune")
pop = pop.groupBy("code_commune").agg(
    F.sum(F.when(F.col("age").between(6, 13), F.col("nb"))).alias("pop_6_13"),
    F.sum(F.when(F.col("age").between(14, 17), F.col("nb"))).alias("pop_14_17"),
    F.sum(F.when(F.col("age").between(5, 19), F.col("nb"))).alias("pop_5_19"),
    F.sum("nb").alias("pop_totale"))
pop = pop.join(F.broadcast(communes), "code_commune", "left")
pop.write.mode("overwrite").parquet(str(PROPRE / "population"))
note("population", "Communes (COG 2024) avec population", pop.count())

# ------------------------------------------------------------------ 4. ARS (CNAF) par département
print("4. ARS par département")
ars = pd.read_csv(BRUTES / "referentiels" / "ars_s_type_sitfam_d_dep.csv", sep=";", dtype=str, encoding="utf-8-sig")
ars["foyers"] = pd.to_numeric(ars["Nombre foyers ARS"], errors="coerce").fillna(0)
ars["enfants_par_foyer"] = ars["Situation familiale"].str.extract(r"(\d) enfant")[0].astype(float)  # « 3 ou plus » compté 3 (borne basse)
ars = ars[ars.enfants_par_foyer.notna()]
ars["enfants_estimes"] = ars.foyers * ars.enfants_par_foyer
ars = (ars.groupby(["Date référence", "Numéro département", "Nom département"], as_index=False)[["foyers", "enfants_estimes"]].sum()
       .rename(columns={"Date référence": "annee", "Numéro département": "dep", "Nom département": "nom_dep"}))
ars["dep"] = ars.dep.str.zfill(2)
spark.createDataFrame(ars).write.mode("overwrite").parquet(str(PROPRE / "ars"))
note("ars", "Lignes département x année (foyers avec enfants)", len(ars))

ecrire_csv(pd.DataFrame(journal), "journal_nettoyage.csv")
print(f"Terminé en {time.time() - t0:.0f} s")
spark.stop()
