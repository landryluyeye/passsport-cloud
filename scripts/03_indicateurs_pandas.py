# -*- coding: utf-8 -*-
"""
=====================================================================
 PASS'SPORT CLOUD · TEST : INDICATEURS Q1 À Q5 EN PANDAS + PYARROW (même logique que le script 03 Spark)
=====================================================================
Version « architecture classique » du script 03 : une seule machine, pandas pour le calcul,
PyArrow pour lire et écrire le Parquet. Spark reste la version « passage à l'échelle ».

Ce script ne touche pas aux résultats validés :
  il écrit dans donnees/lac/3_metier_pandas/ et sorties/test_pandas/,
  puis compare chacun de ses chiffres clés et de ses tables à ceux du script 03 Spark (sorties/chiffres_cles.csv,
  donnees/lac/3_metier/). Il affiche « IDENTIQUE » ou l'écart.

Lancement : python scripts/03_indicateurs_pandas.py   (≈ 15 à 30 s)
"""
import time

import numpy as np
import pandas as pd
import pyarrow.dataset as ds

from commun import BRUTES, LAC, SORTIES, ecrire_csv

t0 = time.time()
PROPRE, METIER = LAC / "2_propre", LAC / "3_metier_pandas"
SORTIE = SORTIES / "test_pandas"
METIER.mkdir(parents=True, exist_ok=True); SORTIE.mkdir(parents=True, exist_ok=True)

COLS = ["saison", "dep", "region", "code_entite", "code_commune", "federation", "federation_court", "code_fede",
        "sexe", "age", "tranche", "organisme", "date_activation"]
# PyArrow lit chaque dossier Parquet (plusieurs fichiers, partitions saison= ou millesime=) en colonnes, puis pandas calcule
lire = lambda nom, cols=None: ds.dataset(str(PROPRE / nom), partitioning="hive").to_table(columns=cols).to_pandas()
act = lire("activations", COLS)
lic = lire("licences")
pop = lire("population")
ars = lire("ars")
print(f"Lecture PyArrow : {len(act):,} activations en {time.time() - t0:.1f} s".replace(",", " "))
cles = []


def cle(nom, valeur, unite=""):
    cles.append({"indicateur": nom, "valeur": valeur, "unite": unite})
    print(f"  {nom} : {valeur} {unite}")


def sortir(df, nom):
    """Écrit un résultat en Parquet (PyArrow) et en CSV, dans les dossiers de test."""
    df = df.reset_index(drop=True)
    df.to_parquet(METIER / f"{nom}.parquet", engine="pyarrow", index=False)
    ecrire_csv(df, f"{nom}.csv", SORTIE)
    return df


def r1(x):
    return np.round(x.astype(float), 1)


est_6_17 = act.tranche.isin(["6-13 ans", "14-17 ans"])
est_ars = act.organisme.isin(["CAF", "MSA"])
a24 = act[act.saison == "2024-2025"]

# ------------------------------------------------------------------ Contrôles
print("Contrôles")
tot_lic = lic.groupby("millesime")[["total", "femmes"]].sum()
cle("Licences 2023 (somme des lignes INJEP)", int(tot_lic.loc[2023, "total"]), "licences")
cle("Licences 2019 (somme des lignes INJEP)", int(tot_lic.loc[2019, "total"]), "licences")
cle("Part des femmes dans les licences 2023", round(100 * tot_lic.loc[2023, "femmes"] / tot_lic.loc[2023, "total"], 1), "%")
fede = pd.read_csv(BRUTES / "passsport" / "passsport_fede_2024.csv", sep=";", dtype={"DEP_CODE": str})
fede_dep = fede.groupby("DEP_CODE", as_index=False).PSP_Inscrits.sum().rename(columns={"DEP_CODE": "dep", "PSP_Inscrits": "officiel_2024"})
n24 = a24.groupby("dep", dropna=False).size().rename("activations_2024_2025").reset_index()
ctrl = fede_dep.merge(n24, on="dep", how="outer").fillna({"officiel_2024": 0, "activations_2024_2025": 0, "dep": "inconnu"})
ctrl["ecart_pct"] = 100 * (ctrl.activations_2024_2025 - ctrl.officiel_2024) / ctrl.officiel_2024.where(ctrl.officiel_2024 > 0)
cle("Pass'Sport 2024 officiel (fichier par fédération)", int(fede.PSP_Inscrits.sum()), "jeunes")
cle("Activations 2024-2025 (fichier ligne à ligne)", int(ctrl.activations_2024_2025.sum()), "activations")
cle("Écart absolu médian par département (2024)", round(ctrl.ecart_pct.abs().median(), 2), "%")

# ------------------------------------------------------------------ Q1
print("Q1 Combien et où ?")
saisons = sortir(act.assign(f=act.sexe.eq("F"), t1=act.tranche.eq("6-13 ans"), t2=act.tranche.eq("14-17 ans"), t3=act.tranche.eq("18-30 ans"))
                 .groupby("saison").agg(activations=("saison", "size"), filles=("f", "sum"), a_6_13=("t1", "sum"), a_14_17=("t2", "sum"),
                                        a_18_30=("t3", "sum"), communes=("code_commune", "nunique"), federations=("federation", "nunique"))
                 .reset_index().sort_values("saison"), "q1_saisons")
for _, r in saisons.iterrows():
    cle(f"Activations {r.saison}", int(r.activations), "activations")
cle("Activations sur 3 saisons", int(saisons.activations.sum()), "activations")
cle("Évolution 2023-2024 -> 2024-2025", round(100 * (saisons.activations.iloc[2] / saisons.activations.iloc[1] - 1), 1), "%")

pop_dep = pop.groupby("dep", as_index=False)[["pop_6_13", "pop_14_17"]].sum()
ars24 = ars[ars.annee == "2024"][["dep", "nom_dep", "foyers", "enfants_estimes"]]
m617 = a24.tranche.isin(["6-13 ans", "14-17 ans"])
dep = (a24.assign(a617=m617, a617ars=m617 & a24.organisme.isin(["CAF", "MSA"]))
       .groupby("dep").agg(region=("region", "max"), code_entite=("code_entite", "max"), activations=("dep", "size"),
                           a_6_17=("a617", "sum"), a_6_17_ars=("a617ars", "sum")).reset_index()
       .merge(pop_dep, on="dep", how="left").merge(ars24, on="dep", how="left"))
dep["penetration_6_17_pour_1000"] = r1(1000 * dep.a_6_17 / (dep.pop_6_13 + dep.pop_14_17))
dep["recours_ars_pct"] = r1(100 * dep.a_6_17_ars / dep.enfants_estimes)
dep_pd = sortir(dep.sort_values("dep"), "q1_departements_2024_2025")
nat = dep_pd[dep_pd.enfants_estimes.notna() & dep_pd.pop_6_13.notna()][["a_6_17", "pop_6_13", "pop_14_17", "a_6_17_ars", "enfants_estimes"]].sum()
cle("Pénétration nationale 2024-2025 (pass 6-17 ans pour 1 000 jeunes de 6-17 ans)", round(1000 * nat.a_6_17 / (nat.pop_6_13 + nat.pop_14_17), 1), "pour 1 000")
cle("Recours national estimé (pass 6-17 CAF/MSA / enfants des foyers ARS 2024)", round(100 * nat.a_6_17_ars / nat.enfants_estimes, 1), "%")
dep_ok = dep_pd[dep_pd.recours_ars_pct.notna()].sort_values("recours_ars_pct")
cle("Département au recours le plus faible", f"{dep_ok.iloc[0].nom_dep} ({dep_ok.iloc[0].recours_ars_pct} %)")
cle("Département au recours le plus fort", f"{dep_ok.iloc[-1].nom_dep} ({dep_ok.iloc[-1].recours_ars_pct} %)")

com = (a24[m617].groupby("code_commune").size().rename("a_6_17").reset_index()
       .merge(pop[["code_commune", "libelle_commune", "dep", "pop_6_13", "pop_14_17", "pop_totale"]], on="code_commune", how="right")
       .fillna({"a_6_17": 0}))
com["penetration_6_17_pour_1000"] = r1(1000 * com.a_6_17 / (com.pop_6_13 + com.pop_14_17))
sortir(com, "q1_communes_2024_2025")
qpv = pd.read_csv(BRUTES / "referentiels" / "listeqp2024-cog2025.csv", sep=";", dtype=str)
qpv_com = set(qpv.insee_com.str.replace(r'[="]', "", regex=True).str.zfill(5))
com["commune_avec_qpv"] = com.code_commune.isin(qpv_com)
qc = com.assign(p=com.pop_6_13 + com.pop_14_17).groupby("commune_avec_qpv").agg(a_6_17=("a_6_17", "sum"), pop_6_17=("p", "sum"), communes=("code_commune", "size")).reset_index()
qc["penetration_6_17_pour_1000"] = r1(1000 * qc.a_6_17 / qc.pop_6_17)
qc_pd = sortir(qc, "q1_communes_qpv")
for _, r in qc_pd.iterrows():
    cle(f"Pénétration 2024-2025, communes {'avec' if r.commune_avec_qpv else 'sans'} QPV", r.penetration_6_17_pour_1000, "pour 1 000")

# ------------------------------------------------------------------ Q2
print("Q2 Dans quels sports ?")
fed_pd = sortir(act.groupby(["saison", "federation_court", "code_fede"], dropna=False).size().rename("activations").reset_index(), "q2_federations_saisons")
lic23 = lic[lic.millesime == 2023].groupby("code_fede").agg(licences_5_19_2023=("jeunes_5_19", "sum"), licences_f_5_19_2023=("jeunes_f_5_19", "sum"), licences_2023=("total", "sum")).reset_index()
p22 = act[(act.saison == "2022-2023") & act.age.between(5, 19)]
poids = (p22.assign(f=p22.sexe.eq("F")).groupby(["code_fede", "federation_court"], dropna=False)
         .agg(pass_2022_2023=("f", "size"), pass_filles_2022_2023=("f", "sum")).reset_index().merge(lic23, on="code_fede", how="left"))
poids["poids_pass_pct"] = r1(100 * poids.pass_2022_2023 / poids.licences_5_19_2023)
poids["part_filles_pass_pct"] = r1(100 * poids.pass_filles_2022_2023 / poids.pass_2022_2023)
poids["part_filles_licences_pct"] = r1(100 * poids.licences_f_5_19_2023 / poids.licences_5_19_2023)
poids_pd = sortir(poids.sort_values("pass_2022_2023", ascending=False), "q2_poids_pass_licences_2023")
top = fed_pd[fed_pd.saison == "2024-2025"].sort_values("activations", ascending=False)
tot24 = top.activations.sum()
cle("1re fédération 2024-2025", f"{top.iloc[0].federation_court} ({100 * top.iloc[0].activations / tot24:.1f} %)")
cle("Part des 5 premières fédérations 2024-2025", round(100 * top.head(5).activations.sum() / tot24, 1), "%")
cle("Activations 2024-2025 hors fédération (loisir marchand, agréments)", int(top[top.code_fede.isna()].activations.sum()), "activations")
p = poids_pd[poids_pd.licences_5_19_2023 > 0]
cle("Poids du pass dans les licences 5-19 ans 2023 (toutes fédérations)", round(100 * p.pass_2022_2023.sum() / p.licences_5_19_2023.sum(), 1), "%")

# ------------------------------------------------------------------ Q3
print("Q3 Qui ?")
sortir(act.groupby(["saison", "age", "sexe"], dropna=False).size().rename("activations").reset_index().sort_values(["saison", "age"]), "q3_age_sexe")
cle("Part des filles (3 saisons)", round(100 * saisons.filles.sum() / saisons.activations.sum(), 1), "%")
l23 = lic[lic.millesime == 2023]
cle("Part des filles dans les licences 5-19 ans 2023", round(100 * l23.jeunes_f_5_19.sum() / l23.jeunes_5_19.sum(), 1), "%")
sortir(act.groupby(["saison", "organisme"], dropna=False).size().rename("activations").reset_index(), "q3_organismes")

# ------------------------------------------------------------------ Q4
print("Q4 Quand ?")
jour = sortir(act.groupby(["saison", "date_activation"]).size().rename("activations").reset_index().sort_values("date_activation"), "q4_jours")
pic = jour.sort_values("activations").iloc[-1]
cle("Jour record", f"{pic.date_activation} ({int(pic.activations)} activations)")
d = pd.to_datetime(act.date_activation)
so = d[d.dt.month.isin([9, 10])].dt.year.value_counts()
cle("Activations sept.-oct. 2024 contre sept.-oct. 2023", round(100 * (so.loc[2024] / so.loc[2023] - 1), 1), "%")
pv = (fed_pd[fed_pd.saison.isin(["2023-2024", "2024-2025"])].groupby(["federation_court", "code_fede", "saison"], dropna=False)
      .activations.sum().unstack("saison").rename(columns={"2023-2024": "s2023_2024", "2024-2025": "s2024_2025"}).reset_index())
pv["evolution_pct"] = r1(100 * (pv.s2024_2025 / pv.s2023_2024 - 1))
sortir(pv, "q4_federations_avant_apres_jo")
lq = (lic.assign(commune_avec_qpv=lic.code_commune.isin(qpv_com)).groupby(["millesime", "commune_avec_qpv"])
      .agg(licences_5_19=("jeunes_5_19", "sum"), licences=("total", "sum")).reset_index())
sortir(lq, "q4_licences_qpv_2019_2023")
for q in (True, False):
    v = lq[lq.commune_avec_qpv == q].set_index("millesime")
    cle(f"Licences 5-19 ans, communes {'avec' if q else 'sans'} QPV, 2019 -> 2023", round(100 * (v.loc[2023, 'licences_5_19'] / v.loc[2019, 'licences_5_19'] - 1), 1), "%")
v = lic.groupby("millesime").jeunes_5_19.sum()
cle("Licences 5-19 ans France 2019 -> 2023", round(100 * (v.loc[2023] / v.loc[2019] - 1), 1), "%")

# ------------------------------------------------------------------ Q5
print("Q5 Réforme 2025")
ex_m = a24.tranche.eq("6-13 ans") & a24.organisme.isin(["CAF", "MSA"])
ref = a24.assign(ex=ex_m).groupby("dep", dropna=False).agg(region=("region", "max"), code_entite=("code_entite", "max"),
                                                          activations=("ex", "size"), exclus_6_13=("ex", "sum")).reset_index()
ref["part_exclus_pct"] = r1(100 * ref.exclus_6_13 / ref.activations)
sortir(ref[ref.dep.notna()], "q5_reforme_departements")
tot, ex = int(ref.activations.sum()), int(ref.exclus_6_13.sum())
cle("Activations 2024-2025 de 6-13 ans (CAF/MSA) que la règle 2025 aurait exclues", ex, "activations")
cle("Part des activations 2024-2025 exclues par la règle 2025", round(100 * ex / tot, 1), "%")
cle("Coût théorique 2024-2025 (activations x 50 €)", round(tot * 50 / 1e6, 1), "M€")
cle("Coût théorique règle 2025 sur le même public ((total - exclus) x 70 €)", round((tot - ex) * 70 / 1e6, 1), "M€")
rf = a24.assign(ex=ex_m).groupby("federation_court", dropna=False).agg(activations=("ex", "size"), exclus_6_13=("ex", "sum")).reset_index()
rf["part_exclus_pct"] = r1(100 * rf.exclus_6_13 / rf.activations)
sortir(rf.sort_values("activations", ascending=False), "q5_reforme_federations")

duree = time.time() - t0
ecrire_csv(pd.DataFrame(cles), "chiffres_cles_pandas.csv", SORTIE)
print(f"\nTerminé en {duree:.1f} s (pandas + PyArrow)")

# ------------------------------------------------------------------ Contrôle : mêmes chiffres que Spark ?
print("\nComparaison avec le script 03 Spark")
ref_cles = pd.read_csv(SORTIES / "chiffres_cles.csv", sep=";", encoding="utf-8-sig", dtype=str)
mes = pd.DataFrame(cles).astype({"valeur": str})
comp = ref_cles.merge(mes, on="indicateur", how="inner", suffixes=("_spark", "_pandas"))


def egal(a, b):
    try:
        return abs(float(a) - float(b)) < 1e-6
    except ValueError:
        return str(a).strip() == str(b).strip()


comp["identique"] = [egal(a, b) for a, b in zip(comp.valeur_spark, comp.valeur_pandas)]
for _, r in comp.iterrows():
    print(f"  {'IDENTIQUE' if r.identique else 'ÉCART   '}  {r.indicateur} : Spark {r.valeur_spark} / pandas {r.valeur_pandas}")
tables = []
for nom in ["q1_saisons", "q1_departements_2024_2025", "q1_communes_2024_2025", "q1_communes_qpv", "q2_federations_saisons",
            "q2_poids_pass_licences_2023", "q3_age_sexe", "q3_organismes", "q4_jours", "q4_federations_avant_apres_jo",
            "q4_licences_qpv_2019_2023", "q5_reforme_departements", "q5_reforme_federations"]:
    s = pd.read_parquet(LAC / "3_metier" / nom)
    p_ = pd.read_parquet(METIER / f"{nom}.parquet")
    num = [c for c in s.columns if c in p_.columns and pd.api.types.is_numeric_dtype(s[c])]
    tables.append({"table": nom, "lignes_spark": len(s), "lignes_pandas": len(p_),
                   "sommes_identiques": all(abs(float(s[c].sum()) - float(p_[c].sum())) < 0.5 for c in num)})
tab = pd.DataFrame(tables)
print(tab.to_string(index=False))
ecrire_csv(comp, "comparaison_chiffres_cles.csv", SORTIE)
ecrire_csv(tab, "comparaison_tables.csv", SORTIE)
ok = comp.identique.all() and (tab.lignes_spark == tab.lignes_pandas).all() and tab.sommes_identiques.all()
print(f"\nBilan : {comp.identique.sum()} chiffres clés identiques sur {len(comp)} ; "
      f"{int(((tab.lignes_spark == tab.lignes_pandas) & tab.sommes_identiques).sum())} tables identiques sur {len(tab)} -> {'OK' if ok else 'À VÉRIFIER'}")
