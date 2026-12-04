# -*- coding: utf-8 -*-
"""
=====================================================================
 PASS'SPORT CLOUD · 13 : CLUSTERING DES SPORTS ET DES TERRITOIRES (K-means)
=====================================================================
Complète le script 10 (qui regroupe des communes) par deux nouveaux regroupements :

A. LES SPORTS : les fédérations qui reçoivent au moins 1 000 pass en 2024-2025, décrites par 6 variables
   pass reçus (log), part des filles, âge moyen, part des 14-17 ans (seuls gardés par la règle 2025),
   poids du pass dans les licences jeunes 2023, évolution des pass 2022-2023 -> 2024-2025.
B. LES TERRITOIRES : les départements, décrits par leur « panier de sports » (part de chacune des
   12 fédérations les plus demandées dans leurs pass 2024-2025), puis résumés par région.

k est choisi par le score de silhouette (k de 3 à 6). pandas + scikit-learn, données lues dans le lac Parquet.
Sorties : sorties/ml/clusters_sports.csv, clusters_sports_profils.csv, clusters_territoires.csv,
          clusters_territoires_profils.csv, clusters_territoires_regions.csv ; sorties/graphiques/ml_05_*.png, ml_06_*.png
Lancement : python scripts/13_clustering_sports_territoires.py   (≈ 30 s)
"""
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import pyarrow.dataset as ds
from sklearn.cluster import KMeans
from sklearn.decomposition import PCA
from sklearn.metrics import silhouette_score
from sklearn.preprocessing import StandardScaler

from commun import LAC, SORTIES, ecrire_csv

GRAINE = 42
ML, G = SORTIES / "ml", SORTIES / "graphiques"
ML.mkdir(parents=True, exist_ok=True); G.mkdir(parents=True, exist_ok=True)
COULEURS = ["#1F8A7E", "#D9734E", "#6250D6", "#E8B04B", "#6B7B7D", "#0E4D47"]
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "axes.spines.top": False, "axes.spines.right": False,
                     "axes.titleweight": "bold", "axes.titlelocation": "left", "figure.facecolor": "white"})
lire = lambda nom, cols=None: ds.dataset(str(LAC / "2_propre" / nom), partitioning="hive").to_table(columns=cols).to_pandas()


def mettre_a_part(X, index, nom):
    """Les points qui formeraient à eux seuls un groupe (moins de 3 membres) sont mis à part puis le calcul est refait."""
    garde = np.ones(len(X), bool)
    for _ in range(3):
        k, _ = choisir_k(X[garde], nom, bavard=False)
        lab = KMeans(k, n_init=20, random_state=GRAINE).fit_predict(X[garde])
        petits = [c for c in set(lab) if (lab == c).sum() < 3]
        if not petits:
            break
        garde[np.where(garde)[0][np.isin(lab, petits)]] = False
    print(f"   mis à part (trop atypiques pour un groupe) : {', '.join(map(str, index[~garde])) or 'aucun'}")
    return garde


def choisir_k(X, nom, bavard=True):
    scores = {k: silhouette_score(X, KMeans(k, n_init=20, random_state=GRAINE).fit_predict(X)) for k in range(3, 7)}
    k = max(scores, key=scores.get)
    if bavard: print(f"   {nom} : silhouette " + ", ".join(f"k={a} {b:.2f}" for a, b in scores.items()) + f" -> k = {k}")
    return k, scores[k]


# ------------------------------------------------------------------ données
act = lire("activations", ["saison", "code_fede", "federation_court", "sexe", "age", "dep", "region"])
act["saison"] = act.saison.astype(str)
a24 = act[act.saison.str.startswith("2024")]
a22 = act[act.saison.str.startswith("2022")]
lic = lire("licences", ["millesime", "code_fede", "jeunes_5_19"])
lic = lic[lic.millesime == 2023].groupby("code_fede").jeunes_5_19.sum()

# ------------------------------------------------------------------ A. sports
print("A. Clustering des sports (fédérations)")
f = a24.groupby(["code_fede", "federation_court"]).agg(pass_=("age", "size"), part_filles=("sexe", lambda s: (s == "F").mean()),
                                                      age_moyen=("age", "mean"), part_14_17=("age", lambda s: s.between(14, 17).mean())).reset_index()
f = f[f.pass_ >= 1000].copy()
f["poids_pass_licences"] = f.pass_ / f.code_fede.map(lic)
f["evolution_pass"] = f.pass_ / f.code_fede.map(a22.groupby("code_fede").size()) - 1
f = f.replace([np.inf, -np.inf], np.nan).dropna()
VARS = ["log_pass", "part_filles", "age_moyen", "part_14_17", "poids_pass_licences", "evolution_pass"]
f["log_pass"] = np.log10(f.pass_)
f["evolution_pass"] = f.evolution_pass.clip(-0.5, 2)
garde = mettre_a_part(StandardScaler().fit_transform(f[VARS]), f.federation_court.values, "sports")
a_part_sports = f[~garde].federation_court.tolist()
f = f[garde].copy()
X = StandardScaler().fit_transform(f[VARS])
k, sil = choisir_k(X, f"{len(f)} fédérations")
f["cluster"] = KMeans(k, n_init=20, random_state=GRAINE).fit_predict(X)
prof = f.groupby("cluster").agg(federations=("code_fede", "size"), pass_total=("pass_", "sum"), part_filles=("part_filles", "mean"),
                                age_moyen=("age_moyen", "mean"), part_14_17=("part_14_17", "mean"), poids_pass_licences=("poids_pass_licences", "median"),
                                evolution_pass=("evolution_pass", "median")).reset_index()
prof["exemples"] = prof.cluster.map(lambda c: ", ".join(f[f.cluster == c].nlargest(4, "pass_").federation_court))
prof["silhouette"] = round(sil, 2)
prof["mis_a_part"] = " / ".join(a_part_sports)
ecrire_csv(f.sort_values(["cluster", "pass_"], ascending=[True, False]), "clusters_sports.csv", ML)
ecrire_csv(prof, "clusters_sports_profils.csv", ML)
print(prof[["cluster", "federations", "pass_total", "part_filles", "age_moyen", "part_14_17", "exemples"]].round(2).to_string(index=False))

xy = PCA(2, random_state=GRAINE).fit_transform(X)
fig, ax = plt.subplots(figsize=(10, 6))
for c in range(k):
    m = f.cluster.values == c
    ax.scatter(xy[m, 0], xy[m, 1], s=20 + 120 * (f.log_pass[m] - f.log_pass.min()), color=COULEURS[c], alpha=.75, label=f"Profil {c + 1} : {prof.exemples[c].split(',')[0]}…")
for i in f.nlargest(14, "pass_").index:
    p = f.index.get_loc(i)
    ax.annotate(f.federation_court[i].replace("FF de ", "").replace("FF d'", "")[:22], xy[p], fontsize=8, xytext=(4, 3), textcoords="offset points")
ax.set_title(f"Sports qui se ressemblent (K-means, k = {k}, silhouette {sil:.2f}) : pass 2024-2025")
ax.set_xlabel("axe 1 (ACP)"); ax.set_ylabel("axe 2 (ACP)"); ax.legend(fontsize=8, loc="best")
fig.text(0.01, 0.01, "Source : open data Pass'Sport, INJEP ; taille du point = nombre de pass ; calculs scikit-learn", fontsize=8, color="#52514e")
fig.tight_layout(rect=(0, 0.03, 1, 1)); fig.savefig(G / "ml_05_clusters_sports.png", dpi=160); plt.close(fig)

# ------------------------------------------------------------------ B. territoires
print("\nB. Clustering des territoires (départements, panier de sports)")
top = a24.federation_court.value_counts().head(12).index
d = pd.crosstab(a24.dep, a24.federation_court.where(a24.federation_court.isin(top), "Autres"), normalize="index")
d = d[a24.groupby("dep").size().reindex(d.index) >= 500]
garde2 = mettre_a_part(StandardScaler().fit_transform(d), d.index.values, "territoires")
a_part_dep = d.index[~garde2].tolist()
d = d[garde2]
X2 = StandardScaler().fit_transform(d)
k2, sil2 = choisir_k(X2, f"{len(d)} départements")
lab = KMeans(k2, n_init=20, random_state=GRAINE).fit_predict(X2)
dd = d.assign(cluster=lab).reset_index()
dd["region"] = dd.dep.map(a24.drop_duplicates("dep").set_index("dep").region)
p2 = dd.groupby("cluster")[list(d.columns)].mean()
p2.insert(0, "departements", dd.groupby("cluster").size())
p2["signature"] = [", ".join(f"{c} +{100 * v:.0f} pts" for c, v in (p2.loc[c, d.columns] - d.mean()).nlargest(2).items()) for c in p2.index]
p2["exemples"] = [", ".join(dd[dd.cluster == c].dep.head(6)) for c in p2.index]
p2["silhouette"] = round(sil2, 2)
p2["mis_a_part"] = " / ".join(map(str, a_part_dep))
reg = pd.crosstab(dd.region, dd.cluster).rename(columns=lambda c: f"profil_{c + 1}")
ecrire_csv(dd, "clusters_territoires.csv", ML)
ecrire_csv(p2.reset_index(), "clusters_territoires_profils.csv", ML)
ecrire_csv(reg.reset_index(), "clusters_territoires_regions.csv", ML)
print(p2[["departements", "signature", "exemples"]].to_string())

fig, ax = plt.subplots(figsize=(11, 4.8))
ecart = (p2[d.columns] - d.mean()) * 100
im = ax.imshow(ecart.values, cmap="RdBu_r", vmin=-8, vmax=8, aspect="auto")
ax.set_xticks(range(len(d.columns)), [c.replace("FF de ", "").replace("FF d'", "")[:16] for c in d.columns], rotation=35, ha="right", fontsize=8)
ax.set_yticks(range(k2), [f"Profil {c + 1} ({n} dép.)" for c, n in zip(p2.index, p2.departements)])
for i in range(k2):
    for j in range(len(d.columns)):
        ax.text(j, i, f"{ecart.values[i, j]:+.0f}", ha="center", va="center", fontsize=7.5)
ax.set_title(f"Paniers de sports des départements (K-means, k = {k2}) : écart à la moyenne, en points")
fig.colorbar(im, ax=ax, shrink=.8)
fig.text(0.01, 0.01, "Source : open data Pass'Sport 2024-2025 ; calculs scikit-learn", fontsize=8, color="#52514e")
fig.tight_layout(rect=(0, 0.03, 1, 1)); fig.savefig(G / "ml_06_clusters_territoires.png", dpi=160); plt.close(fig)
print("\nRésultats : sorties/ml/clusters_*.csv ; graphiques ml_05_clusters_sports.png et ml_06_clusters_territoires.png")
