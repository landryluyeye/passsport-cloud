# -*- coding: utf-8 -*-
"""
=====================================================================
 PASS'SPORT CLOUD · ÉTAPE 4 : MACHINE LEARNING (Colab, scikit-learn)
=====================================================================
Données : 13 790 communes d'au moins 100 jeunes de 6 à 17 ans (couche service/ml_communes).

A. CLUSTERING (non supervisé) : regrouper les communes qui se ressemblent
   1. K-means   : k choisi par la méthode du coude et le score de silhouette -> profils de communes
   2. DBSCAN    : communes « isolées » (bruit) = atypiques, rapprochées des contrôles R1 à R6
B. RÉGRESSION (supervisé) : quel taux de pass une commune « devrait » avoir d'après son territoire ?
   3. Régression linéaire   4. Forêt aléatoire   (cible : pass pour 1 000 jeunes, pondérée par la population)
   Évaluation sur 20 % de communes jamais vues (MAE, R²), comparée à la règle naïve « taux national ».
   L'écart réel - attendu (prédiction hors échantillon, validation croisée) désigne les communes
   où le pass est sous-utilisé : ce sont les cibles d'une campagne.

Sorties : sorties/ml/*.csv, sorties/graphiques/ml_*.png, sous-document « ml » dans Atlas.
Lancement : python scripts/10_machine_learning.py   (≈ 1 min)
"""
import time

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from sklearn.cluster import DBSCAN, KMeans
from sklearn.ensemble import RandomForestRegressor
from sklearn.linear_model import LinearRegression
from sklearn.metrics import mean_absolute_error, r2_score, silhouette_score
from sklearn.model_selection import KFold, cross_val_predict, train_test_split
from sklearn.neighbors import NearestNeighbors
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from commun import LAC, SORTIES, ecrire_csv

t0 = time.time()
GRAINE = 42
ML, G = SORTIES / "ml", SORTIES / "graphiques"
BLEU, ORANGE, AQUA, JAUNE, VIOLET, GRIS = "#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#6250d6", "#9a9890"
ENCRE, ENCRE2, FOND = "#0b0b0b", "#52514e", "#fcfcfb"
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "axes.edgecolor": "#d9d8d4", "axes.labelcolor": ENCRE2,
                     "xtick.color": ENCRE2, "ytick.color": ENCRE2, "axes.spines.top": False, "axes.spines.right": False,
                     "axes.grid": True, "grid.color": "#ecebe8", "axes.axisbelow": True, "figure.facecolor": FOND,
                     "axes.facecolor": FOND, "axes.titleweight": "bold", "axes.titlesize": 12, "axes.titlelocation": "left",
                     "legend.frameon": False})


def fin(fig, nom):
    fig.text(0.01, 0.01, "Source : open data Pass'Sport, INJEP, INSEE, CNAF ; calculs scikit-learn", fontsize=8, color=ENCRE2)
    fig.tight_layout(rect=(0, 0.03, 1, 1))
    fig.savefig(G / nom, dpi=160)
    plt.close(fig)
    print("   figure", nom)


df = pd.read_parquet(LAC / "3_metier" / "service" / "ml_communes")
df["taux_ars_dep"] = df.taux_ars_dep.fillna(df.taux_ars_dep.median())
df["part_filles_pass"] = df.part_filles_pass.fillna(df.part_filles_pass.median())
print(f"{len(df):,} communes".replace(",", " "))
metriques = []

# ------------------------------------------------------------------ A. Variables du clustering
VAR_CLUSTER = {
    "pass_pour_1000": "Pass pour 1 000 jeunes",
    "licences_pour_100": "Licences jeunes pour 100 jeunes",
    "clubs_pour_1000": "Clubs pour 1 000 jeunes",
    "part_filles_pass": "Part des filles dans les pass",
    "taux_ars_dep": "Taux ARS du département",
    "evolution_pass": "Évolution des pass 2022 -> 2024",
}
X = df[list(VAR_CLUSTER)].copy()
for c in ("pass_pour_1000", "licences_pour_100", "clubs_pour_1000", "evolution_pass"):
    X[c] = np.log1p(X[c])                        # variables très asymétriques : le logarithme évite qu'une poignée de communes écrase les autres
Xs = StandardScaler().fit_transform(X)           # même échelle pour toutes : moyenne 0, écart-type 1

# ------------------------------------------------------------------ 1. K-means : choix de k
print("1. K-means")
choix = []
for k in range(2, 9):
    km = KMeans(n_clusters=k, n_init=10, random_state=GRAINE).fit(Xs)
    choix.append({"k": k, "inertie": km.inertia_,
                  "silhouette": silhouette_score(Xs, km.labels_, sample_size=5000, random_state=GRAINE)})
choix = pd.DataFrame(choix)
ecrire_csv(choix, "ml_kmeans_choix_k.csv", ML)
print(choix.round(3).to_string(index=False))
# On retient k = 4 si sa silhouette est proche de la meilleure (lisibilité pour le métier) ; sinon la meilleure
meilleur = int(choix.loc[choix.silhouette.idxmax(), "k"])
K = 4 if choix.set_index("k").silhouette[4] >= 0.9 * choix.silhouette.max() else meilleur
km = KMeans(n_clusters=K, n_init=10, random_state=GRAINE).fit(Xs)
df["cluster_kmeans"] = km.labels_
sil = silhouette_score(Xs, km.labels_, sample_size=5000, random_state=GRAINE)
metriques += [{"modele": "K-means", "indicateur": "k retenu", "valeur": K},
              {"modele": "K-means", "indicateur": "silhouette", "valeur": round(sil, 3)}]

# Nommer chaque profil d'après ses 2 traits les plus marqués (centres en écarts-types)
centres = pd.DataFrame(km.cluster_centers_, columns=list(VAR_CLUSTER))
mots = {"pass_pour_1000": ("pass très utilisé", "pass peu utilisé"), "licences_pour_100": ("beaucoup de licenciés", "peu de licenciés"),
        "clubs_pour_1000": ("beaucoup de clubs", "peu de clubs"), "part_filles_pass": ("pass féminisé", "pass masculin"),
        "taux_ars_dep": ("département modeste", "département aisé"), "evolution_pass": ("pass en forte hausse", "pass en recul")}
noms = {}
for c, ligne in centres.iterrows():
    top = ligne.abs().sort_values(ascending=False).index[:2]
    noms[c] = ", ".join(mots[v][0] if ligne[v] > 0 else mots[v][1] for v in top).capitalize()
df["profil"] = df.cluster_kmeans.map(lambda c: f"P{c + 1} · {noms[c]}")
profils = (df.groupby("profil").agg(communes=("code_commune", "count"), jeunes_6_17=("pop_6_17", "sum"),
                                    **{v: (v, "median") for v in VAR_CLUSTER}).reset_index())
ecrire_csv(profils, "ml_profils_kmeans.csv", ML)
print(profils.round(2).to_string(index=False))

# ------------------------------------------------------------------ 2. DBSCAN : les communes atypiques
print("2. DBSCAN")
MIN_PTS = 2 * Xs.shape[1]                         # règle usuelle : 2 x nombre de variables
dist = np.sort(NearestNeighbors(n_neighbors=MIN_PTS).fit(Xs).kneighbors(Xs)[0][:, -1])
EPS = float(np.quantile(dist, 0.98))             # « coude » des distances : 2 % des communes sont plus isolées
db = DBSCAN(eps=EPS, min_samples=MIN_PTS).fit(Xs)
df["groupe_dbscan"] = db.labels_
df["atypique_dbscan"] = (db.labels_ == -1).astype(int)
n_aty = int(df.atypique_dbscan.sum())
print(f"   eps = {EPS:.2f}, min_samples = {MIN_PTS} : {len(set(db.labels_)) - (1 if -1 in db.labels_ else 0)} groupe(s), {n_aty} communes atypiques")
metriques += [{"modele": "DBSCAN", "indicateur": "eps", "valeur": round(EPS, 2)},
              {"modele": "DBSCAN", "indicateur": "min_samples", "valeur": MIN_PTS},
              {"modele": "DBSCAN", "indicateur": "communes atypiques", "valeur": n_aty}]
# Recoupement avec les contrôles de cohérence (règles R1 à R4 du projet Big Data)
ctrl = pd.read_csv(SORTIES / "powerbi" / "q8_communes_a_controler.csv", sep=";", dtype={"code_commune": str})
top_ctrl = set(ctrl.nsmallest(100, "rang").code_commune)
communs = df[(df.atypique_dbscan == 1) & df.code_commune.isin(top_ctrl)]
print(f"   dont {len(communs)} parmi les 100 communes à contrôler en priorité : {', '.join(communs.libelle_commune.head(8))}")
metriques.append({"modele": "DBSCAN", "indicateur": "atypiques aussi dans le top 100 des contrôles", "valeur": len(communs)})

# ------------------------------------------------------------------ B. Régression : taux de pass attendu par commune
# Cible : pass pour 1 000 jeunes de 6 à 17 ans (2024-2025). Prédire un NOMBRE de pass serait trop facile
# (il suit la population) ; prédire un TAUX oblige le modèle à expliquer pourquoi une commune utilise plus le pass.
print("3-4. Régressions")
df["log_jeunes"] = np.log10(df.pop_6_17)
VAR_REG = ["log_jeunes", "licences_pour_100", "clubs_pour_1000", "taux_ars_dep", "a_qpv", "part_14_17"]
NOMS_REG = {"log_jeunes": "Taille (log des jeunes 6-17 ans)", "licences_pour_100": "Licences jeunes pour 100 jeunes",
            "clubs_pour_1000": "Clubs pour 1 000 jeunes", "taux_ars_dep": "Taux ARS du département", "a_qpv": "Commune avec QPV",
            "part_14_17": "Part des 14-17 ans"}
plafond = df.pass_pour_1000.quantile(0.995)                 # 0,5 % de valeurs extrêmes (ex. Escales) écrêtées pour l'apprentissage
Xr, y = df[VAR_REG].astype(float), df.pass_pour_1000.clip(upper=plafond)
poids = df.pop_6_17                                          # une commune de 10 000 jeunes compte plus qu'une de 100
X_tr, X_te, y_tr, y_te, w_tr, w_te = train_test_split(Xr, y, poids, test_size=0.2, random_state=GRAINE)

naif = np.full(len(y_te), np.average(y_tr, weights=w_tr))   # règle naïve : le taux national pour tout le monde
lin = make_pipeline(StandardScaler(), LinearRegression()).fit(X_tr, y_tr, linearregression__sample_weight=w_tr)
rf = RandomForestRegressor(n_estimators=300, min_samples_leaf=20, random_state=GRAINE, n_jobs=-1).fit(X_tr, y_tr, sample_weight=w_tr)
res = []
for nom, pred in (("Règle naïve (taux national)", naif), ("Régression linéaire", lin.predict(X_te)), ("Forêt aléatoire", rf.predict(X_te))):
    res.append({"modele": nom, "MAE": round(mean_absolute_error(y_te, pred, sample_weight=w_te), 1),
                "R2": round(r2_score(y_te, pred, sample_weight=w_te), 3)})
res = pd.DataFrame(res)
ecrire_csv(res, "ml_regression_performance.csv", ML)
print(res.to_string(index=False))
for r in res.itertuples():
    metriques += [{"modele": r.modele, "indicateur": "MAE (pass pour 1 000 jeunes)", "valeur": r.MAE},
                  {"modele": r.modele, "indicateur": "R²", "valeur": r.R2}]

coef = pd.DataFrame({"variable": VAR_REG, "coefficient_standardise": lin[-1].coef_})
imp = pd.DataFrame({"variable": VAR_REG, "importance_rf": rf.feature_importances_})
expl = coef.merge(imp, on="variable").sort_values("importance_rf", ascending=False)
expl["libelle"] = expl.variable.map(NOMS_REG)
ecrire_csv(expl, "ml_regression_variables.csv", ML)
print(expl.round(3).to_string(index=False))

# Pass attendus pour TOUTES les communes, prédits hors échantillon (validation croisée en 5 plis)
taux_cv = cross_val_predict(RandomForestRegressor(n_estimators=300, min_samples_leaf=20, random_state=GRAINE, n_jobs=-1),
                            Xr, y, cv=KFold(5, shuffle=True, random_state=GRAINE), params={"sample_weight": poids})
df["pass_attendus_rf"] = (taux_cv * df.pop_6_17 / 1000).round(1)
df["ecart_rf"] = (df.pass_2024 - df.pass_attendus_rf).round(1)
df["ecart_rf_pct"] = (100 * df.ecart_rf / np.maximum(df.pass_attendus_rf, 1)).round(1)
sous = df[(df.pop_6_17 >= 1000)].nsmallest(15, "ecart_rf_pct")[["code_commune", "libelle_commune", "dep", "pop_6_17", "pass_2024", "pass_attendus_rf", "ecart_rf_pct"]]
ecrire_csv(sous, "ml_communes_sous_utilisation.csv", ML)
manque = -df.loc[df.ecart_rf < 0, "ecart_rf"].sum()
metriques.append({"modele": "Forêt aléatoire", "indicateur": "pass manquants dans les communes sous la prévision", "valeur": round(manque)})
print(f"   Communes sous la prévision : {int((df.ecart_rf < 0).sum())}, soit {manque:,.0f} pass « manquants »".replace(",", " "))
print(sous.head(8).to_string(index=False))

cols = ["code_commune", "libelle_commune", "dep", "pop_6_17", "pass_2024", "pass_pour_1000", "licences_pour_100", "clubs_pour_1000",
        "part_filles_pass", "taux_ars_dep", "evolution_pass", "a_qpv", "cluster_kmeans", "profil", "atypique_dbscan",
        "pass_attendus_rf", "ecart_rf", "ecart_rf_pct"]
ecrire_csv(df[cols], "ml_communes.csv", ML)
ecrire_csv(pd.DataFrame(metriques), "ml_metriques.csv", ML)

# ------------------------------------------------------------------ Figures
fig, (a1, a2) = plt.subplots(1, 2, figsize=(9, 3.6))
a1.plot(choix.k, choix.inertie, "o-", color=BLEU); a1.set_title("Méthode du coude"); a1.set_xlabel("k"); a1.set_ylabel("inertie")
a2.plot(choix.k, choix.silhouette, "o-", color=ORANGE); a2.set_title("Score de silhouette"); a2.set_xlabel("k")
for a in (a1, a2):
    a.axvline(K, color=GRIS, linestyle="--", linewidth=1)
fin(fig, "ml_01_choix_k.png")

z = centres.copy(); z.index = [f"P{i + 1}" for i in z.index]; z.columns = [VAR_CLUSTER[c] for c in z.columns]
fig, ax = plt.subplots(figsize=(9, 3.8))
im = ax.imshow(z.values, cmap="RdBu_r", vmin=-2, vmax=2, aspect="auto")
ax.set_xticks(range(len(z.columns)), z.columns, rotation=20, ha="right"); ax.set_yticks(range(len(z)), [f"{i} ({(df.cluster_kmeans == n).sum()} communes)" for n, i in enumerate(z.index)])
for i in range(z.shape[0]):
    for j in range(z.shape[1]):
        ax.text(j, i, f"{z.values[i, j]:+.1f}", ha="center", va="center", fontsize=9, color="white" if abs(z.values[i, j]) > 1.2 else ENCRE)
ax.grid(False); ax.set_title(f"Profils K-means : écart à la moyenne (en écarts-types), k = {K}")
fig.colorbar(im, ax=ax, shrink=0.8)
fin(fig, "ml_02_profils_kmeans.png")

fig, ax = plt.subplots(figsize=(7, 4.5))
n = df.atypique_dbscan == 0
ax.scatter(df.licences_pour_100[n], df.pass_pour_1000[n], s=4, color=GRIS, alpha=0.4, label="commune « ordinaire »")
ax.scatter(df.licences_pour_100[~n], df.pass_pour_1000[~n], s=14, color=ORANGE, label=f"atypique DBSCAN ({n_aty})")
ax.set_xscale("log"); ax.set_yscale("log"); ax.set_xlabel("licences jeunes pour 100 jeunes"); ax.set_ylabel("pass pour 1 000 jeunes")
ax.set_title("DBSCAN : les communes isolées des autres"); ax.legend(loc="lower right")
fin(fig, "ml_03_dbscan.png")

fig, (a1, a2) = plt.subplots(1, 2, figsize=(9.5, 4))
p = rf.predict(X_te)
a1.scatter(y_te, p, s=np.clip(w_te / 50, 2, 60), color=BLEU, alpha=0.4); m = max(y_te.max(), p.max())
a1.plot([0, m], [0, m], color=GRIS, linestyle="--")
a1.set_xlabel("pass pour 1 000 jeunes, réel"); a1.set_ylabel("prédit"); a1.set_title(f"Forêt aléatoire, R² = {res.R2.iloc[2]:.2f}")
e = expl.sort_values("importance_rf")
a2.barh(e.libelle, e.importance_rf, color=AQUA); a2.set_title("Importance des variables")
fin(fig, "ml_04_regression.png")

# ------------------------------------------------------------------ Réécriture dans Atlas (sous-document « ml » de chaque commune)
try:
    from commun import mongo_atlas
    from pymongo import UpdateOne
    db = mongo_atlas()
    ops = [UpdateOne({"_id": r.code_commune}, {"$set": {"ml": {"cluster_kmeans": int(r.cluster_kmeans), "profil": r.profil,
                       "atypique_dbscan": bool(r.atypique_dbscan), "pass_attendus_rf": float(r.pass_attendus_rf), "ecart_rf": float(r.ecart_rf)}}})
           for r in df.itertuples()]
    for i in range(0, len(ops), 2000):
        db.communes.bulk_write(ops[i:i + 2000], ordered=False)
    print(f"   Atlas : {db.communes.count_documents({'ml': {'$exists': True}})} communes enrichies")
except Exception as e:
    print("   Atlas non joignable, résultats seulement en CSV :", e)
print(f"Terminé en {time.time() - t0:.0f} s")
