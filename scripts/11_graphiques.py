# -*- coding: utf-8 -*-
"""
=====================================================================
 PASS'SPORT CLOUD · ÉTAPE 3a : GRAPHIQUES PYTHON LUS DANS LES 3 BASES
=====================================================================
Chaque figure interroge directement une base (et non un CSV) :
  g01  MongoDB local  pipeline local_01   activations par saison et âge
  g02  MongoDB Atlas  pipeline atlas_01   pass pour 1 000 jeunes par région
  g03  Neo4j Aura     requête Cypher      fédérations les plus proches du football
  g04  MySQL          procédure stockée   règle 2025 : pass retirés par entité
  g05  MySQL          requête SQL         rentrées de septembre-octobre (effet JO ?)
  g06  plotly (HTML interactif)           départements : clubs contre recours, survol = nom
Lancement : python scripts/11_graphiques.py
"""
import json

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker as mt
import pandas as pd

from commun import CODE, SORTIES, mongo_local, mongo_atlas, neo4j_aura, mysql_local

G = SORTIES / "graphiques"
PIPE = CODE / "mongodb" / "pipelines"
BLEU, ORANGE, AQUA, JAUNE, VIOLET, GRIS = "#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#6250d6", "#9a9890"
ENCRE, ENCRE2, FOND = "#0b0b0b", "#52514e", "#fcfcfb"
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "axes.edgecolor": "#d9d8d4", "axes.labelcolor": ENCRE2,
                     "xtick.color": ENCRE2, "ytick.color": ENCRE2, "axes.spines.top": False, "axes.spines.right": False,
                     "axes.grid": True, "grid.color": "#ecebe8", "axes.axisbelow": True, "figure.facecolor": FOND,
                     "axes.facecolor": FOND, "axes.titleweight": "bold", "axes.titlesize": 12, "axes.titlelocation": "left",
                     "legend.frameon": False})
fr = lambda x, _=None: f"{x:,.0f}".replace(",", " ")


def fin(fig, nom, source):
    fig.text(0.01, 0.01, f"Lu dans : {source}", fontsize=8, color=ENCRE2)
    fig.tight_layout(rect=(0, 0.03, 1, 1))
    fig.savefig(G / nom, dpi=160)
    plt.close(fig)
    print("  ", nom)


pipeline = lambda nom: json.loads((PIPE / f"{nom}.json").read_text(encoding="utf-8"))

# g01 · MongoDB local
d = pd.DataFrame(mongo_local().activations.aggregate(pipeline("local_01_activations_par_saison_et_tranche")))
t = d.pivot(index="saison", columns="tranche", values="activations").fillna(0)
fig, ax = plt.subplots(figsize=(8, 4.2))
bas = 0
for col, c in [("6-13 ans", BLEU), ("14-17 ans", ORANGE), ("18-30 ans", AQUA), ("hors 6-30 ans", GRIS)]:
    if col in t:
        ax.bar(t.index, t[col], bottom=bas, color=c, width=0.55, label=col, edgecolor=FOND, linewidth=2)
        bas = bas + t[col]
for i, v in enumerate(t.sum(axis=1)):
    ax.text(i, v * 1.02, fr(v), ha="center", fontweight="bold", color=ENCRE)
ax.yaxis.set_major_formatter(mt.FuncFormatter(fr)); ax.set_ylim(0, t.sum(axis=1).max() * 1.15)
ax.set_title("Pass'Sport activés par saison et par âge"); ax.legend(ncol=4, loc="upper left")
fin(fig, "g01_saisons_mongodb.png", "MongoDB local, collection activations, pipeline $group")

# g02 · MongoDB Atlas
d = pd.DataFrame(mongo_atlas().communes.aggregate(pipeline("atlas_01_activations_par_region_2024"))).sort_values("pour_1000_jeunes")
fig, ax = plt.subplots(figsize=(8, 5))
ax.barh(d.region, d.pour_1000_jeunes, color=[ORANGE if v < d.pour_1000_jeunes.median() else BLEU for v in d.pour_1000_jeunes])
for y, v in enumerate(d.pour_1000_jeunes):
    ax.text(v + 2, y, f"{v:.0f}", va="center", fontsize=9)
ax.set_title("Pass 2024-2025 pour 1 000 jeunes de 6 à 17 ans, par région")
fin(fig, "g02_regions_atlas.png", "MongoDB Atlas, collection communes, pipeline $unwind > $group")

# g03 · Neo4j
with neo4j_aura() as drv:
    d = pd.DataFrame(drv.execute_query("""MATCH (:Federation {nom: 'FF de Football'})-[r:PROCHE]-(f:Federation)
                                          RETURN f.nom AS federation, r.jaccard AS jaccard ORDER BY jaccard DESC LIMIT 10""",
                                       result_transformer_=lambda r: r.data()))
d = d.sort_values("jaccard")
fig, ax = plt.subplots(figsize=(8, 4.5))
ax.barh(d.federation, d.jaccard, color=VIOLET)
ax.set_xlim(0, 1); ax.set_title("Les fédérations les plus proches du football")
ax.set_xlabel("indice de Jaccard (1 = exactement les mêmes départements)")
fin(fig, "g03_federations_proches_neo4j.png", "Neo4j Aura, relations PROCHE calculées en Cypher")

# g04 et g05 · MySQL
cnx = mysql_local(); cur = cnx.cursor()
cur.callproc("sp_simuler_reforme_2025", [50, 70])
for r in cur.stored_results():
    d = pd.DataFrame(r.fetchall(), columns=[c[0] for c in r.description])
d = d[~d.code_entite.isin(["TOTAL", "inconnu"])].astype({"activations": int, "exclus": int}).sort_values("activations", ascending=False)
fig, ax = plt.subplots(figsize=(8, 4.2))
ax.bar(d.code_entite, d.activations - d.exclus, color=BLEU, label="toujours éligibles (règle 2025)")
ax.bar(d.code_entite, d.exclus, bottom=d.activations - d.exclus, color=ORANGE, label="retirés : 6-13 ans venus par la CAF ou la MSA")
for i, r in enumerate(d.itertuples()):
    ax.text(i, r.activations * 1.02, f"-{100 * r.exclus / r.activations:.0f} %", ha="center", fontweight="bold")
ax.yaxis.set_major_formatter(mt.FuncFormatter(fr)); ax.legend(loc="upper right")
ax.set_title("Si la règle 2025 avait existé en 2024-2025 : pass retirés par entité")
fin(fig, "g04_reforme_mysql.png", "MySQL, procédure stockée sp_simuler_reforme_2025")

cur.execute("""SELECT dt.saison, dt.mois, COUNT(*) AS n FROM fait_activation a JOIN dim_date dt ON dt.date_jour = a.date_jour
               WHERE dt.mois IN (6, 7, 8, 9, 10, 11, 12) GROUP BY dt.saison, dt.mois""")
d = pd.DataFrame(cur.fetchall(), columns=["saison", "mois", "n"])
fig, ax = plt.subplots(figsize=(8, 4))
for s, c in [("2022-2023", AQUA), ("2023-2024", ORANGE), ("2024-2025", BLEU)]:
    x = d[d.saison == s].sort_values("mois")
    ax.plot(x.mois, x.n, "o-", color=c, linewidth=2, label=s)
ax.set_xticks(range(6, 13), ["juin", "juil.", "août", "sept.", "oct.", "nov.", "déc."])
ax.yaxis.set_major_formatter(mt.FuncFormatter(fr)); ax.legend()
ax.set_title("Activations par mois : la rentrée 2024 après les Jeux de Paris")
fin(fig, "g05_rentree_mysql.png", "MySQL, fait_activation x dim_date")

# g06 · plotly interactif (s'ouvre dans le navigateur)
import plotly.express as px
cur.callproc("sp_indicateurs_departements", ["2024-2025"])
for r in cur.stored_results():
    d = pd.DataFrame(r.fetchall(), columns=[c[0] for c in r.description])
cur.execute("""SELECT c.dep, 10000 * SUM(f.clubs) / MAX(d.pop_5_19) AS clubs_pour_10000 FROM fait_club f
               JOIN dim_commune c USING (code_commune) JOIN dim_departement d ON d.dep = c.dep WHERE f.millesime = 2023 GROUP BY c.dep""")
clubs = pd.DataFrame(cur.fetchall(), columns=["dep", "clubs_pour_10000"])
d = d.merge(clubs, on="dep").astype({"recours_ars_pct": float, "clubs_pour_10000": float, "activations": int})
fig = px.scatter(d, x="clubs_pour_10000", y="recours_ars_pct", size="activations", color="code_entite", hover_name="nom",
                 labels={"clubs_pour_10000": "Clubs pour 10 000 jeunes (2023)", "recours_ars_pct": "Recours estimé au pass (%)", "code_entite": "Entité"},
                 title="Départements : offre de clubs et recours au Pass'Sport (2024-2025)")
fig.write_html(G / "g06_departements_interactif.html", include_plotlyjs="cdn")
print("   g06_departements_interactif.html")
