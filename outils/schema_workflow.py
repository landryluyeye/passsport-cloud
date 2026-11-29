# -*- coding: utf-8 -*-
"""Dessine le schéma du workflow (docs/schemas/workflow.png) : qui lit et écrit quoi, dans le cloud et sur le PC."""
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

RACINE = Path(__file__).resolve().parents[1]
ENCRE, ENCRE2, FOND = "#1f2a2e", "#52514e", "#ffffff"
COUL = {"cloud": "#1baf7a", "local": "#6250d6", "base": "#2a78d6", "outil": "#eda100", "source": "#eb6834"}

fig, ax = plt.subplots(figsize=(16, 9.6))
ax.set_xlim(0, 160); ax.set_ylim(0, 97); ax.axis("off")
fig.patch.set_facecolor(FOND)


def boite(x, y, w, h, titre, lignes, coul, fond=None):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.4,rounding_size=1.2", linewidth=1.8,
                                edgecolor=coul, facecolor=fond or (coul + "14")))
    ax.text(x + w / 2, y + h - 2.6, titre, ha="center", va="top", fontsize=11.5, fontweight="bold", color=ENCRE)
    ax.text(x + w / 2, y + h - 6.2, "\n".join(lignes), ha="center", va="top", fontsize=8.6, color=ENCRE2, linespacing=1.35)
    return (x, y, w, h)


def zone(x, y, w, h, titre, coul):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.4,rounding_size=1.5", linewidth=1.2,
                                edgecolor=coul, facecolor="none", linestyle=(0, (5, 4))))
    ax.text(x + 1.5, y + h - 1.6, titre, fontsize=12, fontweight="bold", color=coul, va="top")


def fleche(a, b, texte="", coul=ENCRE2, rad=0.0, dx=0, dy=0):
    ax.annotate("", xy=b, xytext=a, arrowprops=dict(arrowstyle="-|>", color=coul, linewidth=1.6, shrinkA=2, shrinkB=2,
                                                    connectionstyle=f"arc3,rad={rad}"))
    if texte:
        ax.text((a[0] + b[0]) / 2 + dx, (a[1] + b[1]) / 2 + dy, texte, fontsize=8, color=coul, ha="center",
                bbox=dict(boxstyle="round,pad=0.2", facecolor=FOND, edgecolor="none"))


ax.text(2, 95.5, "Pass'Sport cloud · schéma du workflow", fontsize=17, fontweight="bold", color=ENCRE, va="top")
ax.text(2, 92.3, "4 étapes · 2 postes (Google Colab dans le cloud, PyCharm sur le PC) · 4 bases · tout est versionné sur GitHub",
        fontsize=10.5, color=ENCRE2, va="top")

src = boite(2, 58, 30, 24, "Open data (API)", ["data.gouv.fr : 3 fichiers Pass'Sport", "(4,25 M d'activations)", "INJEP : licences et clubs 2019, 2023",
                                                "INSEE, CNAF, ANCT : population,", "ARS, quartiers prioritaires", "≈ 1,25 Go, 11,6 M de lignes"], COUL["source"])
zone(36, 46, 76, 43.5, "CLOUD", COUL["cloud"])
boite(39, 60, 32, 23, "Google Colab", ["1 · extraction (requests)", "2 · nettoyage PySpark -> Parquet,", "     couche de service",
                                       "4 · machine learning (scikit-learn) :", "K-means, DBSCAN,", "régression linéaire, forêt aléatoire"], COUL["cloud"])
boite(39, 48.5, 32, 8.5, "Google Drive", ["Parquet et CSV partagés avec le PC"], COUL["cloud"])
boite(78, 66, 31, 17, "MongoDB Atlas", ["Free · 3 nœuds · 0,5 Go", "34 918 documents « commune »", "(saisons, licences, ML imbriqués)", "44 Mo utilisés"], COUL["base"])
boite(78, 48, 31, 16.5, "Neo4j Aura", ["Free · 1 serveur", "35 152 nœuds, 53 872 relations", "Région > Département > Commune", "Fédération -PRATIQUEE-> Département"], COUL["base"])
boite(140, 50, 18, 34, "GitHub", ["README", "captures", "schéma du", "workflow", "notebooks", ".ipynb", "pipelines .json", "scripts .sql", "requêtes .cypher", "versions", "étiquetées"], ENCRE2)

zone(36, 1, 122, 41, "POSTE LOCAL (PC Windows)", COUL["local"])
boite(39, 4, 32, 31, "PyCharm", ["scripts .py (même code que Colab)", "ingestion MongoDB local", "chargement MySQL (LOAD DATA)",
                                 "pipelines pymongo aggregate()", "graphiques matplotlib, plotly"], COUL["local"])
boite(80, 23, 26, 13, "MongoDB local", ["Community · port 27017", "4,25 M de documents bruts", "(1,26 Go : trop pour Atlas)"], COUL["base"])
boite(80, 3, 26, 16, "MySQL local", ["Community 8.4 · port 3306", "3 faits, 5 dimensions", "5 fonctions, 5 procédures", "tables pbi_* et ml_communes"], COUL["base"])
boite(116, 26, 28, 11, "MongoDB Compass", ["pipelines à la souris", "exportés en JSON et en Python"], COUL["outil"])
boite(116, 14, 28, 11, "MySQL Workbench", ["SQL, fonctions, procédures", "(Navicat en bonus)"], COUL["outil"])
boite(116, 2.5, 28, 10, "Power BI Desktop", ["10 pages, connecteur MySQL"], COUL["outil"])

fleche((32, 72), (39, 72), "API", COUL["source"], dy=1.5)
fleche((71, 75), (78, 75), "pymongo", COUL["cloud"], dy=1.5)
fleche((71, 64), (78, 57), "neo4j", COUL["cloud"], dx=-1, dy=1.5)
fleche((55, 60), (55, 57), "", COUL["cloud"])
fleche((55, 48.5), (55, 35), "Parquet synchronisé (pas de tunnel ngrok)", COUL["cloud"], dx=14)
fleche((71, 29.5), (80, 29.5), "ingestion", COUL["local"], dy=1.5)
fleche((71, 11), (80, 11), "LOAD DATA", COUL["local"], dy=1.5)
fleche((116, 31), (106, 30), "", COUL["outil"])
fleche((116, 19), (106, 14), "", COUL["outil"])
fleche((116, 7.5), (106, 8), "", COUL["outil"])
fleche((130, 37), (109, 70), "pipelines Atlas", COUL["outil"], dx=6)

legende = "\n".join(["1 · Extraction : Colab + PyCharm", "2 · Traitement : Spark, pipelines", "     MongoDB, Cypher, SQL", "3 · Visualisation : Python", "     et Power BI",
                     "4 · Machine learning :", "     2 x 2 algorithmes"])
ax.text(2, 52, "Les 4 étapes du modèle", fontsize=10.5, fontweight="bold", color=ENCRE, va="top")
ax.text(2, 48, legende, fontsize=9, color=ENCRE2, va="top", linespacing=1.45)
out = RACINE / "docs" / "schemas"
out.mkdir(parents=True, exist_ok=True)
fig.savefig(out / "workflow.png", dpi=150, facecolor=FOND)
print("docs/schemas/workflow.png")
