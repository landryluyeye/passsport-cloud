# -*- coding: utf-8 -*-
"""Dessine la maquette (emplacement et titre de chaque visuel) des pages du rapport, pour contrôle visuel."""
import json, glob, sys
from pathlib import Path
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Rectangle
P = Path(__file__).resolve().parent / "PassSport" / "PassSport.Report" / "definition" / "pages"
ordre = json.load(open(P / "pages.json"))["pageOrder"]
out = Path(sys.argv[1]); out.mkdir(parents=True, exist_ok=True)
for i, pg in enumerate(ordre):
    meta = json.load(open(P / pg / "page.json"))
    fig, ax = plt.subplots(figsize=(19.2, 10.8), dpi=50)
    ax.set_xlim(0, 1920); ax.set_ylim(1080, 0); ax.axis("off"); ax.add_patch(Rectangle((0, 0), 1920, 1080, color="#F4F7F7"))
    for f in glob.glob(str(P / pg / "visuals" / "*" / "visual.json")):
        v = json.load(open(f)); p = v["position"]; vis = v["visual"]; t = vis["visualType"]
        fond = "#FFFFFF"
        try: fond = vis["visualContainerObjects"]["background"][0]["properties"]["color"]["solid"]["color"]["expr"]["Literal"]["Value"].strip("'")
        except Exception: pass
        try: fond = vis["objects"]["fill"][1]["properties"]["fillColor"]["solid"]["color"]["expr"]["Literal"]["Value"].strip("'")
        except Exception: pass
        ax.add_patch(Rectangle((p["x"], p["y"]), p["width"], p["height"], facecolor=fond, edgecolor="#9DBDBA", lw=1.5))
        lab = t
        try: lab = vis["visualContainerObjects"]["title"][0]["properties"]["text"]["expr"]["Literal"]["Value"].strip("'")
        except Exception: pass
        if t == "textbox": lab = vis["objects"]["general"][0]["properties"]["paragraphs"][0]["textRuns"][0]["value"]
        if t == "actionButton": lab = vis["objects"]["text"][1]["properties"]["text"]["expr"]["Literal"]["Value"].strip("'")
        if t == "cardVisual": lab = "KPI · " + vis["query"]["queryState"]["Data"]["projections"][0]["nativeQueryRef"]
        if t == "slicer": lab = "Segment · " + vis["query"]["queryState"]["Values"]["projections"][0]["nativeQueryRef"]
        clair = fond.upper() in ("#FFFFFF", "#F4F7F7")
        ax.text(p["x"] + 10, p["y"] + 12, (lab if t in ("textbox", "actionButton", "cardVisual", "slicer", "pageNavigator") else f"{t} · {lab}")[:95],
                fontsize=11, va="top", color="#1F2D2C" if clair else "white", wrap=True)
    ax.set_title(f"{i} · {meta['displayName']}", fontsize=16, loc="left")
    fig.savefig(out / f"page_{i}.png", bbox_inches="tight"); plt.close(fig)
print("ok")
