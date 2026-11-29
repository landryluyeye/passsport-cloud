# -*- coding: utf-8 -*-
"""Vérifie que chaque champ utilisé par le rapport et par les mesures DAX existe dans le modèle."""
import json, glob, re, sys
from pathlib import Path
P = Path(__file__).resolve().parent / "PassSport"
m = json.load(open(P / "PassSport.SemanticModel" / "model.bim", encoding="utf-8"))["model"]
cols = {(t["name"], c["name"]) for t in m["tables"] for c in t.get("columns", [])}
mes = {x["name"] for t in m["tables"] for x in t.get("measures", [])}
tabs = {t["name"] for t in m["tables"]}
err = 0
def walk(o):
    global err
    if isinstance(o, dict):
        if "Column" in o and isinstance(o["Column"], dict) and "Entity" in o["Column"].get("Expression", {}).get("SourceRef", {}):
            k = (o["Column"]["Expression"]["SourceRef"]["Entity"], o["Column"]["Property"])
            if k not in cols: print("Colonne absente :", k); err += 1
        if "Measure" in o and isinstance(o["Measure"], dict):
            sr = o["Measure"]["Expression"]["SourceRef"]
            if o["Measure"]["Property"] not in mes: print("Mesure absente :", o["Measure"]["Property"]); err += 1
        if "Entity" in o and isinstance(o["Entity"], str) and o["Entity"] not in tabs: print("Table absente :", o["Entity"]); err += 1
        for v in o.values(): walk(v)
    elif isinstance(o, list):
        for v in o: walk(v)
for f in glob.glob(str(P / "PassSport.Report" / "definition" / "pages" / "*" / "visuals" / "*" / "visual.json")):
    walk(json.load(open(f, encoding="utf-8")))
for t in m["tables"]:
    for x in t.get("measures", []):
        for tb, c in re.findall(r"([A-Za-z_][A-Za-z0-9_]*)\[([^\]]+)\]", x["expression"]):
            if (tb, c) not in cols: print("DAX", x["name"], ": colonne absente", tb, c); err += 1
        for ref in re.findall(r"(?<![A-Za-z0-9_\]])\[([^\]]+)\]", x["expression"]):
            if ref not in mes: print("DAX", x["name"], ": mesure absente", ref); err += 1
for r in m["relationships"]:
    for t, c in [(r["fromTable"], r["fromColumn"]), (r["toTable"], r["toColumn"])]:
        if (t, c) not in cols: print("Relation : colonne absente", t, c); err += 1
print(f"Cohérence modèle / rapport : {err} erreur(s)")
sys.exit(1 if err else 0)
