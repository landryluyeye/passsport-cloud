# -*- coding: utf-8 -*-
"""Valide les fichiers PBIR (rapport Power BI au format texte) contre les schémas JSON publiés par Microsoft.
Usage : python valider_pbir.py <dossier_schemas json-schemas/fabric> <dossier .Report>"""
import json, sys, glob, os
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT7
from jsonschema import Draft7Validator

base, rapport = sys.argv[1], sys.argv[2]
res = []
for f in glob.glob(os.path.join(base, "**", "*.json"), recursive=True):
    try:
        d = json.load(open(f, encoding="utf-8"))
    except Exception:
        continue
    if isinstance(d, dict):
        url = "https://developer.microsoft.com/json-schemas/fabric/" + os.path.relpath(f, base).replace(os.sep, "/")
        res.append((url, DRAFT7.create_resource(d)))
        if "$id" in d and d["$id"] != url:
            res.append((d["$id"], DRAFT7.create_resource(d)))
reg = Registry().with_resources(res)
schemas = {i: r.contents for i, r in res}
erreurs = 0
fichiers = [f for f in glob.glob(os.path.join(rapport, "**", "*.json"), recursive=True) if "StaticResources" not in f] + glob.glob(os.path.join(rapport, "*.pbir"))
for f in fichiers:
    d = json.load(open(f, encoding="utf-8"))
    s = d.get("$schema")
    if s not in schemas:
        print("SCHÉMA INCONNU", f, s); erreurs += 1; continue
    v = Draft7Validator(schemas[s], registry=reg)
    errs = list(v.iter_errors(d))
    for e in errs[:5]:
        print("ERREUR", os.path.relpath(f, rapport), "->", "/".join(map(str, e.absolute_path)), ":", e.message[:300])
    erreurs += len(errs)
print(f"{len(fichiers)} fichiers vérifiés, {erreurs} erreur(s)")
sys.exit(1 if erreurs else 0)
