# -*- coding: utf-8 -*-
"""
Lance une requête de sql/05_requetes_analyse.sql depuis le terminal (sans la limite de 30 s de Workbench).
Même connexion que le script 09 (fichier .env).

Exemples :
  python scripts/requete_analyse.py              (liste les requêtes disponibles)
  python scripts/requete_analyse.py q6_departements_peu_couverts
"""
import re
import sys
import time

import pandas as pd

from commun import CODE, mysql_local

texte = (CODE / "sql" / "05_requetes_analyse.sql").read_text(encoding="utf-8")
blocs = {}
for bloc in re.split(r"\n(?=-- \[)", texte):
    m = re.match(r"-- \[(\w+)\]\s*(.*)", bloc)
    if m:
        sql = "\n".join(l for l in bloc.splitlines() if not l.strip().startswith("--")).strip().rstrip(";")
        blocs[m.group(1)] = (m.group(2), sql)

if len(sys.argv) < 2 or sys.argv[1] not in blocs:
    print("Requêtes disponibles :")
    for nom, (titre, _) in blocs.items():
        print(f"  {nom:<32} {titre}")
    raise SystemExit(0)

titre, sql = blocs[sys.argv[1]]
print(f"[{sys.argv[1]}] {titre}\n")
print(sql, "\n")
cnx = mysql_local()
cur = cnx.cursor()
t0 = time.time()
cur.execute(sql)
df = pd.DataFrame(cur.fetchall(), columns=[c[0] for c in cur.description])
print(df.head(20).to_string(index=False))
print(f"\n{len(df)} lignes en {time.time() - t0:.1f} s")
