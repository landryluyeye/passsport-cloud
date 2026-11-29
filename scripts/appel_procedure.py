# -*- coding: utf-8 -*-
"""
Appelle une procédure stockée MySQL depuis le terminal (sans limite de durée, contrairement à Workbench).
Utilise la même connexion que le script 09 (fichier .env).

Exemples :
  python scripts/appel_procedure.py sp_simuler_reforme_2025 50 80
  python scripts/appel_procedure.py sp_kri_mensuel IDF
  python scripts/appel_procedure.py sp_top_federations 2023-2024 5
"""
import sys
import time
import warnings

import pandas as pd

from commun import mysql_local

if len(sys.argv) < 2:
    raise SystemExit(__doc__)
proc = sys.argv[1]
args = [int(a) if a.lstrip("-").isdigit() else a for a in sys.argv[2:]]

cnx = mysql_local()
cur = cnx.cursor()
t0 = time.time()
cur.callproc(proc, args)
with warnings.catch_warnings():
    warnings.simplefilter("ignore", DeprecationWarning)
    for res in cur.stored_results():
        df = pd.DataFrame(res.fetchall(), columns=[c[0] for c in res.description])
        print(df.to_string(index=False))
cnx.commit()
print(f"\nCALL {proc}{tuple(args)} terminé en {time.time() - t0:.1f} s")
