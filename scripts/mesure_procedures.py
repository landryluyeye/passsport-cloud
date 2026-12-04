# -*- coding: utf-8 -*-
"""
=====================================================================
 PASS'SPORT CLOUD · TEST : QUEL GAIN APPORTENT LES PROCÉDURES STOCKÉES ?
=====================================================================
Pour trois procédures du projet, on mesure la même réponse obtenue de trois façons (médiane de 3 mesures) :
  A. CALL de la procédure stockée                     (la logique vit dans la base)
  B. le même SELECT envoyé depuis Python              (la logique vit dans le code client)
  C. sans calcul en base : on rapatrie les lignes et pandas calcule   (« tout côté client »)
Puis on vérifie que A, B et C donnent le même résultat.

Lecture seule : aucune table n'est modifiée (sp_simuler_reforme_2025, qui réécrit une table, n'est pas mesurée).
Résultat : sorties/test_pandas/mesure_procedures.csv
Lancement : python scripts/mesure_procedures.py   (≈ 2 à 5 min selon le PC ; MySQL80 doit tourner)
"""
import statistics
import time
import warnings

import pandas as pd

from commun import SORTIES, ecrire_csv, mysql_local

SORTIE = SORTIES / "test_pandas"; SORTIE.mkdir(parents=True, exist_ok=True)
cnx = mysql_local()
REPET = 3
warnings.simplefilter("ignore")


def call(proc, args):
    cur = cnx.cursor(); cur.callproc(proc, args)
    res = next(iter(cur.stored_results()))
    return pd.DataFrame(res.fetchall(), columns=[c[0] for c in res.description])


def select(sql, params=()):
    cur = cnx.cursor(); cur.execute(sql, params)
    return pd.DataFrame(cur.fetchall(), columns=[c[0] for c in cur.description])


CAS = {
    "sp_top_federations('2024-2025', 5)": {
        "A": lambda: call("sp_top_federations", ["2024-2025", 5]),
        "B": lambda: select("""SELECT a.federation, COUNT(*) AS activations, ROUND(100 * AVG(b.sexe = 'F'), 1) AS part_filles_pct
                               FROM fait_activation a JOIN dim_date dt ON dt.date_jour = a.date_jour
                               JOIN dim_beneficiaire b ON b.id_beneficiaire = a.id_beneficiaire
                               WHERE dt.saison = %s GROUP BY a.federation ORDER BY activations DESC LIMIT 5""", ("2024-2025",)),
        "C": lambda: (lambda d: d.assign(f=d.sexe.eq("F")).groupby("federation").agg(activations=("f", "size"), part_filles_pct=("f", "mean"))
                      .assign(part_filles_pct=lambda x: (100 * x.part_filles_pct).round(1)).sort_values("activations", ascending=False).head(5).reset_index())(
            select("""SELECT a.federation, b.sexe FROM fait_activation a JOIN dim_date dt ON dt.date_jour = a.date_jour
                      JOIN dim_beneficiaire b ON b.id_beneficiaire = a.id_beneficiaire WHERE dt.saison = %s""", ("2024-2025",))),
        "cle": "activations",
    },
    "sp_kri_mensuel('OCC')": {
        "A": lambda: call("sp_kri_mensuel", ["OCC"]),
        "B": lambda: select("""SELECT code_entite, mois, activations, alertes_r1_r4, taux_r1_r4_pct, fn_feu_tricolore(taux_r1_r4_pct) AS feu
                               FROM pbi_q8_kri_mensuel WHERE code_entite = %s ORDER BY mois""", ("OCC",)),
        "C": lambda: select("SELECT code_entite, mois, activations, alertes_r1_r4, taux_r1_r4_pct FROM pbi_q8_kri_mensuel")
                     .query("code_entite == 'OCC'").sort_values("mois"),
        "cle": "activations",
    },
    "sp_indicateurs_departements('2024-2025')": {
        "A": lambda: call("sp_indicateurs_departements", ["2024-2025"]),
        "B": lambda: select("""SELECT d.dep, COUNT(*) AS activations
                               FROM fait_activation a JOIN dim_date dt ON dt.date_jour = a.date_jour
                               JOIN dim_beneficiaire b ON b.id_beneficiaire = a.id_beneficiaire
                               JOIN dim_departement d ON d.dep = a.dep
                               WHERE dt.saison = %s GROUP BY d.dep""", ("2024-2025",)),
        "C": lambda: select("""SELECT a.dep FROM fait_activation a JOIN dim_date dt ON dt.date_jour = a.date_jour
                               JOIN dim_beneficiaire b ON b.id_beneficiaire = a.id_beneficiaire
                               JOIN dim_departement d ON d.dep = a.dep WHERE dt.saison = %s""", ("2024-2025",))
                     .groupby("dep").size().rename("activations").reset_index(),
        "cle": "activations",
    },
}
LIBELLE = {"A": "A. CALL procédure stockée", "B": "B. même SELECT depuis Python", "C": "C. lignes rapatriées, calcul pandas"}

mesures = []
for nom, cas in CAS.items():
    print(nom)
    totaux = {}
    for k in "ABC":
        temps = []
        for _ in range(REPET):
            t = time.perf_counter(); df = cas[k](); temps.append(time.perf_counter() - t)
        totaux[k] = int(pd.to_numeric(df[cas["cle"]]).sum())
        med = statistics.median(temps)
        mesures.append({"procedure": nom, "methode": LIBELLE[k], "secondes_mediane": round(med, 3), "lignes": len(df), "total_controle": totaux[k]})
        print(f"  {LIBELLE[k]:38s} {med:8.3f} s   ({len(df)} lignes, total {totaux[k]})")
    print(f"  -> mêmes résultats : {'OUI' if len(set(totaux.values())) == 1 else 'NON, à vérifier'}")

ecrire_csv(pd.DataFrame(mesures), "mesure_procedures.csv", SORTIE)
print("\nRésultat écrit dans sorties/test_pandas/mesure_procedures.csv")
