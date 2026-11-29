# -*- coding: utf-8 -*-
"""
=====================================================================
 PASS'SPORT CLOUD · ÉTAPE 2i : MYSQL LOCAL, SCHÉMA EN ÉTOILE (PyCharm)
=====================================================================
Colab n'écrit pas dans MySQL (pas de tunnel ngrok) : ce script, lancé sur le PC, lit les Parquet
produits par Spark (dossier synchronisé avec Google Drive) et :
  1. exécute sql/02_schema_etoile.sql, 03_fonctions.sql, 04_procedures.sql ;
  2. remplit les dimensions et les faits (fait_activation par LOAD DATA LOCAL INFILE : 4,25 M de lignes) ;
  3. copie les tables d'indicateurs de Spark (sorties/powerbi/*.csv) en tables pbi_* pour Power BI ;
  4. charge les résultats du machine learning (sorties/ml/ml_communes.csv) s'ils existent ;
  5. appelle les procédures et rejoue sql/05_requetes_analyse.sql (résultats dans sorties/mysql/).

Lancement : python scripts/09_chargement_mysql.py            (chargement complet, 5 à 30 min selon le PC)
            python scripts/09_chargement_mysql.py requetes   (reprise : procédures et requêtes seulement)
"""
import re
import tempfile
import sys
import time
import warnings
from pathlib import Path

import pandas as pd
import pyarrow.dataset as ds
from sqlalchemy import create_engine
from sqlalchemy.engine import URL

from commun import CODE, LAC, SORTIES, mysql_local, secret, ecrire_csv

t0 = time.time()
PROPRE, SERVICE = LAC / "2_propre", LAC / "3_metier" / "service"
SQL = CODE / "sql"
SORTIE = SORTIES / "mysql"
SORTIE.mkdir(exist_ok=True)
cnx = mysql_local()
cur = cnx.cursor()
moteur = create_engine(URL.create("mysql+mysqlconnector", username=secret("MYSQL_USER", "root"), password=secret("MYSQL_PASSWORD"),
                                  host=secret("MYSQL_HOST", "localhost"), port=int(secret("MYSQL_PORT", "3306")), database="passsport"))


def executer_fichier(nom):
    """Exécute un fichier .sql écrit pour Workbench (gère les blocs DELIMITER $$ des fonctions et procédures)."""
    texte = (SQL / nom).read_text(encoding="utf-8")
    texte = "\n".join(l for l in texte.splitlines() if not l.strip().startswith("--"))
    morceaux = re.split(r"DELIMITER \$\$|DELIMITER ;", texte)
    for i, m in enumerate(morceaux):
        sep = "$$" if i % 2 == 1 else ";"
        for instr in m.split(sep):
            if instr.strip():
                cur.execute(instr)
    print(f"  {nom} exécuté")


def charger_csv(df, table, colonnes):
    """LOAD DATA LOCAL INFILE : 10 à 50 fois plus rapide que des INSERT ligne à ligne."""
    with tempfile.NamedTemporaryFile("w", suffix=".csv", delete=False, encoding="utf-8", newline="") as f:
        # lineterminator="\n" : sinon pandas écrit des fins de ligne Windows (\r\n) sur le PC, et le \r reste collé
        # à la dernière colonne (dep, nom…), ce qui casse les jointures
        df[colonnes].to_csv(f, index=False, header=False, sep="\t", na_rep="\\N", lineterminator="\n")
        chemin = Path(f.name).as_posix()
    cur.execute(f"LOAD DATA LOCAL INFILE '{chemin}' INTO TABLE {table} FIELDS TERMINATED BY '\\t' "
                f"LINES TERMINATED BY '\\n' ({', '.join(colonnes)})")
    Path(chemin).unlink()


# Reprise : « python scripts/09_chargement_mysql.py requetes » saute le chargement (étapes 1 à 4)
# et ne rejoue que les procédures et les requêtes, sur les tables déjà chargées.
REPRISE = len(sys.argv) > 1 and sys.argv[1] == "requetes"
ml = SORTIES / "ml" / "ml_communes.csv"
if REPRISE:
    print("Reprise : tables déjà chargées, procédures et requêtes seulement")
else:
    print("1. Schéma, fonctions, procédures")
    for f in ("02_schema_etoile.sql", "03_fonctions.sql"):
        executer_fichier(f)
    cur.execute("SET FOREIGN_KEY_CHECKS = 0")

    print("2. Dimensions")
    dep = pd.read_parquet(SERVICE / "departements")
    dep = dep[dep.dep.notna()].copy()
    dep["code_entite"] = dep.code_entite.fillna("AC")
    charger_csv(dep.round(0), "dim_departement", ["dep", "nom", "region", "code_entite", "pop_6_13", "pop_14_17", "pop_5_19", "pop_totale", "enfants_ars_2024"])
    com = pd.read_parquet(SERVICE / "communes", columns=["_id", "nom", "dep", "a_qpv", "population"])
    com = com.join(pd.json_normalize(com.population.tolist())).rename(columns={"_id": "code_commune"})
    com["a_qpv"] = com.a_qpv.astype(int)
    charger_csv(com.round(1), "dim_commune", ["code_commune", "nom", "dep", "a_qpv", "pop_6_13", "pop_14_17", "pop_5_19"])
    fed = pd.read_parquet(SERVICE / "federations").dropna(subset=["code_fede"])
    charger_csv(fed, "dim_federation", ["code_fede", "nom"])
    benef = pd.DataFrame([(a * 2 + (s == "M"), a, s) for a in range(0, 100) for s in ("F", "M")], columns=["id_beneficiaire", "age", "sexe"])
    cur.executemany("INSERT INTO dim_beneficiaire VALUES (%s, %s, %s, fn_tranche_age(%s))",
                    [(int(i), int(a), s, int(a)) for i, a, s in benef.itertuples(index=False)])
    dates = pd.DataFrame({"date_jour": pd.date_range("2022-06-01", "2025-12-31")})
    cur.executemany("INSERT INTO dim_date VALUES (%s, %s, %s, %s, %s, fn_saison(%s), %s)",
                    [(d.date(), d.year, d.month, ["janvier", "février", "mars", "avril", "mai", "juin", "juillet", "août", "septembre",
                      "octobre", "novembre", "décembre"][d.month - 1], d.isoweekday(), d.date(), int(d.month in (9, 10))) for d in dates.date_jour])

    print("3. Faits")
    act = ds.dataset(str(PROPRE / "activations"), partitioning="hive").to_table(
        columns=["ligne_id", "date_activation", "age", "sexe", "organisme", "code_fede", "federation_court", "code_commune", "dep"]).to_pandas()
    act["id_beneficiaire"] = (act.age * 2 + (act.sexe == "M")).astype("Int64")
    act = act.rename(columns={"ligne_id": "id_activation", "date_activation": "date_jour", "federation_court": "federation"})
    charger_csv(act, "fait_activation", ["id_activation", "date_jour", "id_beneficiaire", "organisme", "code_fede", "federation", "code_commune", "dep"])
    print(f"  fait_activation : {len(act):,} lignes".replace(",", " "))
    del act  # libère environ 1 Go de RAM côté Python avant les requêtes MySQL
    lic = ds.dataset(str(PROPRE / "licences"), partitioning="hive").to_table(
        columns=["millesime", "code_commune", "code_fede", "total", "jeunes_5_19", "jeunes_f_5_19", "en_qpv"]).to_pandas()
    lic["millesime"] = lic.millesime.astype(int)
    lic = lic.groupby(["millesime", "code_commune", "code_fede"], as_index=False).agg(
        licences=("total", "sum"), jeunes_5_19=("jeunes_5_19", "sum"), jeunes_f_5_19=("jeunes_f_5_19", "sum"), en_qpv=("en_qpv", "sum"))
    charger_csv(lic, "fait_licence", ["millesime", "code_commune", "code_fede", "licences", "jeunes_5_19", "jeunes_f_5_19", "en_qpv"])
    clu = ds.dataset(str(PROPRE / "clubs"), partitioning="hive").to_table().to_pandas()
    clu["millesime"] = clu.millesime.astype(int)
    clu = clu.groupby(["millesime", "code_commune", "code_fede"], as_index=False).clubs.sum()
    charger_csv(clu, "fait_club", ["millesime", "code_commune", "code_fede", "clubs"])
    cur.execute("SET FOREIGN_KEY_CHECKS = 1")

    print("4. Tables d'indicateurs pour Power BI (pbi_*) et résultats ML")
    for f in sorted((SORTIES / "powerbi").glob("*.csv")):
        df = pd.read_csv(f, sep=";", encoding="utf-8-sig", dtype={"dep": str, "code_commune": str, "code_fede": str})
        df.to_sql("pbi_" + f.stem, moteur, if_exists="replace", index=False, chunksize=5000)
    print(f"  {len(list((SORTIES / 'powerbi').glob('*.csv')))} tables pbi_*")
    pd.read_csv(SORTIES / "pour_projet_final" / "anomalies_par_mois.csv", sep=";", encoding="utf-8-sig").to_sql(
        "pbi_anomalies_par_mois", moteur, if_exists="replace", index=False, chunksize=5000)
    for f in sorted((SORTIES / "ml").glob("ml_*.csv")):     # résultats du notebook de machine learning
        pd.read_csv(f, sep=";", encoding="utf-8-sig", dtype={"code_commune": str, "dep": str}).to_sql(
            f.stem, moteur, if_exists="replace", index=False, chunksize=5000)
        print(f"  {f.stem} chargée")
executer_fichier("04_procedures.sql")

print("5. Procédures et requêtes d'analyse")
def requete(sql, nom):
    cur.execute(sql)
    colonnes = [c[0] for c in cur.description]
    df = pd.DataFrame(cur.fetchall(), columns=colonnes)
    ecrire_csv(df, nom + ".csv", SORTIE)
    print(f"\n  [{nom}]\n" + df.head(8).to_string(index=False))
    return df


def appel(proc, args, nom):
    cur.callproc(proc, args)
    # stored_results() est marquée « dépréciée » dans mysql-connector 9 mais fonctionne :
    # on masque l'avertissement, qui n'a aucun effet sur les résultats
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        for res in cur.stored_results():
            df = pd.DataFrame(res.fetchall(), columns=[c[0] for c in res.description])
    ecrire_csv(df, nom + ".csv", SORTIE)
    print(f"\n  [CALL {proc}{tuple(args)}]\n" + df.head(8).to_string(index=False))
    return df


vol = appel("sp_controle_volumes", [], "controle_volumes")
appel("sp_indicateurs_departements", ["2024-2025"], "sp_indicateurs_departements_2024")
appel("sp_top_federations", ["2024-2025", 10], "sp_top_federations_2024")
ref = appel("sp_simuler_reforme_2025", [50, 70], "sp_simuler_reforme_2025")
appel("sp_kri_mensuel", ["OCC"], "sp_kri_mensuel_OCC")
texte = (SQL / "05_requetes_analyse.sql").read_text(encoding="utf-8")
for bloc in re.split(r"\n(?=-- \[)", texte):
    m = re.match(r"-- \[(\w+)\]", bloc)
    if not m or (m.group(1).startswith("ml_") and not ml.exists()):
        continue
    sql = "\n".join(l for l in bloc.splitlines() if not l.strip().startswith("--")).strip().rstrip(";")
    requete(sql, m.group(1))

# Réconciliation SQL / Spark : même total d'activations par saison
q1 = pd.read_csv(SORTIE / "q1_saisons.csv", sep=";")
spark = pd.read_csv(SORTIES / "powerbi" / "q1_saisons.csv", sep=";")
ecart = (q1.set_index("saison").activations - spark.set_index("saison").activations).abs().sum()
print(f"\nRéconciliation MySQL / Spark (activations par saison) : écart total {ecart}")
print(f"Terminé en {time.time() - t0:.0f} s")
