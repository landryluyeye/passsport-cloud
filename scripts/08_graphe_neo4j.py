# -*- coding: utf-8 -*-
"""
=====================================================================
 PASS'SPORT CLOUD · ÉTAPE 2h : GRAPHE NEO4J AURA (Colab ou PyCharm)
=====================================================================
Modèle (voir neo4j/modele.md) :
  (:Region)-[:CONTIENT]->(:Departement)-[:CONTIENT]->(:Commune)
  (:Federation)-[:PRATIQUEE {saison, pass, filles, licences_jeunes_2023}]->(:Departement)
  (:Federation)-[:PROCHE {jaccard}]->(:Federation)      calculée dans le graphe (requête 05)
Nœuds ≈ 35 000 et relations ≈ 54 000 : très en dessous des limites d'Aura Free (200 000 / 400 000).

Chargement par lots avec UNWIND (une requête pour 5 000 lignes au lieu de 5 000 requêtes).
Les requêtes d'analyse sont dans neo4j/requetes.cypher et sont rejouées ici.

Lancement : python scripts/08_graphe_neo4j.py
"""
import re
import time

import pandas as pd

from commun import CODE, LAC, SORTIES, neo4j_aura, ecrire_csv

SERVICE = LAC / "3_metier" / "service"
SORTIE = SORTIES / "neo4j"
SORTIE.mkdir(exist_ok=True)
t0 = time.time()
driver = neo4j_aura()


def lots(session, requete, lignes, taille=5000):
    for i in range(0, len(lignes), taille):
        session.run(requete, lignes=lignes[i:i + taille]).consume()


def propre(df):
    return [{k: (None if pd.isna(v) else v) for k, v in r.items()} for r in df.to_dict("records")]


communes = pd.read_parquet(SERVICE / "communes", columns=["_id", "nom", "dep", "a_qpv", "population"])
communes["pop_6_17"] = communes.population.map(lambda p: float((p["pop_6_13"] or 0) + (p["pop_14_17"] or 0)))
deps = pd.read_parquet(SERVICE / "departements")
feds = pd.read_parquet(SERVICE / "federations").dropna(subset=["code_fede"])
dep_fede = pd.read_parquet(SERVICE / "dep_fede")

with driver.session() as s:
    print("1. Remise à zéro et contraintes d'unicité")
    s.run("MATCH (n) CALL (n) { DETACH DELETE n } IN TRANSACTIONS OF 10000 ROWS").consume()
    for lab, cle in (("Region", "nom"), ("Departement", "code"), ("Commune", "code"), ("Federation", "code")):
        s.run(f"CREATE CONSTRAINT {lab.lower()}_unique IF NOT EXISTS FOR (n:{lab}) REQUIRE n.{cle} IS UNIQUE").consume()

    print("2. Régions, départements, communes")
    d = deps[["dep", "nom", "region", "code_entite", "pop_6_13", "pop_14_17", "enfants_ars_2024", "pass_2024", "pass_ars_2024"]].dropna(subset=["region"])
    lots(s, """UNWIND $lignes AS l
               MERGE (r:Region {nom: l.region})
               MERGE (d:Departement {code: l.dep})
               SET d.nom = l.nom, d.entite = l.code_entite, d.jeunes_6_17 = l.pop_6_13 + l.pop_14_17,
                   d.enfants_ars = l.enfants_ars_2024, d.pass_2024 = l.pass_2024, d.pass_ars = l.pass_ars_2024
               MERGE (r)-[:CONTIENT]->(d)""", propre(d))
    c = communes[["_id", "nom", "dep", "a_qpv", "pop_6_17"]].rename(columns={"_id": "code"})
    lots(s, """UNWIND $lignes AS l
               MATCH (d:Departement {code: l.dep})
               MERGE (c:Commune {code: l.code}) SET c.nom = l.nom, c.qpv = l.a_qpv, c.jeunes_6_17 = l.pop_6_17
               MERGE (d)-[:CONTIENT]->(c)""", propre(c))

    print("3. Fédérations et relations PRATIQUEE (une par saison)")
    lots(s, """UNWIND $lignes AS l MERGE (f:Federation {code: l.code_fede})
               SET f.nom = l.nom, f.pass_2024 = l.pass_2024, f.licences_jeunes_2023 = l.licences_jeunes_2023""",
         propre(feds[["code_fede", "nom", "pass_2024", "licences_jeunes_2023"]]))
    lots(s, """UNWIND $lignes AS l
               MATCH (f:Federation {code: l.code_fede}), (d:Departement {code: l.dep})
               CREATE (f)-[:PRATIQUEE {saison: l.saison, pass: l.pass, filles: l.filles,
                                       licences_jeunes_2023: l.licences_jeunes_2023}]->(d)""", propre(dep_fede))

    noeuds = s.run("MATCH (n) RETURN count(n) AS n").single()["n"]
    rels = s.run("MATCH ()-[r]->() RETURN count(r) AS n").single()["n"]
    print(f"   {noeuds:,} nœuds, {rels:,} relations (limites Aura Free : 200 000 / 400 000)".replace(",", " "))

    print("4. Requêtes d'analyse (neo4j/requetes.cypher)")
    texte = (CODE / "neo4j" / "requetes.cypher").read_text(encoding="utf-8")
    bilan = [{"element": "noeuds", "valeur": noeuds}, {"element": "relations_avant_PROCHE", "valeur": rels}]
    for bloc in re.split(r"\n(?=// ={3,})", texte):
        titre = re.search(r"// =+ (.+)", bloc)
        requete = "\n".join(l for l in bloc.splitlines() if not l.strip().startswith("//")).strip().rstrip(";")
        if not titre or not requete:
            continue
        res = s.run(requete).data()
        nom = titre.group(1).strip()
        print(f"\n   {nom} : {len(res)} lignes")
        if res:
            df = pd.DataFrame(res)
            print(df.head(6).to_string(index=False))
            ecrire_csv(df, re.sub(r"\W+", "_", nom.lower()).strip("_")[:50] + ".csv", SORTIE)
    rels = s.run("MATCH ()-[r]->() RETURN count(r) AS n").single()["n"]
    bilan.append({"element": "relations_finales", "valeur": rels})
    ecrire_csv(pd.DataFrame(bilan), "bilan_graphe.csv", SORTIE)
driver.close()
print(f"\nTerminé en {time.time() - t0:.0f} s")
