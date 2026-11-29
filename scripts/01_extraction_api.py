# -*- coding: utf-8 -*-
"""
=====================================================================
 PASS'SPORT CLOUD · ÉTAPE 1 : EXTRACTION PAR L'API DATA.GOUV.FR (batch)
=====================================================================
Même code dans Colab (notebook 01) et dans PyCharm (ce script).

1. Interroge l'API de data.gouv.fr (GET /api/1/datasets/<slug>/) : titre, producteur, date
   de mise à jour et liste des ressources de chaque jeu de données.
2. Télécharge les 7 gros fichiers par leur identifiant de ressource (stable) :
   GET /api/1/datasets/r/<id>  -> redirection vers le fichier.
3. Vérifie la présence des 6 petits référentiels (déposés à la main : ils viennent d'autres
   portails, INSEE, CNAF, ANCT, ou sont repris du projet Pass'Sport précédent).
4. Écrit sorties/extraction_inventaire.csv (fichier, octets, lignes, colonnes, source).

Lancement : python scripts/01_extraction_api.py      (≈ 1,1 Go à télécharger, 2 à 10 min)
Option    : FORCER=1 pour retélécharger un fichier déjà présent.
"""
import os
import time

import pandas as pd
import requests

from commun import BRUTES, SORTIES, ecrire_csv

API = "https://www.data.gouv.fr/api/1"
PASS = "pass-sport-activations-journalieres"
INJEP = ("donnees-geocodees-issues-du-recensement-des-licences-et-clubs-aupres-des-federations-"
         "sportives-agreees-par-le-ministere-charge-des-sports")

# (jeu de données, identifiant de ressource, fichier de destination)
RESSOURCES = [
    (PASS, "ac42a285-7579-4515-bce5-92ed475e15f0", "passsport/activations_2022.csv"),   # 132,7 Mo
    (PASS, "ca287eaa-f1b6-4d24-8575-b570c8c3eb0f", "passsport/activations_2023.csv"),   # 149,1 Mo
    (PASS, "ba29e518-3595-424e-93e7-feca5c5747bc", "passsport/activations_2024.csv"),   # 178,2 Mo
    (INJEP, "9b002e32-0ec9-40fc-9292-cddeae4416c6", "licences/lic-data-2019.csv"),      # 254,4 Mo
    (INJEP, "3da4eb46-8a73-47d5-b9b5-3f260d4f045b", "licences/lic-data-2023.csv"),      # 244,5 Mo
    (INJEP, "cf4f75b6-e68a-4e82-9b6b-108303b50242", "licences/clubs-data-2019.csv"),    # 13,7 Mo
    (INJEP, "880cca20-3300-4f93-8b67-4de515b42dc9", "licences/clubs-data-2023.csv"),    # 15,2 Mo
]
# Petits référentiels déposés à la main (source indiquée pour le README)
MANUELS = {
    "passsport/passsport_fede_2024.csv": "data.gouv.fr, organisation pass Sport (inscrits 2024 par fédération)",
    "referentiels/v_commune_2024.csv": "INSEE, Code officiel géographique 2024",
    "referentiels/TD_POP1B_2021_csv.zip": "INSEE, population par commune et âge 2021",
    "referentiels/ars_s_type_sitfam_d_dep.csv": "CNAF (data.caf.fr), allocataires ARS par département",
    "referentiels/listeqp2024-cog2025.csv": "ANCT, quartiers prioritaires 2024",
    "referentiels/liste-1514qp2015.xlsx": "ANCT, quartiers prioritaires 2015",
}

session = requests.Session()
session.headers["User-Agent"] = "projet-formation-passsport/1.0"


def decrire(slug):
    """Métadonnées d'un jeu de données via l'API (ce que montre le jury : on interroge, on ne clique pas)."""
    r = session.get(f"{API}/datasets/{slug}/", timeout=60)
    r.raise_for_status()
    d = r.json()
    print(f"\n[{d['title']}] producteur : {(d.get('organization') or {}).get('name')} · "
          f"mis à jour : {d.get('last_update', '')[:10]} · {len(d['resources'])} ressources")
    return {res["id"]: res for res in d["resources"]}


def telecharger(rid, dest):
    """Téléchargement en flux (morceaux de 1 Mo) : le fichier n'est jamais entièrement en mémoire."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists() and not os.environ.get("FORCER"):
        print(f"  déjà présent : {dest.name}")
        return
    t0 = time.time()
    with session.get(f"{API}/datasets/r/{rid}", stream=True, timeout=120) as r:
        r.raise_for_status()
        tmp = dest.with_suffix(dest.suffix + ".part")
        with open(tmp, "wb") as f:
            for morceau in r.iter_content(1 << 20):
                f.write(morceau)
        tmp.replace(dest)
    print(f"  téléchargé : {dest.name} ({dest.stat().st_size / 1e6:.1f} Mo, {time.time() - t0:.0f} s)")


def compter(f):
    """Nombre de lignes et de colonnes (lecture rapide, séparateur détecté)."""
    if f.suffix in (".zip", ".xlsx"):
        return None, None
    with open(f, "rb") as h:
        entete = h.readline().decode("utf-8-sig", "replace")
        lignes = sum(1 for _ in h)
    sep = ";" if entete.count(";") > entete.count(",") else ","
    return lignes, len(entete.split(sep))


if __name__ == "__main__":
    inventaire = []
    catalogues = {}
    for slug in (PASS, INJEP):
        try:
            catalogues[slug] = decrire(slug)
        except requests.RequestException as e:
            print(f"API injoignable pour {slug} : {e}")
            catalogues[slug] = {}
    for slug, rid, chemin in RESSOURCES:
        dest = BRUTES / chemin
        meta = catalogues[slug].get(rid, {})
        print(f"- {chemin} · ressource « {meta.get('title', '?')} »")
        try:
            telecharger(rid, dest)
        except requests.RequestException as e:
            print(f"  ÉCHEC du téléchargement ({e}) : déposer le fichier à la main dans {dest.parent}")
        if dest.exists():
            n, c = compter(dest)
            inventaire.append({"fichier": chemin, "octets": dest.stat().st_size, "lignes": n, "colonnes": c,
                               "source": f"API data.gouv.fr, ressource {rid}"})
    print("\nRéférentiels déposés à la main :")
    for chemin, source in MANUELS.items():
        dest = BRUTES / chemin
        print(f"  {'OK ' if dest.exists() else 'MANQUANT'} {chemin}")
        if dest.exists():
            n, c = compter(dest)
            inventaire.append({"fichier": chemin, "octets": dest.stat().st_size, "lignes": n, "colonnes": c, "source": source})
    inv = pd.DataFrame(inventaire)
    ecrire_csv(inv, "extraction_inventaire.csv")
    print(f"\n{len(inv)} fichiers, {inv.octets.sum() / 1e9:.2f} Go, {inv.lignes.fillna(0).sum():,.0f} lignes".replace(",", " "))
