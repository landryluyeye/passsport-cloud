# -*- coding: utf-8 -*-
"""
Construit les notebooks Google Colab (notebooks/*.ipynb) à partir des scripts Python :
le code est le MÊME dans Colab et dans PyCharm. Chaque section « # ---- titre » d'un script devient
une cellule de texte (le titre) suivie d'une cellule de code.
Lancement : python outils/construire_notebooks.py
"""
import re
from pathlib import Path

import nbformat as nbf

RACINE = Path(__file__).resolve().parents[1]
DEPOT = "https://github.com/landryluyeye/passsport-cloud.git"   # à adapter si le dépôt porte un autre nom

INSTALL = f"""# Cellule 0 · Préparer Colab (à lancer à chaque nouvelle session)
from google.colab import drive
drive.mount('/content/drive')                      # les données restent sur Google Drive entre deux sessions
!git clone -q {DEPOT} /content/passsport_cloud 2>/dev/null || git -C /content/passsport_cloud pull -q
%pip install -q -r /content/passsport_cloud/requirements.txt
import os, sys
sys.path.insert(0, '/content/passsport_cloud/scripts')
os.environ['SPARK_MEMOIRE'] = '6g'                 # Colab gratuit : environ 12 Go de mémoire
print('Prêt')"""

SECRETS = """**Secrets** : dans le panneau de gauche, icône clé, créer `MONGO_ATLAS_URI`, `NEO4J_URI`, `NEO4J_USER`, `NEO4J_PASSWORD`
et activer « Accès au notebook ». Les mots de passe n'apparaissent jamais dans le notebook, donc jamais sur GitHub."""

NOTEBOOKS = {
    "01_extraction_api_colab.ipynb": ("Étape 1 · Extraction par l'API data.gouv.fr", ["01_extraction_api.py"], False),
    "02_traitement_spark_colab.ipynb": ("Étape 2 · Nettoyage et agrégats avec Spark", ["02_nettoyage_spark.py", "!03_indicateurs_spark.py",
                                         "!03b_controles_spark.py", "!03c_densification_spark.py", "04_couche_service_spark.py"], False),
    "03_chargement_cloud_colab.ipynb": ("Étape 2 · Chargement de MongoDB Atlas et Neo4j Aura", ["07_chargement_atlas.py", "08_graphe_neo4j.py",
                                         "!06_pipelines_mongodb.py atlas"], True),
    "04_machine_learning_colab.ipynb": ("Étape 4 · Machine learning (K-means, DBSCAN, régressions)", ["10_machine_learning.py"], True),
}


def cellules(script):
    """Découpe un script en (titre, code) selon les lignes « # ------ titre »."""
    texte = (RACINE / "scripts" / script).read_text(encoding="utf-8")
    doc = re.match(r'# -\*- coding: utf-8 -\*-\n"""(.*?)"""\n', texte, re.S)
    corps = texte[doc.end():] if doc else texte
    entete = doc.group(1).strip() if doc else ""
    entete = "\n".join(l for l in entete.splitlines() if not set(l.strip()) <= {"="})
    sections = re.split(r"\n# -{20,} ?(.*)\n", "\n" + corps)
    out = [("", sections[0].strip())]
    for i in range(1, len(sections), 2):
        out.append((sections[i].strip(), sections[i + 1].strip()))
    return entete, [(t, c) for t, c in out if c]


for nom, (titre, scripts, secrets) in NOTEBOOKS.items():
    nb = nbf.v4.new_notebook()
    nb.metadata = {"colab": {"provenance": []}, "kernelspec": {"name": "python3", "display_name": "Python 3"}, "language_info": {"name": "python"}}
    c = [nbf.v4.new_markdown_cell(f"# Pass'Sport cloud · {titre}\n\nNotebook Google Colab généré depuis les scripts du dépôt "
                                  f"(même code que dans PyCharm). Exécuter les cellules dans l'ordre (Maj + Entrée)."),
         nbf.v4.new_code_cell(INSTALL)]
    if secrets:
        c.append(nbf.v4.new_markdown_cell(SECRETS))
    for s in scripts:
        if s.startswith("!"):
            c.append(nbf.v4.new_markdown_cell(f"### Script `{s[1:].split()[0]}` lancé tel quel"))
            c.append(nbf.v4.new_code_cell(f"%cd /content/passsport_cloud\n%run scripts/{s[1:]}"))   # %run : même noyau, donc Drive et Secrets visibles
            continue
        entete, blocs = cellules(s)
        c.append(nbf.v4.new_markdown_cell(f"## `{s}`\n\n```\n{entete}\n```"))
        for t, code in blocs:
            if t:
                c.append(nbf.v4.new_markdown_cell(f"### {t}"))
            c.append(nbf.v4.new_code_cell(code))
    nb.cells = c
    (RACINE / "notebooks").mkdir(exist_ok=True)
    nbf.write(nb, RACINE / "notebooks" / nom)
    print(f"{nom} : {len(c)} cellules")
