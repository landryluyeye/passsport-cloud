# -*- coding: utf-8 -*-
"""
=====================================================================
 PASS'SPORT CLOUD · RAPPORT POWER BI BRANCHÉ SUR MYSQL (.pbip)
=====================================================================
Génère un projet Power BI complet, en fichiers texte :
  PassSport.pbip                     le fichier à ouvrir dans Power BI Desktop
  PassSport.SemanticModel/model.bim  le modèle : tables lues dans MySQL (base passsport : tables pbi_* et ml_*),
                                     relations en étoile, mesures DAX ; paramètres Serveur et Base
  PassSport.Report/definition/       le rapport : 10 pages (accueil + 9 dont Machine learning), boutons, thème
Les colonnes sont lues dans les CSV de sorties/ (mêmes données que MySQL) pour typer le modèle.
Prérequis Windows : MySQL Connector/NET (sinon Power BI refuse la source MySQL).
Les couleurs reprennent le thème « Licences sport » de l'étude dataviz, pour que les deux rapports se répondent.

Lancement : python powerbi/construire_pbip.py   (après 09_chargement_mysql.py)
"""
import hashlib
import json
import shutil
import uuid
from pathlib import Path

import pandas as pd

ICI = Path(__file__).resolve().parent
RACINE = ICI.parent
SORTIES = RACINE / "sorties"
SORTIE = ICI / "PassSport"
SERVEUR_PAR_DEFAUT, BASE_PAR_DEFAUT = "localhost:3306", "passsport"

# ------------------------------------------------------------------ couleurs (thème de l'étude dataviz)
SARCELLE, MARINE, ORANGE, VIOLET, ROSE, MAUVE, OR, ROUGE = "#1B7F79", "#12239E", "#E66C37", "#6B007B", "#E044A7", "#744EC2", "#D9B300", "#D64550"
FOND, TEXTE, GRIS = "#F4F7F7", "#1F2D2C", "#5F6B6D"
SCH = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition"

# =================================================================== 1. MODÈLE SÉMANTIQUE
# Tables : nom -> (fichier relatif à sorties/, colonnes forcées en texte, colonnes date, étapes M en plus)
TEXTE_FORCE = {"dep", "code_fede", "code_commune", "code_entite", "saison", "mois", "millesime", "region", "nom_dep", "lieu", "profil"}
DATES = {"date_activation", "date_mois"}
TABLES = {
    "q1_saisons": "powerbi/q1_saisons.csv",
    "q1_departements_2024_2025": "powerbi/q1_departements_2024_2025.csv",
    "q2_federations_saisons": "powerbi/q2_federations_saisons.csv",
    "q2_poids_pass_licences_2023": "powerbi/q2_poids_pass_licences_2023.csv",
    "q3_age_sexe": "powerbi/q3_age_sexe.csv",
    "q4_jours": "powerbi/q4_jours.csv",
    "q4_federations_avant_apres_jo": "powerbi/q4_federations_avant_apres_jo.csv",
    "q4_licences_qpv_2019_2023": "powerbi/q4_licences_qpv_2019_2023.csv",
    "q5_reforme_departements": "powerbi/q5_reforme_departements.csv",
    "q5_reforme_federations": "powerbi/q5_reforme_federations.csv",
    "coherence_par_entite": "powerbi/coherence_par_entite.csv",
    "q6_profils_departements": "powerbi/q6_profils_departements.csv",
    "q7_federations_croissance": "powerbi/q7_federations_croissance.csv",
    "q8_kri_mensuel": "powerbi/q8_kri_mensuel.csv",
    "q8_communes_a_controler": "powerbi/q8_communes_a_controler.csv",
    "anomalies_par_mois": "pour_projet_final/anomalies_par_mois.csv",
    "q9_journal_nettoyage": "powerbi/q9_journal_nettoyage.csv",
    "q9_banc_essai": "powerbi/q9_banc_essai.csv",
    "ml_communes": "ml/ml_communes.csv",
    "ml_profils_kmeans": "ml/ml_profils_kmeans.csv",
    "ml_regression_performance": "ml/ml_regression_performance.csv",
    "ml_regression_variables": "ml/ml_regression_variables.csv",
    "ml_kmeans_choix_k": "ml/ml_kmeans_choix_k.csv",
}
TABLE_MYSQL = {n: (n if n.startswith("ml_") else "pbi_" + n) for n in TABLES}   # nom de la table dans MySQL
ETAPES_EN_PLUS = {
    "q3_age_sexe": ['Sexe = Table.ReplaceValue(Table.ReplaceValue(Types, "F", "Filles", Replacer.ReplaceValue, {"sexe"}), "M", "Garçons", Replacer.ReplaceValue, {"sexe"})'],
    "q9_banc_essai": ['Essai = Table.AddColumn(Types, "essai", each [outil] & " + " & [format], type text)'],
    "q4_licences_qpv_2019_2023": ['Zone = Table.AddColumn(Types, "zone", each if [commune_avec_qpv] then "Communes avec QPV" else "Communes sans QPV", type text)'],
}
COLONNES_EN_PLUS = {"q9_banc_essai": [("essai", "string")], "q4_licences_qpv_2019_2023": [("zone", "string")]}


def type_colonne(nom, serie):
    if nom in DATES:
        return "dateTime"
    if pd.api.types.is_bool_dtype(serie) or (serie.dtype == object and serie.dropna().map(type).eq(bool).all() and serie.notna().any()):
        return "boolean"
    if nom in TEXTE_FORCE or pd.api.types.is_string_dtype(serie) or serie.dtype == object:
        return "string"
    if pd.api.types.is_integer_dtype(serie):
        return "int64"
    return "double"


M_TYPE = {"string": "type text", "int64": "Int64.Type", "double": "type number", "boolean": "type logical", "dateTime": "type date"}


def table_csv(nom, fichier):
    df = pd.read_csv(SORTIES / fichier, sep=";", encoding="utf-8-sig", dtype={c: str for c in TEXTE_FORCE}, keep_default_na=True)
    for c in df.columns:  # booléens écrits True/False
        if (pd.api.types.is_string_dtype(df[c]) or df[c].dtype == object) and set(df[c].dropna().unique()) <= {"True", "False"} and df[c].notna().any():
            df[c] = df[c].map({"True": True, "False": False})
    cols = [(c, type_colonne(c, df[c])) for c in df.columns]
    types = ", ".join(f'{{"{c}", {M_TYPE[t]}}}' for c, t in cols)
    lignes = [
        "let",
        "    Source = MySQL.Database(Serveur, Base, [ReturnSingleDatabase = true]),",
        f'    Donnees = Source{{[Schema = Base, Item = "{TABLE_MYSQL[nom]}"]}}[Data],',
        f'    Types = Table.TransformColumnTypes(Donnees, {{{types}}}, "en-US")',
    ]
    dernier = "Types"
    for e in ETAPES_EN_PLUS.get(nom, []):
        lignes[-1] += ","
        lignes.append("    " + e)
        dernier = e.split(" = ")[0]
    lignes += ["in", "    " + dernier]
    cols += COLONNES_EN_PLUS.get(nom, [])
    return cols, lignes


def colonne(nom, t):
    c = {"name": nom, "dataType": t, "sourceColumn": nom,
         "summarizeBy": "none" if t in ("string", "boolean", "dateTime") or nom in ("age", "rang") else "sum"}
    if t == "dateTime":
        c["formatString"] = "dd/MM/yyyy"
    if t == "double":
        c["formatString"] = "#,0.0"
    if t == "int64":
        c["formatString"] = "#,0"
    if nom == "lieu":
        c["dataCategory"] = "Place"
    return c


def table_m(nom, colonnes, lignes, cachee=False, description=None):
    t = {"name": nom, "columns": [colonne(c, ty) for c, ty in colonnes],
         "partitions": [{"name": nom, "mode": "import", "source": {"type": "m", "expression": lignes}}]}
    if cachee:
        t["isHidden"] = True
    if description:
        t["description"] = description
    return t


tables = []
for nom, fichier in TABLES.items():
    cols, lignes = table_csv(nom, fichier)
    tables.append(table_m(nom, cols, lignes))

# Dimensions (modèle en étoile) : saison, entité (AC + 5 DRAJES), département
tables.append(table_m("dim_saison", [("saison", "string")], [
    "let", '    Source = #table(type table [saison = text], {{"2022-2023"}, {"2023-2024"}, {"2024-2025"}})', "in", "    Source"],
    description="Les trois saisons Pass'Sport ouvertes en open data"))
ENT = [("AC", "Administration centrale (autres régions)"), ("ARA", "DRAJES Auvergne-Rhône-Alpes"), ("IDF", "DRAJES Île-de-France"),
       ("NAQ", "DRAJES Nouvelle-Aquitaine"), ("OCC", "DRAJES Occitanie"), ("PAC", "DRAJES Provence-Alpes-Côte d'Azur")]
tables.append(table_m("dim_entite", [("code_entite", "string"), ("entite", "string")], [
    "let", "    Source = #table(type table [code_entite = text, entite = text], {" + ", ".join(f'{{"{a}", "{b}"}}' for a, b in ENT) + "})", "in", "    Source"],
    description="Les 6 entités du projet final : administration centrale et 5 DRAJES"))
tables.append(table_m("dim_departement", [("dep", "string"), ("nom_dep", "string"), ("lieu", "string"), ("region", "string"), ("code_entite", "string")], [
    "let", '    Source = Table.SelectColumns(q6_profils_departements, {"dep", "nom_dep", "lieu", "region", "code_entite"})', "in", "    Source"],
    description="Un département par ligne, avec sa région et son entité"))

# Mesures DAX (table _Mesures)
MESURES = [
    # Q1
    ("Activations", "SUM ( q1_saisons[activations] )", "#,0", "Q1"),
    ("Activations 6-13 ans", "SUM ( q1_saisons[a_6_13] )", "#,0", "Q1"),
    ("Activations 14-17 ans", "SUM ( q1_saisons[a_14_17] )", "#,0", "Q1"),
    ("Activations 18-30 ans", "SUM ( q1_saisons[a_18_30] )", "#,0", "Q1"),
    ("Activations (M)", "[Activations] / 1000000", "0.00", "Q1"),
    ("Part filles %", "DIVIDE ( SUM ( q1_saisons[filles] ), [Activations] ) * 100", "0.0", "Q1"),
    ("Pénétration ‰", "DIVIDE ( SUM ( q1_departements_2024_2025[a_6_17] ), SUM ( q1_departements_2024_2025[pop_6_13] ) + SUM ( q1_departements_2024_2025[pop_14_17] ) ) * 1000", "0", "Q1"),
    ("Recours estimé %", "DIVIDE ( SUMX ( FILTER ( q1_departements_2024_2025, NOT ISBLANK ( q1_departements_2024_2025[enfants_estimes] ) ), q1_departements_2024_2025[a_6_17_ars] ), SUM ( q1_departements_2024_2025[enfants_estimes] ) ) * 100", "0.0", "Q1"),
    ("Activations par jour", "SUM ( q4_jours[activations] )", "#,0", "Q4"),
    # Q2-Q3
    ("Activations fédération", "SUM ( q2_federations_saisons[activations] )", "#,0", "Q2"),
    ("Pass 2022-2023", "SUM ( q2_poids_pass_licences_2023[pass_2022_2023] )", "#,0", "Q2"),
    ("Pass pour 100 licences jeunes", "DIVIDE ( SUM ( q2_poids_pass_licences_2023[pass_2022_2023] ), SUM ( q2_poids_pass_licences_2023[licences_5_19_2023] ) ) * 100", "0.0", "Q2"),
    ("Part filles licences %", "DIVIDE ( SUM ( q2_poids_pass_licences_2023[licences_f_5_19_2023] ), SUM ( q2_poids_pass_licences_2023[licences_5_19_2023] ) ) * 100", "0.0", "Q3"),
    ("Part filles pass %", "DIVIDE ( SUM ( q2_poids_pass_licences_2023[pass_filles_2022_2023] ), SUM ( q2_poids_pass_licences_2023[pass_2022_2023] ) ) * 100", "0.0", "Q3"),
    ("Activations par âge", "SUM ( q3_age_sexe[activations] )", "#,0", "Q3"),
    # Q4
    ("Activations 2024-2025 (JO)", "SUM ( q4_federations_avant_apres_jo[s2024_2025] )", "#,0", "Q4"),
    ("Évolution après les JO %", "DIVIDE ( SUM ( q4_federations_avant_apres_jo[s2024_2025] ) - SUM ( q4_federations_avant_apres_jo[s2023_2024] ), SUM ( q4_federations_avant_apres_jo[s2023_2024] ) ) * 100", "0.0", "Q4"),
    ("Licences jeunes (QPV)", "SUM ( q4_licences_qpv_2019_2023[licences_5_19] )", "#,0", "Q4"),
    # Q5
    ("Pass perdus réforme", "SUM ( q5_reforme_departements[exclus_6_13] )", "#,0", "Q5"),
    ("Pass perdus réforme (M)", "[Pass perdus réforme] / 1000000", "0.00", "Q5"),
    ("Part perdue réforme %", "DIVIDE ( [Pass perdus réforme], SUM ( q5_reforme_departements[activations] ) ) * 100", "0.0", "Q5"),
    ("Activations fédération 2024-2025", "SUM ( q5_reforme_federations[activations] )", "#,0", "Q5"),
    ("Part perdue par fédération %", "DIVIDE ( SUM ( q5_reforme_federations[exclus_6_13] ), SUM ( q5_reforme_federations[activations] ) ) * 100", "0.0", "Q5"),
    # Q6
    ("Recours départemental %", "DIVIDE ( SUM ( q6_profils_departements[a_6_17_ars] ), SUM ( q6_profils_departements[enfants_estimes] ) ) * 100", "0.0", "Q6"),
    ("Clubs pour 10 000 jeunes", "DIVIDE ( SUM ( q6_profils_departements[clubs_2023] ), SUM ( q6_profils_departements[pop_5_19] ) ) * 10000", "0", "Q6"),
    ("Licences pour 1 000 hab.", "DIVIDE ( SUM ( q6_profils_departements[licences_2023] ), SUM ( q6_profils_departements[pop_totale] ) ) * 1000", "0", "Q6"),
    ("Jeunes éligibles non couverts", "SUM ( q6_profils_departements[non_couverts] )", "#,0", "Q6"),
    ("Départements prioritaires", "CALCULATE ( COUNTROWS ( q6_profils_departements ), LEFT ( q6_profils_departements[profil], 2 ) = \"1.\" ) + 0", "0", "Q6"),
    ("Non couverts en zone prioritaire", "CALCULATE ( [Jeunes éligibles non couverts], LEFT ( q6_profils_departements[profil], 2 ) = \"1.\" )", "#,0", "Q6"),
    # Q7
    ("Licences jeunes 2023", "SUM ( q7_federations_croissance[lic_jeunes_2023] )", "#,0", "Q7"),
    ("Évolution licences jeunes 2019-2023 %", "DIVIDE ( SUM ( q7_federations_croissance[lic_jeunes_2023] ), SUM ( q7_federations_croissance[lic_jeunes_2019] ) ) * 100 - 100", "0.0", "Q7"),
    ("Poids du pass dans la fédération %", "DIVIDE ( SUM ( q7_federations_croissance[pass_2022_2023] ), SUM ( q7_federations_croissance[lic_jeunes_2023] ) ) * 100", "0.0", "Q7"),
    # Contrôles et Q8
    ("Alertes R1 âge", "SUM ( coherence_par_entite[R1] )", "#,0", "Contrôles"),
    ("Alertes R2 tardive", "SUM ( coherence_par_entite[R2] )", "#,0", "Contrôles"),
    ("Alertes R3 sur-recours", "SUM ( coherence_par_entite[R3] )", "#,0", "Contrôles"),
    ("Alertes R4 fédération absente", "SUM ( coherence_par_entite[R4] )", "#,0", "Contrôles"),
    ("Taux anomalies R1-R4 %", "DIVIDE ( [Alertes R1 âge] + [Alertes R2 tardive] + [Alertes R3 sur-recours] + [Alertes R4 fédération absente], SUM ( coherence_par_entite[activations] ) ) * 100", "0.00", "Contrôles"),
    ("Taux mensuel R1-R4 %", "DIVIDE ( SUM ( q8_kri_mensuel[alertes_r1_r4] ), SUM ( q8_kri_mensuel[activations] ) ) * 100", "0.00", "Q8"),
    ("Mois au rouge", "CALCULATE ( COUNTROWS ( q8_kri_mensuel ), q8_kri_mensuel[statut] = \"Rouge\" ) + 0", "0", "Q8"),
    ("Mois à l'orange", "CALCULATE ( COUNTROWS ( q8_kri_mensuel ), q8_kri_mensuel[statut] = \"Orange\" ) + 0", "0", "Q8"),
    ("Alertes transmises au projet final", "SUM ( anomalies_par_mois[nb_alertes] )", "#,0", "Q8"),
    # Méthode
    ("Secondes", "SUM ( q9_banc_essai[secondes] )", "0.0", "Méthode"),
    # Machine learning
    ("Communes analysées (ML)", "COUNTROWS ( ml_communes )", "#,0", "ML"),
    ("Communes atypiques (DBSCAN)", "SUM ( ml_communes[atypique_dbscan] )", "#,0", "ML"),
    ("R² forêt aléatoire", "CALCULATE ( MAX ( ml_regression_performance[R2] ), ml_regression_performance[modele] = \"Forêt aléatoire\" )", "0.00", "ML"),
    ("Pass manquants (sous la prévision)", "- SUMX ( FILTER ( ml_communes, ml_communes[ecart_rf] < 0 ), ml_communes[ecart_rf] )", "#,0", "ML"),
    ("Communes par profil", "COUNTROWS ( ml_communes )", "#,0", "ML"),
    ("Pass pour 1 000 jeunes (ML)", "DIVIDE ( SUM ( ml_communes[pass_2024] ), SUM ( ml_communes[pop_6_17] ) ) * 1000", "0", "ML"),
    ("Importance (forêt aléatoire)", "SUM ( ml_regression_variables[importance_rf] )", "0.00", "ML"),
]
tables.append({
    "name": "_Mesures", "description": "Toutes les mesures du rapport, rangées par question",
    "columns": [{"name": "Colonne", "dataType": "string", "sourceColumn": "Colonne", "isHidden": True, "summarizeBy": "none"}],
    "partitions": [{"name": "_Mesures", "mode": "import", "source": {"type": "m", "expression": ["let", "    Source = #table(type table [Colonne = text], {})", "in", "    Source"]}}],
    "measures": [{"name": n, "expression": e, "formatString": f, "displayFolder": d} for n, e, f, d in MESURES],
})

RELATIONS = [
    ("q1_saisons", "saison", "dim_saison", "saison"), ("q2_federations_saisons", "saison", "dim_saison", "saison"),
    ("q3_age_sexe", "saison", "dim_saison", "saison"), ("q4_jours", "saison", "dim_saison", "saison"),
    ("coherence_par_entite", "saison", "dim_saison", "saison"),
    ("q1_departements_2024_2025", "dep", "dim_departement", "dep"), ("q5_reforme_departements", "dep", "dim_departement", "dep"),
    ("q6_profils_departements", "dep", "dim_departement", "dep"),
    ("dim_departement", "code_entite", "dim_entite", "code_entite"), ("coherence_par_entite", "code_entite", "dim_entite", "code_entite"),
    ("q8_kri_mensuel", "code_entite", "dim_entite", "code_entite"), ("q8_communes_a_controler", "code_entite", "dim_entite", "code_entite"),
    ("anomalies_par_mois", "code_entite", "dim_entite", "code_entite"),
    ("ml_communes", "dep", "dim_departement", "dep"),
]


def guid(txt):
    return str(uuid.UUID(hashlib.md5(txt.encode()).hexdigest()))


modele = {
    "name": "PassSport", "compatibilityLevel": 1567,
    "model": {
        "culture": "fr-FR", "defaultPowerBIDataSourceVersion": "powerBI_V3", "sourceQueryCulture": "fr-FR",
        "dataAccessOptions": {"legacyRedirects": True, "returnErrorValuesAsNull": True},
        "tables": tables,
        "relationships": [{"name": guid("".join(r)), "fromTable": a, "fromColumn": b, "toTable": c, "toColumn": d} for r in RELATIONS for a, b, c, d in [r]],
        "expressions": [{"name": "Serveur", "kind": "m", "description": "Serveur MySQL (hôte:port)",
                         "expression": [f'"{SERVEUR_PAR_DEFAUT}" meta [IsParameterQuery = true, Type = "Text", IsParameterQueryRequired = true]'],
                         "annotations": [{"name": "PBI_ResultType", "value": "Text"}]},
                        {"name": "Base", "kind": "m", "description": "Base MySQL du projet",
                         "expression": [f'"{BASE_PAR_DEFAUT}" meta [IsParameterQuery = true, Type = "Text", IsParameterQueryRequired = true]'],
                         "annotations": [{"name": "PBI_ResultType", "value": "Text"}]}],
        "annotations": [{"name": "__PBI_TimeIntelligenceEnabled", "value": "0"}, {"name": "PBI_ProTooling", "value": "[\"DevMode\"]"}],
    },
}

# =================================================================== 2. RAPPORT (PBIR)
_n = [0]


def nid(txt):
    _n[0] += 1
    return hashlib.md5(f"{txt}{_n[0]}".encode()).hexdigest()[:20]


def lit(v):
    return {"expr": {"Literal": {"Value": v}}}


def txt(s):
    return lit("'" + s.replace("'", "''") + "'")


def couleur(c):
    return {"solid": {"color": txt(c)}}


def col(t, c):
    return {"Column": {"Expression": {"SourceRef": {"Entity": t}}, "Property": c}}


def mes(m):
    return {"Measure": {"Expression": {"SourceRef": {"Entity": "_Mesures"}}, "Property": m}}


def proj(champ, nom=None):
    if "Measure" in champ:
        ref = "_Mesures." + champ["Measure"]["Property"]
        nat = champ["Measure"]["Property"]
    else:
        ref = champ["Column"]["Expression"]["SourceRef"]["Entity"] + "." + champ["Column"]["Property"]
        nat = champ["Column"]["Property"]
    p = {"field": champ, "queryRef": ref, "nativeQueryRef": nom or nat}
    if nom:
        p["displayName"] = nom
    return p


def titre(texte, sous_titre=None):
    o = {"title": [{"properties": {"show": lit("true"), "text": txt(texte), "fontSize": lit("14D"), "bold": lit("true"), "fontColor": couleur(TEXTE)}}]}
    if sous_titre:
        o["subTitle"] = [{"properties": {"show": lit("true"), "text": txt(sous_titre)}}]
    return o


def cadre(o=None, fond="#FFFFFF"):
    o = dict(o or {})
    o["background"] = [{"properties": {"show": lit("true"), "color": couleur(fond), "transparency": lit("0D")}}]
    o["border"] = [{"properties": {"show": lit("true"), "color": couleur("#D5E3E2"), "radius": lit("8D")}}]
    o["dropShadow"] = [{"properties": {"show": lit("false")}}]
    return o


class Page:
    def __init__(self, nom, titre_page, question):
        self.name = hashlib.md5(nom.encode()).hexdigest()[:20]
        self.nom, self.titre, self.question, self.visuels, self.z = nom, titre_page, question, [], 1000

    def ajouter(self, x, y, w, h, visual, filtres=None, how=None):
        v = {"$schema": f"{SCH}/visualContainer/2.13.0/schema.json", "name": nid(self.nom),
             "position": {"x": x, "y": y, "z": self.z, "height": h, "width": w, "tabOrder": self.z}, "visual": visual}
        if filtres:
            v["filterConfig"] = {"filters": filtres}
        if how:
            v["howCreated"] = how
        self.z += 100
        self.visuels.append(v)
        return v


def zone_texte(paragraphes, fond=None, bordure=False):
    """paragraphes : liste de listes de (texte, style) ; style = dict fontSize, fontWeight, color, fontStyle."""
    pars = [{"textRuns": [{"value": t, "textStyle": s} for t, s in p]} for p in paragraphes]
    v = {"visualType": "textbox", "objects": {"general": [{"properties": {"paragraphs": pars}}]}, "drillFilterOtherVisuals": True}
    vco = {}
    if fond:
        vco["background"] = [{"properties": {"show": lit("true"), "color": couleur(fond), "transparency": lit("0D")}}]
    if bordure:
        vco["border"] = [{"properties": {"show": lit("true"), "color": couleur(SARCELLE), "radius": lit("8D")}}]
    if vco:
        v["visualContainerObjects"] = vco
    return v


def style(taille, gras=False, coul=TEXTE, italique=False):
    s = {"fontSize": f"{taille}pt", "color": coul}
    if gras:
        s["fontWeight"] = "bold"
    if italique:
        s["fontStyle"] = "italic"
    return s


def bouton(texte, page_cible, fond=SARCELLE, taille=16):
    return {"visualType": "actionButton",
            "objects": {
                "icon": [{"properties": {"shapeType": txt("blank")}, "selector": {"id": "default"}}],
                "text": [{"properties": {"show": lit("true")}},
                         {"properties": {"text": txt(texte), "fontColor": couleur("#FFFFFF"), "fontSize": lit(f"{taille}D"), "bold": lit("true"),
                                         "horizontalAlignment": txt("center"), "verticalAlignment": txt("middle")}, "selector": {"id": "default"}}],
                "fill": [{"properties": {"show": lit("true")}},
                         {"properties": {"fillColor": couleur(fond), "transparency": lit("0D")}, "selector": {"id": "default"}}],
                "outline": [{"properties": {"show": lit("false")}}],
            },
            "visualContainerObjects": {"visualLink": [{"properties": {"show": lit("true"), "type": txt("PageNavigation"), "navigationSection": txt(page_cible)}}]},
            "drillFilterOtherVisuals": True}


def carte_kpi(mesure, libelle):
    return {"visualType": "cardVisual",
            "query": {"queryState": {"Data": {"projections": [proj(mes(mesure), libelle)]}}},
            "visualContainerObjects": cadre({"title": [{"properties": {"show": lit("false")}}]}), "drillFilterOtherVisuals": True}


def segment(t, c, libelle):
    return {"visualType": "slicer",
            "query": {"queryState": {"Values": {"projections": [dict(proj(col(t, c), libelle), active=True)]}}},
            "objects": {"data": [{"properties": {"mode": txt("Dropdown")}}],
                        "header": [{"properties": {"textSize": lit("12D"), "fontColor": couleur(SARCELLE)}}]},
            "visualContainerObjects": cadre(), "drillFilterOtherVisuals": True}


def graphique(type_v, buckets, titre_v, sous_titre=None, objets=None, tri=None):
    qs = {}
    for b, champs in buckets.items():
        ps = []
        for i, ch in enumerate(champs):
            p = proj(*ch) if isinstance(ch, tuple) else proj(ch)
            if b in ("Category", "X") and i == 0 and "Column" in p["field"]:
                p["active"] = True
            ps.append(p)
        qs[b] = {"projections": ps}
    q = {"queryState": qs}
    if tri:
        champ, sens = tri
        q["sortDefinition"] = {"sort": [{"field": champ, "direction": sens}]}
    v = {"visualType": type_v, "query": q, "visualContainerObjects": cadre(titre(titre_v, sous_titre)), "drillFilterOtherVisuals": True}
    if objets:
        v["objects"] = objets
    return v


def etiquettes():
    return {"labels": [{"properties": {"show": lit("true")}}]}


def couleur_unique(c):
    return {"dataPoint": [{"properties": {"fill": couleur(c)}}]}


def f_mesure_min(mesure, seuil):
    return {"name": nid(mesure), "field": mes(mesure), "type": "Advanced", "howCreated": "User",
            "filter": {"Version": 2, "From": [{"Name": "_", "Entity": "_Mesures", "Type": 0}],
                       "Where": [{"Condition": {"Comparison": {"ComparisonKind": 2, "Left": {"Measure": {"Expression": {"SourceRef": {"Source": "_"}}, "Property": mesure}},
                                                              "Right": {"Literal": {"Value": f"{seuil}L"}}}}}]}}


def f_colonne_entre(t, c, mini, maxi):
    ref = {"Column": {"Expression": {"SourceRef": {"Source": "q"}}, "Property": c}}
    return {"name": nid(c), "field": col(t, c), "type": "Advanced", "howCreated": "User",
            "filter": {"Version": 2, "From": [{"Name": "q", "Entity": t, "Type": 0}],
                       "Where": [{"Condition": {"And": {
                           "Left": {"Comparison": {"ComparisonKind": 2, "Left": ref, "Right": {"Literal": {"Value": f"{mini}L"}}}},
                           "Right": {"Comparison": {"ComparisonKind": 4, "Left": ref, "Right": {"Literal": {"Value": f"{maxi}L"}}}}}}}]}}


def f_colonne_valeurs(t, c, valeurs):
    return {"name": nid(c), "field": col(t, c), "type": "Categorical", "howCreated": "User",
            "filter": {"Version": 2, "From": [{"Name": "q", "Entity": t, "Type": 0}],
                       "Where": [{"Condition": {"In": {"Expressions": [{"Column": {"Expression": {"SourceRef": {"Source": "q"}}, "Property": c}}],
                                                       "Values": [[{"Literal": {"Value": "'" + v + "'"}}] for v in valeurs]}}}]}}


def f_topn(t, c, mesure, n):
    return {"name": nid(c), "field": col(t, c), "type": "TopN", "howCreated": "User",
            "filter": {"Version": 2, "From": [
                {"Name": "subquery", "Expression": {"Subquery": {"Query": {"Version": 2,
                    "From": [{"Name": "d", "Entity": t, "Type": 0}, {"Name": "_", "Entity": "_Mesures", "Type": 0}],
                    "Select": [{"Column": {"Expression": {"SourceRef": {"Source": "d"}}, "Property": c}, "Name": "field"}],
                    "OrderBy": [{"Direction": 2, "Expression": {"Measure": {"Expression": {"SourceRef": {"Source": "_"}}, "Property": mesure}}}],
                    "Top": n}}}, "Type": 2},
                {"Name": "d", "Entity": t, "Type": 0}],
                "Where": [{"Condition": {"In": {"Expressions": [{"Column": {"Expression": {"SourceRef": {"Source": "d"}}, "Property": c}}],
                                                "Table": {"SourceRef": {"Source": "subquery"}}}}}]}}


def carte_degradee(t_lieu, mesure, titre_v, sous_titre, fort=SARCELLE):
    v = graphique("filledMap", {"Category": [(col(t_lieu, "lieu"), "Département")], "Tooltips": [mes(mesure)]}, titre_v, sous_titre)
    v["objects"] = {
        "dataPoint": [{"properties": {"fill": {"solid": {"color": {"expr": {"FillRule": {
            "Input": mes(mesure),
            "FillRule": {"linearGradient2": {"min": {"color": {"Literal": {"Value": "'#F1F7F6'"}}}, "max": {"color": {"Literal": {"Value": f"'{fort}'"}}},
                                             "nullColoringStrategy": {"strategy": {"Literal": {"Value": "'noColor'"}}}}}}}}}}},
            "selector": {"data": [{"dataViewWildcard": {"matchingOption": 1}}]}}],
        "mapControls": [{"properties": {"autoZoom": lit("false"), "centerLatitude": lit("46.6D"), "centerLongitude": lit("2.4D"), "zoomLevel": lit("4.6D")}}],
    }
    return v


# ------------------------------------------------------------------ gabarit commun à toutes les pages
PAGES = []
ACCUEIL = Page("accueil", "Accueil", "")


def page(nom, titre_p, question):
    p = Page(nom, titre_p, question)
    PAGES.append(p)
    p.ajouter(0, 0, 1920, 96, zone_texte([[(titre_p, style(24, True, "#FFFFFF"))], [(question, style(13, False, "#E6F2F1", True))]], fond=SARCELLE))
    p.ajouter(1690, 22, 190, 52, bouton("⌂  Accueil", ACCUEIL.name, fond="#0F5C55", taille=14), how="InsertVisualButton")
    p.ajouter(40, 106, 1840, 44, {"visualType": "pageNavigator", "drillFilterOtherVisuals": True}, how="InsertVisualButton")
    return p


def pied(p, texte):
    p.ajouter(40, 1036, 1840, 36, zone_texte([[("Méthode et limites : ", style(10, True, GRIS)), (texte, style(10, False, GRIS, True))]]))


# ------------------------------------------------------------------ Page 1 · Combien et où ?
p1 = page("q1", "1 · Combien de pass, et où ?", "Trois saisons, 4,25 millions d'activations : comment le recours évolue-t-il et où reste-t-il faible ?")
p1.ajouter(40, 165, 330, 120, segment("dim_saison", "saison", "Saison"))
for i, (m, l) in enumerate([("Activations", "Activations"), ("Part filles %", "Part des filles (%)"), ("Pénétration ‰", "Pass pour 1 000 jeunes 6-17 ans (2024-25)"), ("Recours estimé %", "Recours des familles ARS (%, 2024-25)")]):
    p1.ajouter(390 + i * 380, 165, 360, 120, carte_kpi(m, l))
p1.ajouter(40, 305, 880, 355, graphique("columnChart", {"Category": [col("q1_saisons", "saison")], "Y": [mes("Activations 6-13 ans"), mes("Activations 14-17 ans"), mes("Activations 18-30 ans")]},
                                         "Activations par saison et par âge", "Empilées par tranche d'âge", etiquettes()))
p1.ajouter(40, 675, 880, 350, graphique("lineChart", {"Category": [col("q4_jours", "date_activation")], "Y": [mes("Activations par jour")], "Series": [col("q4_jours", "saison")]},
                                         "Activations jour par jour", "Le pic de la rentrée, chaque année"))
p1.ajouter(940, 305, 940, 720, carte_degradee("dim_departement", "Recours estimé %", "Recours des familles ARS par département (2024-2025)", "Plus la couleur est foncée, plus le recours est élevé"))
pied(p1, "une activation n'est pas une personne ; le recours rapporte les pass CAF/MSA aux enfants des foyers ARS 2024 (estimation, Mayotte exclue).")

# ------------------------------------------------------------------ Page 2 · Sports et publics
p2 = page("q2", "2 · Dans quels sports, et pour qui ?", "Le pass suit-il la carte des licences de l'étude dataviz ? Profite-t-il autant aux filles ?")
p2.ajouter(40, 165, 330, 120, segment("dim_saison", "saison", "Saison"))
p2.ajouter(390, 165, 360, 120, carte_kpi("Activations fédération", "Activations (saison choisie)"))
p2.ajouter(770, 165, 360, 120, carte_kpi("Pass pour 100 licences jeunes", "Pass pour 100 licences de 5-19 ans"))
p2.ajouter(1150, 165, 360, 120, carte_kpi("Part filles pass %", "Filles dans les pass (%)"))
p2.ajouter(1530, 165, 350, 120, carte_kpi("Part filles licences %", "Filles dans les licences jeunes (%)"))
p2.ajouter(40, 305, 900, 360, graphique("clusteredBarChart", {"Category": [col("q2_federations_saisons", "federation_court")], "Y": [mes("Activations fédération")]},
                                         "Les 12 fédérations qui reçoivent le plus de pass", None, {**etiquettes(), **couleur_unique(SARCELLE)}, (mes("Activations fédération"), "Descending")),
           [f_topn("q2_federations_saisons", "federation_court", "Activations fédération", 12)])
p2.ajouter(960, 305, 920, 360, graphique("clusteredBarChart", {"Category": [col("q2_poids_pass_licences_2023", "federation_court")], "Y": [mes("Pass pour 100 licences jeunes")]},
                                          "Poids du pass dans les licences jeunes", "Pass 2022-23 pour 100 licences de 5-19 ans 2023 (12 plus grosses fédérations)",
                                          {**etiquettes(), **couleur_unique(MARINE)}, (mes("Pass pour 100 licences jeunes"), "Descending")),
           [f_mesure_min("Pass 2022-2023", 28000)])
p2.ajouter(40, 680, 900, 345, graphique("clusteredBarChart", {"Category": [col("q2_poids_pass_licences_2023", "federation_court")], "Y": [mes("Part filles licences %"), mes("Part filles pass %")]},
                                         "Part des filles : licences contre pass (%)", "Même lecture que la page « Féminisation » de l'étude dataviz", etiquettes(), (mes("Part filles pass %"), "Descending")),
           [f_mesure_min("Pass 2022-2023", 28000)])
p2.ajouter(960, 680, 920, 345, graphique("clusteredColumnChart", {"Category": [col("q3_age_sexe", "age")], "Y": [mes("Activations par âge")], "Series": [col("q3_age_sexe", "sexe")]},
                                          "Activations par âge et par sexe", "De 5 à 30 ans"),
           [f_colonne_entre("q3_age_sexe", "age", 5, 30)])
pied(p2, "la FF des Clubs Omnisports est écartée (le pass suit le club omnisports, la licence suit le sport) ; seules les fédérations de plus de 28 000 pass sont comparées.")

# ------------------------------------------------------------------ Page 3 · Quand ? Effet des JO
p3 = page("q4", "3 · Quand ? L'effet des Jeux de Paris 2024", "La rentrée 2024 a-t-elle profité de l'élan olympique ? Les quartiers prioritaires ont-ils gagné des licenciés ?")
p3.ajouter(40, 165, 1840, 400, graphique("lineChart", {"Category": [col("q4_jours", "date_activation")], "Y": [mes("Activations par jour")], "Series": [col("q4_jours", "saison")]},
                                          "Activations jour par jour, trois saisons", "Record le 25 septembre 2024 : 29 193 activations en une journée"))
p3.ajouter(40, 580, 900, 445, graphique("clusteredBarChart", {"Category": [col("q4_federations_avant_apres_jo", "federation_court")], "Y": [mes("Évolution après les JO %")]},
                                         "Évolution des pass 2024-25 contre 2023-24 (%)", "Les 10 fédérations de plus de 41 000 pass",
                                         {**etiquettes(), **couleur_unique(ORANGE)}, (mes("Évolution après les JO %"), "Descending")),
           [f_mesure_min("Activations 2024-2025 (JO)", 41000)])
p3.ajouter(960, 580, 920, 445, graphique("clusteredColumnChart", {"Category": [col("q4_licences_qpv_2019_2023", "millesime")], "Y": [mes("Licences jeunes (QPV)")], "Series": [col("q4_licences_qpv_2019_2023", "zone")]},
                                          "Licences de 5-19 ans, 2019 contre 2023", "Communes avec / sans quartier prioritaire (liste 2024) : +9,4 % contre +6,6 %", etiquettes()))
pied(p3, "l'effet JO est une comparaison de saisons, pas une preuve de causalité ; QPV comparés à géographie constante (communes, liste 2024).")

# ------------------------------------------------------------------ Page 4 · Réforme
p4 = page("q5", "4 · Que change la réforme 2025 ?", "Si la règle 2025-2026 (14-17 ans seulement) avait existé en 2024-2025, combien de pass auraient disparu, et où ?")
p4.ajouter(40, 165, 440, 130, carte_kpi("Pass perdus réforme (M)", "Pass perdus (millions)"))
p4.ajouter(500, 165, 440, 130, carte_kpi("Part perdue réforme %", "Part des pass perdus (%)"))
p4.ajouter(40, 315, 900, 710, graphique("clusteredBarChart", {"Category": [col("q5_reforme_federations", "federation_court")], "Y": [mes("Part perdue par fédération %")]},
                                         "Part des pass perdus par fédération (%)", "Les sports d'enfants perdent le plus (10 plus grosses fédérations)",
                                         {**etiquettes(), **couleur_unique(ROUGE)}, (mes("Part perdue par fédération %"), "Descending")),
           [f_mesure_min("Activations fédération 2024-2025", 41000)])
p4.ajouter(960, 165, 920, 860, carte_degradee("dim_departement", "Part perdue réforme %", "Part des pass 2024-25 perdus avec la règle 2025, par département", "Simulation sur les bénéficiaires 2024-2025", fort=ROUGE))
pied(p4, "réforme simulée : on retire les 6-13 ans des bénéficiaires 2024-2025 ; l'effet réel (report vers d'autres aides) reste à mesurer.")

# ------------------------------------------------------------------ Page 5 · Où agir ?
p5 = page("q6", "5 · Où agir ? Les territoires à cibler", "Croiser la demande (recours au pass) et l'offre (clubs) pour classer chaque département en quatre profils.")
p5.ajouter(40, 165, 330, 120, segment("dim_entite", "entite", "Entité (AC ou DRAJES)"))
for i, (m, l) in enumerate([("Départements prioritaires", "Départements prioritaires"), ("Non couverts en zone prioritaire", "Jeunes ARS non couverts (prioritaires)"),
                            ("Licences pour 1 000 hab.", "Licences pour 1 000 hab. (étude dataviz)"), ("Clubs pour 10 000 jeunes", "Clubs pour 10 000 jeunes de 5-19 ans")]):
    p5.ajouter(390 + i * 380, 165, 360, 120, carte_kpi(m, l))
p5.ajouter(40, 305, 900, 720, graphique("scatterChart", {"Category": [(col("q6_profils_departements", "nom_dep"), "Département")], "X": [mes("Clubs pour 10 000 jeunes")],
                                                        "Y": [mes("Recours départemental %")], "Series": [(col("q6_profils_departements", "profil"), "Profil")]},
                                         "Offre de clubs (X) contre recours au pass (Y)", "Chaque point est un département ; les deux médianes séparent les quatre profils",
                                         {"categoryLabels": [{"properties": {"show": lit("false")}}]}))
p5.ajouter(960, 305, 920, 440, graphique("filledMap", {"Category": [(col("q6_profils_departements", "lieu"), "Département")], "Series": [(col("q6_profils_departements", "profil"), "Profil")]},
                                          "Carte des quatre profils", None,
                                          {"mapControls": [{"properties": {"autoZoom": lit("false"), "centerLatitude": lit("46.6D"), "centerLongitude": lit("2.4D"), "zoomLevel": lit("4.3D")}}]}))
p5.ajouter(960, 760, 920, 265, graphique("tableEx", {"Values": [(col("q6_profils_departements", "nom_dep"), "Département"), (col("q6_profils_departements", "profil"), "Profil"),
                                                               (mes("Recours départemental %"), "Recours %"), (mes("Clubs pour 10 000 jeunes"), "Clubs / 10 000 jeunes"),
                                                               (mes("Jeunes éligibles non couverts"), "Jeunes non couverts")]},
                                          "Où sont les jeunes éligibles non couverts ?", None, None, (mes("Jeunes éligibles non couverts"), "Descending")))
pied(p5, "profils fondés sur les médianes départementales (recours 29,2 %, 149 clubs pour 10 000 jeunes) ; non couverts = enfants des foyers ARS moins pass CAF/MSA (estimation).")

# ------------------------------------------------------------------ Page 6 · Le pass fait-il des licenciés ?
p6 = page("q7", "6 · Le pass fait-il des licenciés ?", "Les fédérations où le pass pèse le plus ont-elles gagné plus de licenciés jeunes entre 2019 et 2023 ?")
p6.ajouter(40, 165, 1100, 860, graphique("scatterChart", {"Category": [(col("q7_federations_croissance", "federation_court"), "Fédération")], "X": [mes("Poids du pass dans la fédération %")],
                                                         "Y": [mes("Évolution licences jeunes 2019-2023 %")], "Size": [mes("Licences jeunes 2023")]},
                                          "Poids du pass (X) contre évolution des licences jeunes 2019-2023 (Y)", "57 fédérations de plus de 10 000 licences jeunes ; taille = licences jeunes 2023"))
p6.ajouter(1160, 165, 720, 430, graphique("clusteredColumnChart", {"Category": [(col("q7_federations_croissance", "groupe_poids"), "Poids du pass")], "Y": [mes("Évolution licences jeunes 2019-2023 %")]},
                                           "Évolution des licences jeunes selon le poids du pass (%)", None, {**etiquettes(), **couleur_unique(MAUVE)}))
p6.ajouter(1160, 615, 720, 410, zone_texte([
    [("Lecture", style(16, True, SARCELLE))],
    [("Aucun lien visible : corrélation de -0,03 entre le poids du pass et la croissance des licences jeunes.", style(12))],
    [("Les fédérations où le pass pèse moins de 10 % ont même progressé davantage (+9,4 %) que celles où il pèse plus de 20 % (+2,5 %).", style(12))],
    [("Ce n'est pas la preuve que le pass est inutile : il sert surtout à payer une licence que la famille aurait prise de toute façon, ou il évite des abandons. Sans identifiant, on ne peut pas suivre un jeune d'une année sur l'autre.", style(12, italique=True))],
], fond="#FFFFFF", bordure=True))
pied(p6, "licences INJEP 2019 et 2023 (5-19 ans) ; pass 2022-2023 ; corrélation n'est pas causalité.")

# ------------------------------------------------------------------ Page 7 · Contrôles et passerelle
p7 = page("q8", "7 · Que surveiller chaque mois ? Passerelle vers le projet final", "Six règles de cohérence, un indicateur de risque mensuel par entité, et les communes à contrôler en priorité.")
p7.ajouter(40, 165, 330, 120, segment("dim_entite", "entite", "Entité (AC ou DRAJES)"))
for i, (m, l) in enumerate([("Taux anomalies R1-R4 %", "Anomalies réglementaires (%)"), ("Mois au rouge", "Mois au rouge (≥ 1 %)"), ("Mois à l'orange", "Mois à l'orange (0,5 à 1 %)"),
                            ("Alertes transmises au projet final", "Alertes transmises au projet final")]):
    p7.ajouter(390 + i * 380, 165, 360, 120, carte_kpi(m, l))
p7.ajouter(40, 305, 900, 355, graphique("lineChart", {"Category": [col("q8_kri_mensuel", "date_mois")], "Y": [mes("Taux mensuel R1-R4 %")], "Series": [(col("dim_entite", "code_entite"), "Entité")]},
                                         "Indicateur de risque mensuel : taux d'anomalies R1-R4 (%)", "Seuils : orange 0,5 %, rouge 1 % (mois hors campagne et de moins de 200 pass exclus des statuts)"))
p7.ajouter(960, 305, 920, 355, graphique("columnChart", {"Category": [(col("coherence_par_entite", "code_entite"), "Entité")],
                                                        "Y": [mes("Alertes R1 âge"), mes("Alertes R2 tardive"), mes("Alertes R3 sur-recours"), mes("Alertes R4 fédération absente")]},
                                          "Anomalies réglementaires par entité et par règle (3 saisons)", None, etiquettes()))
p7.ajouter(40, 675, 900, 350, graphique("lineChart", {"Category": [col("anomalies_par_mois", "mois")], "Y": [mes("Alertes transmises au projet final")], "Series": [(col("anomalies_par_mois", "scenario"), "Règle")]},
                                         "Fichier transmis au projet final : alertes par mois et par règle", "anomalies_par_mois.csv : code_entite ; scenario ; mois ; nb_alertes"))
p7.ajouter(960, 675, 920, 350, graphique("tableEx", {"Values": [(col("q8_communes_a_controler", "rang"), "Rang"), (col("q8_communes_a_controler", "commune"), "Commune"),
                                                               (col("q8_communes_a_controler", "dep"), "Dép."), (col("q8_communes_a_controler", "code_entite"), "Entité"),
                                                               (col("q8_communes_a_controler", "activations"), "Pass 2024-25"), (col("q8_communes_a_controler", "alertes_r1_r4"), "Alertes R1-R4"),
                                                               (col("q8_communes_a_controler", "taux_r1_r4_pct"), "Taux %")]},
                                          "Les 20 communes à contrôler en priorité (2024-2025)", None, None, (col("q8_communes_a_controler", "rang"), "Ascending")),
           [f_colonne_entre("q8_communes_a_controler", "rang", 1, 20)])
pied(p7, "une anomalie n'est pas une fraude : elle désigne un dossier à vérifier. Les volumes sont réels ; le délai de traitement du projet final reste simulé.")

# ------------------------------------------------------------------ Page 8 · Méthode et qualité
p8 = page("methode", "8 · Méthode et qualité des données", "D'où viennent les chiffres, comment ils ont été nettoyés, et pourquoi Spark.")
p8.ajouter(40, 165, 900, 420, zone_texte([
    [("La chaîne de traitement", style(16, True, SARCELLE))],
    [("1. Collecte par l'API data.gouv.fr (Colab) : 7 sources ouvertes, 11,6 millions de lignes, 1,25 Go.", style(12))],
    [("2. Couche brute : les fichiers tels que téléchargés, jamais modifiés.", style(12))],
    [("3. Couche propre (Spark, Parquet) : lecture multiLine, communes rattachées au COG 2024, fédérations reliées aux codes INJEP.", style(12))],
    [("4. Couche métier (Spark) : indicateurs Q1 à Q8, six règles de cohérence, fichiers CSV pour Power BI.", style(12))],
    [("5. Contrôles : 16 535 056 licences 2023 retrouvées (comme dans l'étude dataviz), écart médian de 0,19 % avec le Pass'Sport officiel.", style(12))],
    [("6. Bases : MongoDB (local et Atlas, 12 pipelines), Neo4j Aura (graphe), MySQL (étoile, fonctions et procédures) ; ce rapport lit MySQL.", style(12))],
    [("Colab : extraction, Spark, machine learning · PyCharm : ingestion, MySQL, pipelines Python · dépôt GitHub versionné.", style(11, italique=True, coul=GRIS))],
], fond="#FFFFFF", bordure=True))
p8.ajouter(960, 165, 920, 420, graphique("tableEx", {"Values": [(col("q9_journal_nettoyage", "source"), "Source"), (col("q9_journal_nettoyage", "regle"), "Règle de nettoyage"),
                                                               (col("q9_journal_nettoyage", "lignes"), "Lignes")]},
                                          "Journal de nettoyage : chaque règle est comptée", None))
p8.ajouter(40, 600, 900, 425, graphique("clusteredBarChart", {"Category": [(col("q9_banc_essai", "essai"), "Essai")], "Y": [mes("Secondes")]},
                                         "Banc d'essai : le même calcul sur 4,25 M de lignes (secondes)", "Mesuré sur le PC qui a lancé le script 04",
                                         {**etiquettes(), **couleur_unique(SARCELLE)}))
p8.ajouter(960, 600, 920, 425, zone_texte([
    [("Limites à annoncer", style(16, True, ROUGE))],
    [("• Pas d'identifiant : une activation n'est pas une personne, pas de suivi d'une saison à l'autre.", style(12))],
    [("• Commune ambiguë : domicile du jeune ou siège du club.", style(12))],
    [("• Éligibles estimés : ARS départementale, population 2021.", style(12))],
    [("• Réforme simulée : les données 2025-2026 ne sont pas publiées.", style(12))],
    [("• Seuils choisis pour R3, R5, R6 et le feu tricolore : à faire varier avant de conclure.", style(12))],
    [("• Corrélation n'est pas causalité.", style(12))],
], fond="#FFFFFF", bordure=True))
pied(p8, "toutes les données sont ouvertes (Licence Ouverte 2.0) ; calculs reproductibles avec les notebooks Colab et les scripts du dépôt GitHub.")

# ------------------------------------------------------------------ Page 9 · Machine learning
p9 = page("ml", "9 · Machine learning : profils de communes et pass attendus", "K-means et DBSCAN regroupent 13 790 communes ; deux régressions estiment le taux de pass qu'une commune « devrait » avoir.")
p9.ajouter(40, 165, 330, 120, segment("ml_communes", "profil", "Profil K-means"))
for i, (m, l) in enumerate([("Communes analysées (ML)", "Communes analysées (≥ 100 jeunes)"), ("Communes atypiques (DBSCAN)", "Communes atypiques (DBSCAN)"),
                            ("R² forêt aléatoire", "R² de la forêt aléatoire (test)"), ("Pass manquants (sous la prévision)", "Pass « manquants » sous la prévision")]):
    p9.ajouter(390 + i * 380, 165, 360, 120, carte_kpi(m, l))
p9.ajouter(40, 305, 600, 355, graphique("clusteredBarChart", {"Category": [(col("ml_communes", "profil"), "Profil")], "Y": [mes("Communes par profil")]},
                                         "Quatre profils de communes (K-means, k = 4)", "Variables centrées-réduites ; silhouette 0,17 : profils qui se chevauchent",
                                         {**etiquettes(), **couleur_unique(VIOLET)}, (mes("Communes par profil"), "Descending")))
p9.ajouter(660, 305, 1220, 355, graphique("tableEx", {"Values": [(col("ml_profils_kmeans", "profil"), "Profil"), (col("ml_profils_kmeans", "communes"), "Communes"),
                                                                (col("ml_profils_kmeans", "pass_pour_1000"), "Pass / 1 000 jeunes"), (col("ml_profils_kmeans", "licences_pour_100"), "Licences / 100 jeunes"),
                                                                (col("ml_profils_kmeans", "clubs_pour_1000"), "Clubs / 1 000 jeunes"), (col("ml_profils_kmeans", "taux_ars_dep"), "Taux ARS dép."),
                                                                (col("ml_profils_kmeans", "evolution_pass"), "Évolution pass")]},
                                          "Portrait médian de chaque profil", None))
p9.ajouter(40, 675, 600, 350, graphique("clusteredBarChart", {"Category": [(col("ml_regression_variables", "libelle"), "Variable")], "Y": [mes("Importance (forêt aléatoire)")]},
                                         "Ce qui explique le taux de pass (forêt aléatoire)", "Importance des variables ; le taux ARS du département domine",
                                         {**etiquettes(), **couleur_unique(SARCELLE)}, (mes("Importance (forêt aléatoire)"), "Descending")))
p9.ajouter(660, 675, 1220, 350, graphique("tableEx", {"Values": [(col("ml_communes", "libelle_commune"), "Commune"), (col("ml_communes", "dep"), "Dép."),
                                                                (col("ml_communes", "pop_6_17"), "Jeunes 6-17 ans"), (col("ml_communes", "pass_2024"), "Pass 2024-25"),
                                                                (col("ml_communes", "pass_attendus_rf"), "Pass attendus"), (col("ml_communes", "ecart_rf_pct"), "Écart %"),
                                                                (col("ml_communes", "profil"), "Profil")]},
                                          "Communes de plus de 1 000 jeunes les plus en dessous de la prévision", "Cibles d'une campagne d'information (ou d'une vérification des données)",
                                          None, (col("ml_communes", "ecart_rf_pct"), "Ascending")),
           [f_colonne_entre("ml_communes", "pop_6_17", 1000, 10000000)])
pied(p9, "un modèle n'explique pas tout (R² 0,24) : l'écart désigne des communes à regarder de près, pas des coupables ; validation sur 20 % de communes jamais vues.")

# ------------------------------------------------------------------ Accueil (en premier dans l'ordre des pages)
a = ACCUEIL
a.ajouter(0, 0, 1920, 200, zone_texte([
    [("Pass'Sport et licences sportives", style(34, True, "#FFFFFF"))],
    [("Qui l'État aide-t-il à devenir licencié, et que change la réforme 2025 ?", style(18, False, "#E6F2F1"))],
    [("Projet data · 100 % open data · Colab et Spark, MongoDB Atlas, Neo4j Aura, MySQL · machine learning · saisons 2022-2023 à 2024-2025", style(12, False, "#CFE6E4", True))],
], fond=SARCELLE))
for i, (m, l) in enumerate([("Activations (M)", "Pass activés en 3 saisons (millions)"), ("Pénétration ‰", "Pass pour 1 000 jeunes 6-17 ans"), ("Recours estimé %", "Recours des familles ARS (%)"),
                            ("Pass perdus réforme (M)", "Pass perdus avec la règle 2025 (M)"), ("Taux anomalies R1-R4 %", "Anomalies réglementaires (%)")]):
    a.ajouter(60 + i * 364, 230, 340, 140, carte_kpi(m, l))
TUILES = [(p1, SARCELLE), (p2, MARINE), (p3, ORANGE), (p4, ROUGE), (p5, VIOLET), (p6, MAUVE), (p7, "#0F5C55"), (p8, GRIS), (p9, OR)]
for i, (p, c) in enumerate(TUILES):
    x, y = 60 + (i % 5) * 364, 400 + (i // 5) * 190
    a.ajouter(x, y, 340, 165, bouton(p.titre.split(" : ")[0].split(" ?")[0] + (" ?" if "?" in p.titre.split(" : ")[0] else ""), p.name, fond=c, taille=15), how="InsertVisualButton")
a.ajouter(60, 790, 1800, 250, zone_texte([
    [("Le fil rouge des trois projets", style(16, True, SARCELLE))],
    [("Étude dataviz : où sont les 16,5 millions de licenciés ? (INJEP 2023, MySQL, Power BI).", style(12))],
    [("Ce projet : qui l'État aide-t-il à devenir licencié avec le Pass'Sport, que change la réforme, et comment contrôler ? Refait sur une architecture cloud et locale (Colab, MongoDB, Neo4j, MySQL) avec du machine learning.", style(12))],
    [("Projet final : comment le ministère pilote-t-il ses risques ? Il reçoit d'ici les alertes mensuelles par entité (page 7).", style(12))],
    [("Sources : data.gouv.fr (Pass'Sport, licences et clubs INJEP 2019 et 2023), INSEE (population 2021, COG 2024), CNAF (ARS), ANCT (QPV). Cliquez sur une tuile pour ouvrir une page ; le bouton « Accueil » ramène ici.", style(11, False, GRIS, True))],
], fond="#FFFFFF", bordure=True))

TOUTES = [ACCUEIL] + PAGES

# =================================================================== 3. ÉCRITURE DES FICHIERS
if SORTIE.exists():
    shutil.rmtree(SORTIE)
rep = SORTIE / "PassSport.Report"
sm = SORTIE / "PassSport.SemanticModel"
(rep / "definition" / "pages").mkdir(parents=True)
sm.mkdir(parents=True)


def ecrire(chemin, obj):
    chemin.parent.mkdir(parents=True, exist_ok=True)
    chemin.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")


ecrire(SORTIE / "PassSport.pbip", {"$schema": "https://developer.microsoft.com/json-schemas/fabric/pbip/pbipProperties/1.0.0/schema.json",
                                   "version": "1.0", "artifacts": [{"report": {"path": "PassSport.Report"}}], "settings": {"enableAutoRecovery": True}})
ecrire(rep / "definition.pbir", {"$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definitionProperties/2.0.0/schema.json",
                                 "version": "4.0", "datasetReference": {"byPath": {"path": "../PassSport.SemanticModel"}}})
ecrire(sm / "definition.pbism", {"$schema": "https://developer.microsoft.com/json-schemas/fabric/item/semanticModel/definitionProperties/1.0.0/schema.json",
                                 "version": "1.0", "settings": {}})
ecrire(sm / "model.bim", modele)
for dossier, typ in [(rep, "Report"), (sm, "SemanticModel")]:
    ecrire(dossier / ".platform", {"$schema": "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json",
                                   "metadata": {"type": typ, "displayName": "PassSport"}, "config": {"version": "2.0", "logicalId": guid(typ)}})

THEME = {
    "name": "PassSport", "dataColors": [SARCELLE, MARINE, ORANGE, VIOLET, ROSE, MAUVE, OR, ROUGE, "#3599B8", "#4AC5BB", "#5F6B6D", "#FB8281"],
    "foreground": TEXTE, "background": "#FFFFFF", "tableAccent": SARCELLE, "good": "#1A9850", "neutral": "#F2C811", "bad": "#D73027",
    "maximum": SARCELLE, "center": "#CFE6E4", "minimum": "#F1F7F6",
    "textClasses": {"title": {"fontFace": "Segoe UI Semibold", "fontSize": 14, "color": TEXTE},
                    "callout": {"fontFace": "Segoe UI Semibold", "fontSize": 30, "color": SARCELLE},
                    "label": {"fontFace": "Segoe UI", "fontSize": 11, "color": GRIS}},
    "visualStyles": {"page": {"*": {"background": [{"color": {"solid": {"color": FOND}}, "transparency": 0}],
                                     "outspace": [{"color": {"solid": {"color": FOND}}, "transparency": 0}]}}},
}
static = rep / "StaticResources"
ecrire(static / "RegisteredResources" / "PassSport_theme.json", THEME)
base_theme = Path(__file__).with_name("Fluent2-CY26SU10.json")
shutil.copy(base_theme, static / "SharedResources" / "BaseThemes" / "Fluent2-CY26SU10.json") if (static / "SharedResources" / "BaseThemes").mkdir(parents=True) is None else None

ecrire(rep / "definition" / "version.json", {"$schema": f"{SCH}/versionMetadata/1.0.0/schema.json", "version": "2.0.0"})
ecrire(rep / "definition" / "report.json", {
    "$schema": f"{SCH}/report/3.3.0/schema.json",
    "themeCollection": {
        "baseTheme": {"name": "Fluent2-CY26SU10", "reportVersionAtImport": {"visual": "2.13.0", "report": "3.3.0", "page": "2.1.0"}, "type": "SharedResources"},
        "customTheme": {"name": "PassSport_theme.json", "reportVersionAtImport": {"visual": "2.13.0", "report": "3.3.0", "page": "2.1.0"}, "type": "RegisteredResources"}},
    "objects": {"outspacePane": [{"properties": {"expanded": lit("false")}}]},
    "resourcePackages": [
        {"name": "SharedResources", "type": "SharedResources", "items": [{"name": "Fluent2-CY26SU10", "path": "BaseThemes/Fluent2-CY26SU10.json", "type": "BaseTheme"}]},
        {"name": "RegisteredResources", "type": "RegisteredResources", "items": [{"name": "PassSport_theme.json", "path": "PassSport_theme.json", "type": "CustomTheme"}]}],
    "settings": {"useStylableVisualContainerHeader": True, "exportDataMode": "AllowSummarized", "defaultDrillFilterOtherVisuals": True,
                 "allowChangeFilterTypes": True, "useEnhancedTooltips": True, "useDefaultAggregateDisplayName": True},
})
ecrire(rep / "definition" / "pages" / "pages.json", {"$schema": f"{SCH}/pagesMetadata/1.1.0/schema.json",
                                                     "pageOrder": [p.name for p in TOUTES], "activePageName": ACCUEIL.name})
for p in TOUTES:
    d = rep / "definition" / "pages" / p.name
    ecrire(d / "page.json", {"$schema": f"{SCH}/page/2.1.0/schema.json", "name": p.name, "displayName": p.titre.split(" · ")[-1] if p is not ACCUEIL else "Accueil",
                             "displayOption": "FitToPage", "height": 1080, "width": 1920})
    for v in p.visuels:
        ecrire(d / "visuals" / v["name"] / "visual.json", v)

print(f"Projet écrit dans {SORTIE}")
print(f"  {len(tables)} tables, {len(MESURES)} mesures, {len(RELATIONS)} relations, {len(TOUTES)} pages, {sum(len(p.visuels) for p in TOUTES)} visuels")
