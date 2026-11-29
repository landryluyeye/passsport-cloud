// Requêtes Cypher du projet Pass'Sport (à coller une par une dans la console Aura > Query)
// Chaque bloc commence par une ligne « // ===== titre ». 08_graphe_neo4j.py les rejoue toutes.

// ===== 01 Fédérations présentes dans le plus de départements en 2024-2025
MATCH (f:Federation)-[p:PRATIQUEE {saison: "2024-2025"}]->(d:Departement)
WHERE p.pass >= 10
RETURN f.nom AS federation, count(d) AS departements, sum(p.pass) AS pass
ORDER BY departements DESC, pass DESC LIMIT 15;

// ===== 02 Recours estimé par région (chemin Région > Département)
// recours = pass 6-17 ans CAF ou MSA / enfants des foyers ARS
MATCH (r:Region)-[:CONTIENT]->(d:Departement)
WHERE d.enfants_ars > 0
RETURN r.nom AS region, sum(d.pass_2024) AS pass_2024, round(100.0 * sum(d.pass_ars) / sum(d.enfants_ars), 1) AS recours_ars_pct
ORDER BY recours_ars_pct;

// ===== 03 Fédérations où le pass pèse le plus face aux licences jeunes
MATCH (f:Federation)
WHERE f.licences_jeunes_2023 > 20000 AND f.pass_2024 IS NOT NULL
RETURN f.nom AS federation, f.pass_2024 AS pass_2024, f.licences_jeunes_2023 AS licences_jeunes,
       round(100.0 * f.pass_2024 / f.licences_jeunes_2023, 1) AS pass_pour_100_licences
ORDER BY pass_pour_100_licences DESC LIMIT 12;

// ===== 04 Départements où les filles dépassent 60 % des pass d'une grande fédération
MATCH (f:Federation)-[p:PRATIQUEE {saison: "2024-2025"}]->(d:Departement)
WHERE p.pass >= 1000 AND 1.0 * p.filles / p.pass > 0.6
RETURN f.nom AS federation, count(d) AS departements, round(avg(100.0 * p.filles / p.pass), 1) AS part_filles_moyenne
ORDER BY departements DESC LIMIT 10;

// ===== 05 Créer les liens PROCHE entre fédérations (indice de Jaccard sur les départements où elles comptent)
MATCH (f:Federation)-[p:PRATIQUEE {saison: "2024-2025"}]->(d:Departement)
WHERE p.pass >= 200
WITH f, collect(d) AS deps
WITH collect({f: f, deps: deps}) AS toutes
UNWIND toutes AS a
UNWIND toutes AS b
WITH a, b WHERE a.f.code < b.f.code
WITH a.f AS f1, b.f AS f2, size([x IN a.deps WHERE x IN b.deps]) AS communs, size(a.deps) + size(b.deps) AS somme
WITH f1, f2, 1.0 * communs / (somme - communs) AS jaccard WHERE jaccard >= 0.6
MERGE (f1)-[r:PROCHE]-(f2) SET r.jaccard = round(jaccard, 2)
RETURN count(r) AS liens_crees;

// ===== 06 Les fédérations les plus proches du football
MATCH (foot:Federation {nom: "FF de Football"})-[r:PROCHE]-(autre:Federation)
RETURN autre.nom AS federation, r.jaccard AS jaccard
ORDER BY jaccard DESC LIMIT 10;

// ===== 07 Communes QPV des 5 DRAJES : jeunes concernés par entité
MATCH (d:Departement)-[:CONTIENT]->(c:Commune {qpv: true})
RETURN d.entite AS entite, count(c) AS communes_qpv, round(sum(c.jeunes_6_17)) AS jeunes_6_17
ORDER BY jeunes_6_17 DESC;
