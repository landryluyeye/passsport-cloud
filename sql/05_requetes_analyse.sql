-- ============================================================
-- Pass'Sport cloud · 05 · Requêtes d'analyse (une par question du rapport)
-- Chaque requête commence par « -- [nom] » : 09_chargement_mysql.py les exécute et range les résultats.
-- ============================================================
USE passsport;

-- [q1_saisons] Activations par saison, part des filles et des 6-13 ans
SELECT dt.saison, COUNT(*) AS activations,
       ROUND(100 * AVG(b.sexe = 'F'), 1) AS part_filles_pct,
       ROUND(100 * AVG(b.tranche = '6-13 ans'), 1) AS part_6_13_pct
FROM fait_activation a
JOIN dim_date dt ON dt.date_jour = a.date_jour
JOIN dim_beneficiaire b ON b.id_beneficiaire = a.id_beneficiaire
GROUP BY dt.saison ORDER BY dt.saison;

-- [q2_poids_pass_licences] Pass 2024-2025 pour 100 licences jeunes 2023, par fédération (jointure sur la dimension)
WITH p AS (SELECT a.code_fede, COUNT(*) AS pass FROM fait_activation a JOIN dim_date dt ON dt.date_jour = a.date_jour
           WHERE dt.saison = '2024-2025' AND a.code_fede IS NOT NULL GROUP BY a.code_fede),
     l AS (SELECT code_fede, SUM(jeunes_5_19) AS licences_jeunes FROM fait_licence WHERE millesime = 2023 GROUP BY code_fede)
SELECT f.nom, p.pass, l.licences_jeunes, ROUND(100 * p.pass / l.licences_jeunes, 1) AS pass_pour_100_licences
FROM p JOIN l USING (code_fede) JOIN dim_federation f USING (code_fede)
WHERE l.licences_jeunes >= 20000
ORDER BY pass_pour_100_licences DESC LIMIT 15;

-- [q4_rentree] Rentrées de septembre-octobre : effet des Jeux de Paris 2024 ? (fonction de fenêtrage LAG)
SELECT saison, activations, LAG(activations) OVER (ORDER BY saison) AS saison_precedente,
       ROUND(100 * (activations / LAG(activations) OVER (ORDER BY saison) - 1), 1) AS evolution_pct
FROM (SELECT dt.saison, COUNT(*) AS activations FROM fait_activation a JOIN dim_date dt ON dt.date_jour = a.date_jour
      WHERE dt.rentree = 1 GROUP BY dt.saison) t;

-- [q4_qpv_licences] Licences jeunes 2019 -> 2023 : communes avec QPV contre sans
-- LEFT JOIN : les licences 2019 rattachées à un ancien code commune (absent du COG 2024) restent comptées « sans QPV »
SELECT COALESCE(c.a_qpv, 0) AS a_qpv, SUM(CASE WHEN l.millesime = 2019 THEN l.jeunes_5_19 END) AS jeunes_2019,
       SUM(CASE WHEN l.millesime = 2023 THEN l.jeunes_5_19 END) AS jeunes_2023,
       ROUND(100 * (SUM(CASE WHEN l.millesime = 2023 THEN l.jeunes_5_19 END) / SUM(CASE WHEN l.millesime = 2019 THEN l.jeunes_5_19 END) - 1), 1) AS evolution_pct
FROM fait_licence l LEFT JOIN dim_commune c USING (code_commune)
GROUP BY COALESCE(c.a_qpv, 0);

-- [q6_departements_peu_couverts] Départements sous la médiane de clubs ET de recours (CTE + fonction de fenêtrage PERCENT_RANK)
WITH clubs AS (SELECT c.dep, SUM(f.clubs) AS clubs FROM fait_club f JOIN dim_commune c USING (code_commune)
               WHERE f.millesime = 2023 GROUP BY c.dep),
     pass_ars AS (SELECT a.dep, COUNT(*) AS pass FROM fait_activation a
                  JOIN dim_date dt ON dt.date_jour = a.date_jour AND dt.saison = '2024-2025'
                  JOIN dim_beneficiaire b ON b.id_beneficiaire = a.id_beneficiaire
                  WHERE b.age BETWEEN 6 AND 17 AND a.organisme IN ('CAF', 'MSA') GROUP BY a.dep),
     ind AS (SELECT d.dep, d.nom, 10000 * cl.clubs / d.pop_5_19 AS clubs_pour_10000,
                    100 * p.pass / NULLIF(d.enfants_ars_2024, 0) AS recours_pct
             FROM dim_departement d JOIN clubs cl USING (dep) JOIN pass_ars p USING (dep)),
     rangs AS (SELECT ind.*, PERCENT_RANK() OVER (ORDER BY clubs_pour_10000) AS r_clubs, PERCENT_RANK() OVER (ORDER BY recours_pct) AS r_recours FROM ind)
SELECT dep, nom, ROUND(clubs_pour_10000, 1) AS clubs_pour_10000, ROUND(recours_pct, 1) AS recours_pct
FROM rangs WHERE r_clubs < 0.5 AND r_recours < 0.5 ORDER BY recours_pct;

-- [q8_controle_pics] Communes où le nombre de pass dépasse les jeunes 6-17 ans (ratio > 1, règle R3)
SELECT c.code_commune, c.nom, c.dep, COUNT(*) AS pass_2024, ROUND(c.pop_6_13 + c.pop_14_17) AS jeunes_6_17,
       ROUND(COUNT(*) / (c.pop_6_13 + c.pop_14_17), 2) AS ratio
FROM fait_activation a JOIN dim_date dt ON dt.date_jour = a.date_jour AND dt.saison = '2024-2025'
JOIN dim_commune c USING (code_commune)
GROUP BY c.code_commune, c.nom, c.dep, c.pop_6_13, c.pop_14_17
HAVING ratio > 1 ORDER BY ratio DESC LIMIT 20;

-- [ml_profils] Profils du machine learning (table écrite par le notebook ML) croisés avec le schéma
SELECT m.profil, COUNT(*) AS communes, SUM(m.atypique_dbscan) AS atypiques,
       ROUND(AVG(m.pass_pour_1000), 1) AS pass_pour_1000_moyen, ROUND(AVG(m.ecart_rf), 1) AS ecart_moyen_rf
FROM ml_communes m GROUP BY m.profil ORDER BY communes DESC;
