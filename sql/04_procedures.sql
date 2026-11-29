-- ============================================================
-- Pass'Sport cloud · 04 · Procédures stockées
-- Appel dans Workbench : CALL sp_indicateurs_departements('2024-2025');
-- ============================================================
USE passsport;
DROP PROCEDURE IF EXISTS sp_indicateurs_departements;
DROP PROCEDURE IF EXISTS sp_top_federations;
DROP PROCEDURE IF EXISTS sp_simuler_reforme_2025;
DROP PROCEDURE IF EXISTS sp_kri_mensuel;
DROP PROCEDURE IF EXISTS sp_controle_volumes;

DELIMITER $$
-- Q1 · Pass, taux pour 1 000 jeunes et recours ARS estimé par département, pour une saison
--      recours = pass de 6-17 ans venus par la CAF ou la MSA / enfants des foyers ARS (estimation CNAF 2024)
CREATE PROCEDURE sp_indicateurs_departements(IN p_saison VARCHAR(9))
BEGIN
  SELECT d.dep, d.nom, d.region, d.code_entite,
         COUNT(*)                                             AS activations,
         fn_pour_mille(COUNT(*), d.pop_6_13 + d.pop_14_17)    AS pour_1000_jeunes_6_17,
         ROUND(100 * SUM(b.age BETWEEN 6 AND 17 AND a.organisme IN ('CAF', 'MSA')) / NULLIF(d.enfants_ars_2024, 0), 1) AS recours_ars_pct
  FROM fait_activation a
  JOIN dim_date dt        ON dt.date_jour = a.date_jour
  JOIN dim_beneficiaire b ON b.id_beneficiaire = a.id_beneficiaire
  JOIN dim_departement d  ON d.dep = a.dep
  WHERE dt.saison = p_saison
  GROUP BY d.dep, d.nom, d.region, d.code_entite, d.pop_6_13, d.pop_14_17, d.enfants_ars_2024
  ORDER BY recours_ars_pct;
END$$

-- Q2 · Les N premières fédérations d'une saison, avec la part des filles
CREATE PROCEDURE sp_top_federations(IN p_saison VARCHAR(9), IN p_n INT)
BEGIN
  SELECT a.federation, COUNT(*) AS activations,
         ROUND(100 * AVG(b.sexe = 'F'), 1) AS part_filles_pct
  FROM fait_activation a
  JOIN dim_date dt ON dt.date_jour = a.date_jour
  JOIN dim_beneficiaire b ON b.id_beneficiaire = a.id_beneficiaire
  WHERE dt.saison = p_saison
  GROUP BY a.federation
  ORDER BY activations DESC
  LIMIT p_n;
END$$

-- Q5 · Simulation de la règle 2025 sur la saison 2024-2025 : pass retirés et coût, par entité
--      p_montant_avant = 50 €, p_montant_apres = 70 €. Résultat aussi rangé dans la table res_reforme_2025.
CREATE PROCEDURE sp_simuler_reforme_2025(IN p_montant_avant INT, IN p_montant_apres INT)
BEGIN
  DROP TABLE IF EXISTS res_reforme_2025;
  CREATE TABLE res_reforme_2025 AS
  SELECT /*+ NO_MERGE(t) */ code_entite,
         COUNT(*) AS activations,
         SUM(exclu) AS exclus,
         ROUND(100 * SUM(exclu) / COUNT(*), 1) AS part_exclus_pct,
         ROUND(COUNT(*) * p_montant_avant / 1e6, 2) AS cout_avant_meur,
         ROUND((COUNT(*) - SUM(exclu)) * p_montant_apres / 1e6, 2) AS cout_apres_meur
  -- sous-requête matérialisée (NO_MERGE) : la fonction n'est appelée qu'une fois par ligne (2 fois plus rapide)
  FROM (SELECT COALESCE(d.code_entite, 'inconnu') AS code_entite,
               fn_exclu_regle_2025(b.age, a.organisme) AS exclu
        FROM fait_activation a
        JOIN dim_date dt ON dt.date_jour = a.date_jour AND dt.saison = '2024-2025'
        JOIN dim_beneficiaire b ON b.id_beneficiaire = a.id_beneficiaire
        LEFT JOIN dim_departement d ON d.dep = a.dep) t
  GROUP BY code_entite;
  SELECT * FROM res_reforme_2025
  UNION ALL
  SELECT 'TOTAL', SUM(activations), SUM(exclus), ROUND(100 * SUM(exclus) / SUM(activations), 1), SUM(cout_avant_meur), SUM(cout_apres_meur)
  FROM res_reforme_2025;
END$$

-- Q8 · KRI mensuel d'une entité (passerelle vers le projet final) : feu tricolore recalculé par fn_feu_tricolore
CREATE PROCEDURE sp_kri_mensuel(IN p_entite VARCHAR(3))
BEGIN
  SELECT code_entite, mois, activations, alertes_r1_r4, taux_r1_r4_pct,
         fn_feu_tricolore(taux_r1_r4_pct) AS feu
  FROM pbi_q8_kri_mensuel
  WHERE code_entite = p_entite
  ORDER BY mois;
END$$

-- Contrôle : nombre de lignes de chaque table, à comparer au journal de Spark
CREATE PROCEDURE sp_controle_volumes()
BEGIN
  SELECT 'fait_activation' AS table_, COUNT(*) AS lignes FROM fait_activation
  UNION ALL SELECT 'fait_licence', COUNT(*) FROM fait_licence
  UNION ALL SELECT 'fait_club', COUNT(*) FROM fait_club
  UNION ALL SELECT 'dim_commune', COUNT(*) FROM dim_commune
  UNION ALL SELECT 'dim_departement', COUNT(*) FROM dim_departement
  UNION ALL SELECT 'dim_federation', COUNT(*) FROM dim_federation
  UNION ALL SELECT 'dim_date', COUNT(*) FROM dim_date;
END$$
DELIMITER ;
