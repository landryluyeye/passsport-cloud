-- ============================================================
-- Pass'Sport cloud · 03 · Fonctions stockées
-- Dans Workbench, garder les lignes DELIMITER : elles disent où finit chaque fonction.
-- ============================================================
USE passsport;
DROP FUNCTION IF EXISTS fn_saison;
DROP FUNCTION IF EXISTS fn_tranche_age;
DROP FUNCTION IF EXISTS fn_pour_mille;
DROP FUNCTION IF EXISTS fn_feu_tricolore;
DROP FUNCTION IF EXISTS fn_exclu_regle_2025;

DELIMITER $$
-- Saison sportive d'une date : de juin à mai (2024-09-15 -> « 2024-2025 »)
CREATE FUNCTION fn_saison(d DATE) RETURNS VARCHAR(9) DETERMINISTIC
BEGIN
  DECLARE a INT DEFAULT IF(MONTH(d) >= 6, YEAR(d), YEAR(d) - 1);
  RETURN CONCAT(a, '-', a + 1);
END$$

-- Tranche d'âge utilisée dans tout le projet
CREATE FUNCTION fn_tranche_age(age INT) RETURNS VARCHAR(15) DETERMINISTIC
BEGIN
  RETURN CASE WHEN age BETWEEN 6 AND 13 THEN '6-13 ans' WHEN age BETWEEN 14 AND 17 THEN '14-17 ans'
              WHEN age BETWEEN 18 AND 30 THEN '18-30 ans' ELSE 'hors 6-30 ans' END;
END$$

-- Taux pour 1 000 protégé contre la division par zéro (renvoie NULL)
CREATE FUNCTION fn_pour_mille(numerateur DECIMAL(14,2), denominateur DECIMAL(14,2)) RETURNS DECIMAL(10,1) DETERMINISTIC
BEGIN
  RETURN IF(denominateur IS NULL OR denominateur = 0, NULL, ROUND(1000 * numerateur / denominateur, 1));
END$$

-- Feu tricolore du KRI mensuel (seuils du projet final : 0,5 % et 1 % d'anomalies)
CREATE FUNCTION fn_feu_tricolore(taux_pct DECIMAL(6,3)) RETURNS VARCHAR(6) DETERMINISTIC
BEGIN
  RETURN CASE WHEN taux_pct IS NULL THEN 'gris' WHEN taux_pct < 0.5 THEN 'vert' WHEN taux_pct < 1 THEN 'orange' ELSE 'rouge' END;
END$$

-- Règle 2025-2026 : l'ARS ne donne plus droit au pass qu'à partir de 14 ans.
-- Un pass 2024-2025 aurait disparu s'il concerne un 6-13 ans venu par la CAF ou la MSA (allocataires ARS).
CREATE FUNCTION fn_exclu_regle_2025(age INT, organisme VARCHAR(12)) RETURNS TINYINT DETERMINISTIC
BEGIN
  RETURN (age BETWEEN 6 AND 13) AND organisme IN ('CAF', 'MSA');
END$$
DELIMITER ;
