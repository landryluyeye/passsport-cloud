-- ============================================================
-- Pass'Sport cloud · 01 · Base et utilisateur (MySQL 8.4, à lancer en root dans Workbench)
-- ============================================================
CREATE DATABASE IF NOT EXISTS passsport CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;
-- Utilisateur dédié au projet (évite de travailler en root au quotidien)
CREATE USER IF NOT EXISTS 'passsport'@'localhost' IDENTIFIED BY 'ChangeMoi_2026!';
GRANT ALL PRIVILEGES ON passsport.* TO 'passsport'@'localhost';
-- LOAD DATA LOCAL INFILE (chargement rapide des 4,25 M de lignes) doit être autorisé côté serveur
SET PERSIST local_infile = 1;   -- PERSIST : le réglage survit au redémarrage du service
-- Autorise la création de fonctions quand la journalisation binaire est active (réglage par défaut de MySQL 8)
SET PERSIST log_bin_trust_function_creators = 1;
