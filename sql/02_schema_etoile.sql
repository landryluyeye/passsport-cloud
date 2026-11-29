-- ============================================================
-- Pass'Sport cloud · 02 · Schéma en étoile
--   4 dimensions : dim_date, dim_commune (-> dim_departement), dim_federation, dim_beneficiaire
--   3 faits      : fait_activation (4,25 M, grain = un pass), fait_licence, fait_club (grain = commune x fédération x millésime)
-- ============================================================
USE passsport;
SET FOREIGN_KEY_CHECKS = 0;
DROP TABLE IF EXISTS fait_activation, fait_licence, fait_club, dim_date, dim_commune, dim_departement, dim_federation, dim_beneficiaire;
SET FOREIGN_KEY_CHECKS = 1;

CREATE TABLE dim_departement (
  dep            VARCHAR(3)  PRIMARY KEY,
  nom            VARCHAR(60),
  region         VARCHAR(40),
  code_entite    VARCHAR(3)  NOT NULL,          -- AC ou l'une des 5 DRAJES (passerelle projet final)
  pop_6_13       INT, pop_14_17 INT, pop_5_19 INT, pop_totale INT,
  enfants_ars_2024 INT                          -- enfants couverts par l'ARS (CNAF), estimation
);

CREATE TABLE dim_commune (
  code_commune   VARCHAR(5)  PRIMARY KEY,
  nom            VARCHAR(80),
  dep            VARCHAR(3)  NOT NULL,
  a_qpv          TINYINT(1)  NOT NULL DEFAULT 0, -- au moins un quartier prioritaire (liste 2024)
  pop_6_13       DECIMAL(10,1), pop_14_17 DECIMAL(10,1), pop_5_19 DECIMAL(10,1),
  FOREIGN KEY (dep) REFERENCES dim_departement(dep)
);

CREATE TABLE dim_federation (
  code_fede      VARCHAR(4)  PRIMARY KEY,       -- code INJEP
  nom            VARCHAR(120)
);

CREATE TABLE dim_beneficiaire (                  -- mini-dimension : âge x sexe (36 x 2 lignes)
  id_beneficiaire SMALLINT PRIMARY KEY,
  age            TINYINT, sexe CHAR(1), tranche VARCHAR(15)
);

CREATE TABLE dim_date (
  date_jour      DATE PRIMARY KEY,
  annee SMALLINT, mois TINYINT, nom_mois VARCHAR(10), jour_semaine TINYINT,
  saison         VARCHAR(9),                    -- saison sportive : de juin à mai
  rentree        TINYINT(1)                     -- septembre ou octobre
);

CREATE TABLE fait_activation (
  id_activation  BIGINT PRIMARY KEY,
  date_jour      DATE NOT NULL,
  id_beneficiaire SMALLINT,
  organisme      VARCHAR(12),
  code_fede      VARCHAR(4),                    -- vide pour les structures non fédérales
  federation     VARCHAR(120),                  -- nom court tel que dans le fichier Pass'Sport
  code_commune   VARCHAR(5),
  dep            VARCHAR(3),                    -- gardé dans le fait : 0,3 % des lignes n'ont pas de commune
  INDEX ix_date (date_jour), INDEX ix_commune (code_commune), INDEX ix_dep (dep), INDEX ix_fede (code_fede),
  FOREIGN KEY (date_jour) REFERENCES dim_date(date_jour),
  FOREIGN KEY (id_beneficiaire) REFERENCES dim_beneficiaire(id_beneficiaire)
);

CREATE TABLE fait_licence (
  millesime      SMALLINT, code_commune VARCHAR(5), code_fede VARCHAR(4),
  licences       INT, jeunes_5_19 INT, jeunes_f_5_19 INT, en_qpv INT,
  INDEX ix_l (millesime, code_commune), INDEX ix_lf (code_fede)
);

CREATE TABLE fait_club (
  millesime SMALLINT, code_commune VARCHAR(5), code_fede VARCHAR(4), clubs INT,
  INDEX ix_c (millesime, code_commune)
);
