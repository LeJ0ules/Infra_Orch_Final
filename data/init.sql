-- Schéma initial de la base "ventes".
-- Exécuté automatiquement au premier démarrage de PostgreSQL
-- (fichier monté dans /docker-entrypoint-initdb.d/).

-- Tables de référence -------------------------------------------------
CREATE TABLE IF NOT EXISTS magasins (
    id_magasin  VARCHAR(10) PRIMARY KEY,
    nom         VARCHAR(100) NOT NULL
);

CREATE TABLE IF NOT EXISTS produits (
    id_produit  VARCHAR(10) PRIMARY KEY,
    prix_base   NUMERIC(10,2) NOT NULL CHECK (prix_base > 0)
);

-- Données nettoyées (celles qui ont passé le contrôle qualité) --------
CREATE TABLE IF NOT EXISTS ventes (
    id_vente       VARCHAR(30) PRIMARY KEY,           -- la clé primaire empêche les doublons
    id_magasin     VARCHAR(10) NOT NULL REFERENCES magasins(id_magasin),
    id_produit     VARCHAR(10) NOT NULL REFERENCES produits(id_produit),
    quantite       INTEGER NOT NULL CHECK (quantite > 0),
    prix_unitaire  NUMERIC(10,2) NOT NULL CHECK (prix_unitaire > 0),
    date_vente     TIMESTAMP NOT NULL
);

-- Résultat de l'agrégation : chiffre d'affaires par jour, magasin et produit
CREATE TABLE IF NOT EXISTS ca_journalier (
    jour        DATE NOT NULL,
    id_magasin  VARCHAR(10) NOT NULL REFERENCES magasins(id_magasin),
    id_produit  VARCHAR(10) NOT NULL REFERENCES produits(id_produit),
    ca          NUMERIC(14,2) NOT NULL,
    nb_lignes   INTEGER NOT NULL,
    PRIMARY KEY (jour, id_magasin, id_produit)
);

-- Lignes rejetées par le contrôle qualité (traçabilité) ---------------
CREATE TABLE IF NOT EXISTS rejets (
    id_rejet     SERIAL PRIMARY KEY,
    fichier      VARCHAR(200) NOT NULL,
    motif        VARCHAR(100) NOT NULL,
    ligne_brute  TEXT,
    date_rejet   TIMESTAMP NOT NULL DEFAULT now()
);

-- Données de référence ------------------------------------------------
INSERT INTO magasins (id_magasin, nom) VALUES
    ('M01', 'Paris Rivoli'),
    ('M02', 'Lyon Part-Dieu'),
    ('M03', 'Marseille Vieux-Port'),
    ('M04', 'Lille Centre'),
    ('M05', 'Bordeaux Chartrons')
ON CONFLICT DO NOTHING;

INSERT INTO produits (id_produit, prix_base) VALUES
    ('P001', 17.42),
    ('P002', 114.79),
    ('P003', 29.7),
    ('P004', 29.47),
    ('P005', 75.31),
    ('P006', 95.51),
    ('P007', 39.87),
    ('P008', 28.36),
    ('P009', 56.37),
    ('P010', 69.21),
    ('P011', 55.11),
    ('P012', 57.74),
    ('P013', 32.19),
    ('P014', 14.16),
    ('P015', 115.88),
    ('P016', 44.34),
    ('P017', 63.36),
    ('P018', 22.98),
    ('P019', 81.74),
    ('P020', 108.82),
    ('P021', 21.05),
    ('P022', 115.05),
    ('P023', 111.1),
    ('P024', 85.91),
    ('P025', 46.17),
    ('P026', 90.05),
    ('P027', 78.35),
    ('P028', 14.89),
    ('P029', 66.45),
    ('P030', 65.38)
ON CONFLICT DO NOTHING;

-- NOTE : volontairement AUCUN index sur ventes(date_vente, id_magasin) pour
-- l'instant. On l'ajoutera en phase 7 pour mesurer le gain avant/après.
