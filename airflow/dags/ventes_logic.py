"""Logique métier de validation des ventes, volontairement séparée du DAG.

Aucune dépendance à Airflow ici : on peut tester ces fonctions avec un simple
`python` ou `pytest`, sans démarrer la plateforme.
"""
import csv

COLONNES = ["id_vente", "id_magasin", "id_produit", "quantite", "prix_unitaire", "date_vente"]


def motif_invalide(ligne: dict):
    """Retourne le motif de rejet d'une ligne, ou None si elle est valide."""
    # 1. valeurs manquantes sur les colonnes critiques
    for colonne in COLONNES:
        if ligne.get(colonne) in (None, ""):
            return f"manquant:{colonne}"
    # 2. valeurs hors plage
    try:
        quantite = int(ligne["quantite"])
    except ValueError:
        return "quantite_non_numerique"
    if quantite <= 0:
        return "quantite_hors_plage"
    try:
        prix = float(ligne["prix_unitaire"])
    except ValueError:
        return "prix_non_numerique"
    if prix <= 0:
        return "prix_hors_plage"
    return None


def analyser_fichier(chemin: str):
    """Lit un CSV de ventes et sépare les lignes valides des lignes rejetées.

    Retourne (valides, rejets) :
      - valides : liste de dict (lignes propres, sans doublon)
      - rejets  : liste de tuples (motif, ligne_brute)
    """
    valides, rejets, deja_vus = [], [], set()
    with open(chemin, newline="", encoding="utf-8") as f:
        for ligne in csv.DictReader(f):
            motif = motif_invalide(ligne)
            if motif is None:
                if ligne["id_vente"] in deja_vus:
                    motif = "doublon"
                else:
                    deja_vus.add(ligne["id_vente"])
            if motif:
                rejets.append((motif, ",".join(str(v) for v in ligne.values())))
            else:
                valides.append(ligne)
    return valides, rejets
