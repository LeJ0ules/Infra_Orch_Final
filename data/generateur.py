#!/usr/bin/env python3
"""Générateur de ventes fictives pour 5 magasins.

Produit 1 fichier CSV par magasin et par jour : ventes_<magasin>_<date>.csv
Colonnes : id_vente, id_magasin, id_produit, quantite, prix_unitaire, date_vente

Par défaut, il injecte un peu de "saleté" (doublons, valeurs manquantes,
quantités négatives) pour pouvoir tester le contrôle qualité du DAG.
Utiliser --propre pour générer des données sans erreur.

Exemples :
    python generateur.py --date 2026-12-01
    python generateur.py --date 2026-12-01 --lignes 20000 --propre
"""
import argparse
import csv
import random
from datetime import date, datetime, timedelta
from pathlib import Path

MAGASINS = ["M01", "M02", "M03", "M04", "M05"]

# Catalogue fictif : 30 produits avec un prix de base (P001 ... P030)
PRIX_PRODUITS = {f"P{i:03d}": round(random.Random(i).uniform(1.5, 120.0), 2) for i in range(1, 31)}

COLONNES = ["id_vente", "id_magasin", "id_produit", "quantite", "prix_unitaire", "date_vente"]


def generer_ligne(magasin: str, jour: date, numero: int, rng: random.Random) -> dict:
    produit = rng.choice(list(PRIX_PRODUITS))
    # heure de vente aléatoire dans la journée d'ouverture (8h-20h)
    horodatage = datetime.combine(jour, datetime.min.time()) + timedelta(
        seconds=rng.randint(8 * 3600, 20 * 3600)
    )
    return {
        "id_vente": f"{magasin}-{jour:%Y%m%d}-{numero:06d}",
        "id_magasin": magasin,
        "id_produit": produit,
        "quantite": rng.randint(1, 5),
        "prix_unitaire": PRIX_PRODUITS[produit],
        "date_vente": horodatage.isoformat(sep=" "),
    }


def salir(lignes: list, rng: random.Random, taux: float) -> list:
    """Injecte des erreurs dans ~taux des lignes (doublons, manquants, négatifs)."""
    n = int(len(lignes) * taux)
    for _ in range(n):
        type_erreur = rng.choice(["doublon", "manquant", "negatif"])
        i = rng.randrange(len(lignes))
        if type_erreur == "doublon":
            lignes.append(dict(lignes[i]))          # même id_vente deux fois
        elif type_erreur == "manquant":
            lignes[i]["quantite"] = ""              # valeur critique absente
        else:
            lignes[i]["quantite"] = -abs(int(lignes[i]["quantite"] or 1))  # hors plage
    return lignes


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--date", default=date.today().isoformat(), help="jour des ventes (AAAA-MM-JJ)")
    p.add_argument("--lignes", type=int, default=10000, help="lignes par magasin")
    p.add_argument("--sortie", default="output", help="dossier de sortie")
    p.add_argument("--graine", type=int, default=None, help="graine aléatoire (reproductibilité)")
    p.add_argument("--propre", action="store_true", help="aucune erreur injectée")
    p.add_argument("--taux-erreurs", type=float, default=0.01, help="proportion de lignes sales (défaut 1%%)")
    args = p.parse_args()

    jour = date.fromisoformat(args.date)
    dossier = Path(args.sortie)
    dossier.mkdir(parents=True, exist_ok=True)

    for magasin in MAGASINS:
        # graine propre à (jour, magasin) si --graine est fournie
        rng = random.Random(f"{args.graine}-{magasin}-{jour}") if args.graine is not None else random.Random()
        lignes = [generer_ligne(magasin, jour, n, rng) for n in range(1, args.lignes + 1)]
        if not args.propre:
            lignes = salir(lignes, rng, args.taux_erreurs)

        chemin = dossier / f"ventes_{magasin}_{jour.isoformat()}.csv"
        with chemin.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=COLONNES)
            writer.writeheader()
            writer.writerows(lignes)
        print(f"{chemin} : {len(lignes)} lignes")


if __name__ == "__main__":
    main()
