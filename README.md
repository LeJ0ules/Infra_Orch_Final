# Infra_Orch_Final

## Le cas d'usage, en clair

| Élément | Choix |
|---|---|
| Source | 1 fichier CSV par magasin et par jour : `ventes_<magasin>_<date>.csv` |
| Colonnes | `id_vente, id_magasin, id_produit, quantite, prix_unitaire, date_vente` |
| Catalogue | ~30 produits fictifs |
| Traitement | nettoyage → contrôle qualité → agrégation (CA par magasin et par produit) |
| Stockage | PostgreSQL (tables brutes + table agrégée) |
| Exposition | petite API de consultation (ex. `GET /ca/{magasin}`) |

Le générateur injectera volontairement un peu de « saleté » (quelques doublons, valeurs manquantes, quantités négatives). Sans ça, ton contrôle qualité ne servirait à rien et tu ne pourrais pas démontrer qu'il fait échouer le DAG.

## L'architecture (le schéma à mettre dans le rapport)

```
 data/generateur.py → CSV
                        │
              ┌─────────▼──────────┐
              │ Airflow (DAG)      │── métriques ──┐
              └─────────┬──────────┘               │
                        │                          ▼
              ┌─────────▼──────────┐        ┌────────────┐      ┌─────────┐
              │ PostgreSQL         │        │ Prometheus │─────▶│ Grafana │
              └─────────▲──────────┘        └─────▲──────┘      └─────────┘
                        │                         │
              ┌─────────┴──────────┐              │
              │ API de consultation│── /metrics ──┘
              └────────────────────┘
```