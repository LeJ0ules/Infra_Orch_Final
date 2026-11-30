"""DAG "ventes_quotidien" : génération -> contrôle qualité -> chargement -> agrégation.

         generer_fichiers
                |
   verifier_qualite (x5, en parallèle, un par magasin)
                |
             charger
                |
            agreger_ca
                |
        journaliser_resume
"""
from __future__ import annotations

import logging
import subprocess
import sys
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path

from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_values

from ventes_logic import analyser_fichier

log = logging.getLogger(__name__)

DATA_DIR = Path("/opt/airflow/data")
SORTIE = DATA_DIR / "output"
INCIDENTS_LOG = Path("/opt/airflow/logs/incidents.log")
NB_MAGASINS = 5


def alerte_echec(context):
    """Callback d'échec : journalise l'incident (qui, quoi, quand, pourquoi)."""
    ti = context["task_instance"]
    message = (
        f"{datetime.now().isoformat(timespec='seconds')} ECHEC "
        f"dag={ti.dag_id} tache={ti.task_id} map_index={ti.map_index} "
        f"run={context['run_id']} essai={ti.try_number} "
        f"erreur={context.get('exception')}"
    )
    log.error(message)
    try:
        with INCIDENTS_LOG.open("a", encoding="utf-8") as f:
            f.write(message + "\n")
    except OSError:
        log.exception("Impossible d'écrire dans incidents.log")


@dag(
    dag_id="ventes_quotidien",
    schedule="@daily",                       # se déclenche tout seul, chaque jour
    start_date=datetime(2026, 11, 1),
    catchup=False,                           # ne rejoue pas tous les jours manqués
    default_args={
        "retries": 2,                        # reprises en cas d'erreur technique
        "retry_delay": timedelta(minutes=1),
        "on_failure_callback": alerte_echec,
    },
    params={
        # proportion de lignes sales injectées par le générateur
        "taux_erreurs": Param(0.01, type="number", minimum=0, maximum=1),
        # au-delà de ce taux de rejet, le contrôle qualité fait échouer le DAG
        "seuil_rejet": Param(0.005, type="number", minimum=0, maximum=1),
    },
    tags=["ventes", "projet-final"],
)
def ventes_quotidien():
    @task
    def generer_fichiers(ds=None, params=None) -> list[str]:
        """Simule l'arrivée des fichiers de ventes du jour (1 CSV par magasin)."""
        SORTIE.mkdir(parents=True, exist_ok=True)
        graine = int(ds.replace("-", ""))    # même jour => mêmes données (idempotence)
        subprocess.run(
            [
                sys.executable, str(DATA_DIR / "generateur.py"),
                "--date", ds,
                "--sortie", str(SORTIE),
                "--graine", str(graine),
                "--taux-erreurs", str(params["taux_erreurs"]),
            ],
            check=True,
        )
        fichiers = sorted(str(p) for p in SORTIE.glob(f"ventes_*_{ds}.csv"))
        if len(fichiers) != NB_MAGASINS:
            raise AirflowFailException(f"{len(fichiers)} fichiers trouvés, {NB_MAGASINS} attendus")
        return fichiers

    @task
    def verifier_qualite(fichier: str, params=None) -> dict:
        """Contrôle qualité d'UN fichier. Fait échouer le DAG si trop de lignes invalides."""
        valides, rejets = analyser_fichier(fichier)
        total = len(valides) + len(rejets)
        taux = len(rejets) / total if total else 1.0
        stats = {
            "fichier": Path(fichier).name,
            "total": total,
            "rejetees": len(rejets),
            "taux_rejet": round(taux, 5),
            "motifs": dict(Counter(motif for motif, _ in rejets)),
        }
        log.info("Qualité %s", stats)
        if taux > params["seuil_rejet"]:
            # AirflowFailException : pas de nouvel essai, des données sales ne se corrigent pas seules
            raise AirflowFailException(
                f"Qualité insuffisante pour {stats['fichier']} : "
                f"{taux:.2%} de rejets (seuil {params['seuil_rejet']:.2%}) {stats['motifs']}"
            )
        return stats

    @task
    def charger(fichiers: list[str], stats: list[dict], ds=None) -> dict:
        """Insère les lignes valides dans `ventes` et les rejets dans `rejets`."""
        conn = PostgresHook(postgres_conn_id="ventes_db").get_conn()
        nb_valides = nb_rejets = 0
        try:
            with conn, conn.cursor() as cur:     # "with conn" = commit si tout va bien
                for chemin in fichiers:
                    nom = Path(chemin).name
                    valides, rejets = analyser_fichier(chemin)
                    execute_values(
                        cur,
                        "INSERT INTO ventes (id_vente, id_magasin, id_produit, quantite, "
                        "prix_unitaire, date_vente) VALUES %s ON CONFLICT (id_vente) DO NOTHING",
                        [(v["id_vente"], v["id_magasin"], v["id_produit"], v["quantite"],
                          v["prix_unitaire"], v["date_vente"]) for v in valides],
                    )
                    cur.execute("DELETE FROM rejets WHERE fichier = %s", (nom,))  # rejouable
                    if rejets:
                        execute_values(
                            cur,
                            "INSERT INTO rejets (fichier, motif, ligne_brute) VALUES %s",
                            [(nom, motif, brute) for motif, brute in rejets],
                        )
                    nb_valides += len(valides)
                    nb_rejets += len(rejets)
        finally:
            conn.close()
        return {"jour": ds, "valides": nb_valides, "rejetees": nb_rejets}

    @task
    def agreger_ca(resultat: dict) -> dict:
        """Calcule le chiffre d'affaires du jour par magasin et par produit."""
        conn = PostgresHook(postgres_conn_id="ventes_db").get_conn()
        try:
            with conn, conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO ca_journalier (jour, id_magasin, id_produit, ca, nb_lignes)
                    SELECT date_vente::date, id_magasin, id_produit,
                           SUM(quantite * prix_unitaire), COUNT(*)
                    FROM ventes
                    WHERE date_vente::date = %s
                    GROUP BY date_vente::date, id_magasin, id_produit
                    ON CONFLICT (jour, id_magasin, id_produit)
                    DO UPDATE SET ca = EXCLUDED.ca, nb_lignes = EXCLUDED.nb_lignes
                    """,
                    (resultat["jour"],),
                )
                nb_agregats = cur.rowcount
        finally:
            conn.close()
        return {**resultat, "agregats": nb_agregats}

    @task
    def journaliser_resume(resume: dict):
        log.info(
            "Run terminé pour %s : %s lignes chargées, %s rejetées, %s agrégats CA",
            resume["jour"], resume["valides"], resume["rejetees"], resume["agregats"],
        )

    fichiers = generer_fichiers()
    stats = verifier_qualite.expand(fichier=fichiers)   # 5 tâches en parallèle
    charge = charger(fichiers, stats)
    journaliser_resume(agreger_ca(charge))


ventes_quotidien()
