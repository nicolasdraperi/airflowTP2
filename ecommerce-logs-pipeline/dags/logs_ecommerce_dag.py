import subprocess
import logging
import os
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.apache.hdfs.sensors.web_hdfs import WebHdfsSensor
from airflow.operators.python import BranchPythonOperator


# fonctions
def generer_logs_journaliers(**context):
    """
    Génère 1000 lignes de logs Apache pour la date d'exécution du DAG.
    Sauvegarde dans /tmp/access_<YYYY-MM-DD>.log.
    Retourne le chemin du fichier (stocké dans XCom).
    """

    execution_date = context["ds"]  # format YYYY-MM-DD
    fichier_sortie = f"/tmp/access_{execution_date}.log"
    script_path = "/opt/airflow/scripts/generer_logs.py"

    try:
        # 1. Appel du script
        subprocess.run(
            ["python3", script_path, execution_date, "1000", fichier_sortie],
            check=True
        )

        # 2. Vérifier que le fichier existe
        if not os.path.exists(fichier_sortie):
            raise FileNotFoundError(f"Fichier non trouvé : {fichier_sortie}")

        # 3. Logger la taille
        taille = os.path.getsize(fichier_sortie)
        logging.info(f"[OK] Fichier généré : {fichier_sortie} ({taille} bytes)")

        # 4. Retourner le chemin (XCom)
        return fichier_sortie

    except Exception as e:
        logging.error(f"[ERREUR] génération logs : {e}")
        raise

SEUIL_ERREUR_PCT = 5.0
def brancher_selon_taux_erreur(**context):
    execution_date = context["ds"]
    fichier_taux = f"/tmp/taux_erreur_{execution_date}.txt"

    with open(fichier_taux, "r") as f:
        contenu = f.read().strip()

    erreurs, total = map(int, contenu.split())
    taux_pct = (erreurs / total) * 100 if total > 0 else 0

    logging.info(f"Taux d'erreur : {taux_pct:.2f}%")

    if taux_pct > SEUIL_ERREUR_PCT:
        return "alerter_equipe_ops"
    else:
        return "archiver_rapport_ok"


def alerter_equipe_ops(**context):
    execution_date = context["ds"]
    logging.warning(
        f"[ALERTE] Taux d'erreur élevé détecté pour {execution_date}"
    )


def archiver_rapport_ok(**context):
    execution_date = context["ds"]
    logging.info(
        f"[OK] Taux d'erreur normal pour {execution_date}"
    )


# dags
with DAG(
    dag_id="logs_ecommerce_dag",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["ecommerce", "logs"],
) as dag:

    generer_logs_task = PythonOperator(
        task_id="generer_logs_journaliers",
        python_callable=generer_logs_journaliers
    )
    t_upload = BashOperator(
        task_id="uploader_vers_hdfs",
        bash_command="""
        set -e

        EXECUTION_DATE="{{ ds }}"
        FICHIER_LOCAL="/tmp/access_${EXECUTION_DATE}.log"
        FICHIER_HOST="/tmp/access_${EXECUTION_DATE}.log"
        CHEMIN_HDFS="/data/ecommerce/logs/raw/access_${EXECUTION_DATE}.log"

        echo "[INFO] Copie scheduler → host"

        docker cp $(hostname):${FICHIER_LOCAL} ${FICHIER_HOST}

        echo "[INFO] Copie host → namenode"

        docker cp ${FICHIER_HOST} namenode:${FICHIER_LOCAL}

        echo "[INFO] Upload vers HDFS"

        docker exec namenode hdfs dfs -put -f ${FICHIER_LOCAL} ${CHEMIN_HDFS}

        echo "[OK] Upload terminé"
        """
    )
    t_sensor = WebHdfsSensor(
        task_id="hdfs_file_sensor",
        filepath="/data/ecommerce/logs/raw/access_{{ ds }}.log",
        webhdfs_conn_id="hdfs_default",
        poke_interval=30,
        timeout=300,
        mode="poke"
    )
    t_analyser = BashOperator(
    task_id="analyser_logs_hdfs",
    bash_command="""
    set -e

    EXECUTION_DATE="{{ ds }}"
    CHEMIN_HDFS="/data/ecommerce/logs/raw/access_${EXECUTION_DATE}.log"
    FICHIER_LOCAL="/tmp/logs_analyse_${EXECUTION_DATE}.log"

    echo "[INFO] Lecture du fichier HDFS : ${CHEMIN_HDFS}"

    # Lire depuis HDFS
    docker exec namenode hdfs dfs -cat "${CHEMIN_HDFS}" > ${FICHIER_LOCAL}

    echo "[INFO] Analyse des logs..."

    echo "=== STATUS CODES ==="
    grep -oP '" [0-9]{3} ' ${FICHIER_LOCAL} | tr -d '"' | sort | uniq -c | sort -rn

    echo "=== TOP 5 URLS ==="
    grep -oP '"(GET|POST) [^ ]+' ${FICHIER_LOCAL} | cut -d' ' -f2 | sort | uniq -c | sort -rn | head -5

    TOTAL=$(wc -l < ${FICHIER_LOCAL})
    ERREURS=$(grep -cP '" (4|5)[0-9]{2} ' ${FICHIER_LOCAL} || echo 0)

    echo "=== TAUX ERREUR ==="
    echo "Total: ${TOTAL}, Erreurs: ${ERREURS}"

    # Sauvegarde
    echo "${ERREURS} ${TOTAL}" > /tmp/taux_erreur_${EXECUTION_DATE}.txt

    echo "[OK] Analyse terminée"
    """
    )

    t_branch = BranchPythonOperator(
        task_id="brancher_selon_taux_erreur",
        python_callable=brancher_selon_taux_erreur,
    )

    t_alerte = PythonOperator(
        task_id="alerter_equipe_ops",
        python_callable=alerter_equipe_ops,
    )

    t_archive_ok = PythonOperator(
        task_id="archiver_rapport_ok",
        python_callable=archiver_rapport_ok,
    )
    t_archiver = BashOperator(
        task_id="archiver_logs_hdfs",
        bash_command="""
        set -e

        EXECUTION_DATE="{{ ds }}"
        SOURCE="/data/ecommerce/logs/raw/access_${EXECUTION_DATE}.log"
        DESTINATION="/data/ecommerce/logs/processed/access_${EXECUTION_DATE}.log"

        echo "[INFO] Déplacement HDFS : ${SOURCE} → ${DESTINATION}"

        docker exec namenode hdfs dfs -mkdir -p /data/ecommerce/logs/processed

        docker exec namenode hdfs dfs -mv ${SOURCE} ${DESTINATION}

        echo "[OK] Fichier archivé dans processed"
        """,
        trigger_rule="none_failed_min_one_success",
    )

    generer_logs_task >> t_upload >> t_sensor >> t_analyser >> t_branch
    t_branch >> t_alerte
    t_branch >> t_archive_ok

    t_alerte >> t_archiver
    t_archive_ok >> t_archiver