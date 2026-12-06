#!/usr/bin/env python3
"""
Calangos Autoscaler
Monitora tasks queued/running no banco de metadados do Airflow e ajusta
a quantidade de containers airflow-worker pelo Docker Compose.

Executar no host que controla o Docker Compose dos workers:
    python calangos_autoscaler.py
"""

import logging
import math
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import psycopg2


BASE_DIR = Path(__file__).resolve().parent
COMPOSE_FILE = BASE_DIR / "docker-compose-workers-dynamic.yaml"

MIN_WORKERS = int(os.getenv("CALANGOS_MIN_WORKERS", "1"))
MAX_WORKERS = int(os.getenv("CALANGOS_MAX_WORKERS", "5"))
WORKER_CONCURRENCY = int(os.getenv("CALANGOS_WORKER_CONCURRENCY", "1"))
POLL_INTERVAL = int(os.getenv("CALANGOS_POLL_INTERVAL", "10"))
SCALE_DOWN_WAIT = int(os.getenv("CALANGOS_SCALE_DOWN_WAIT", "60"))

DB_CONFIG = {
    "host": os.getenv("AIRFLOW_METADATA_DB_HOST", "localhost"),
    "port": int(os.getenv("AIRFLOW_METADATA_DB_PORT", "5432")),
    "dbname": os.getenv("AIRFLOW_METADATA_DB_NAME", "airflow"),
    "user": os.getenv("AIRFLOW_METADATA_DB_USER", "airflow"),
    "password": os.getenv("AIRFLOW_METADATA_DB_PASSWORD", "airflow"),
    "connect_timeout": 5,
}

logging.basicConfig(
    level=os.getenv("CALANGOS_LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("calangos-autoscaler")

running = True


def stop_handler(signum, frame):
    global running
    log.info("Sinal %s recebido. Encerrando autoscaler.", signum)
    running = False


signal.signal(signal.SIGINT, stop_handler)
signal.signal(signal.SIGTERM, stop_handler)


def validate_config():
    if MIN_WORKERS < 1:
        raise ValueError("CALANGOS_MIN_WORKERS deve ser >= 1")
    if MAX_WORKERS < MIN_WORKERS:
        raise ValueError("CALANGOS_MAX_WORKERS deve ser >= CALANGOS_MIN_WORKERS")
    if WORKER_CONCURRENCY < 1:
        raise ValueError("CALANGOS_WORKER_CONCURRENCY deve ser >= 1")
    if not COMPOSE_FILE.exists():
        raise FileNotFoundError(f"Compose não encontrado: {COMPOSE_FILE}")


def get_task_demand():
    """Retorna quantas task instances estão aguardando ou executando."""
    connection = psycopg2.connect(**DB_CONFIG)
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT
                    COUNT(*) FILTER (WHERE state = 'queued'),
                    COUNT(*) FILTER (WHERE state = 'running')
                FROM task_instance
                WHERE state IN ('queued', 'running')
                """
            )
            queued, active = cursor.fetchone()
            return int(queued or 0), int(active or 0)
    finally:
        connection.close()


def get_current_workers():
    """Conta os containers em execução do serviço airflow-worker."""
    command = [
        "docker", "compose",
        "-f", str(COMPOSE_FILE),
        "ps", "-q", "airflow-worker",
    ]
    result = subprocess.run(
        command,
        cwd=BASE_DIR,
        check=True,
        capture_output=True,
        text=True,
    )
    return len([line for line in result.stdout.splitlines() if line.strip()])


def calculate_desired_workers(queued, active):
    demand = queued + active
    required = math.ceil(demand / WORKER_CONCURRENCY)
    return max(MIN_WORKERS, min(MAX_WORKERS, required))


def scale_workers(target):
    """Ajusta réplicas. Ao reduzir, Compose envia SIGTERM e respeita stop_grace_period."""
    command = [
        "docker", "compose",
        "-f", str(COMPOSE_FILE),
        "up", "-d",
        "--no-recreate",
        "--scale", f"airflow-worker={target}",
    ]
    log.warning("Ajustando workers para %s réplica(s).", target)
    subprocess.run(command, cwd=BASE_DIR, check=True)


def main():
    validate_config()
    log.info(
        "Calangos Autoscaler iniciado | mínimo=%s | máximo=%s | concorrência por worker=%s",
        MIN_WORKERS, MAX_WORKERS, WORKER_CONCURRENCY,
    )
    log.info("Compose: %s", COMPOSE_FILE)
    log.info("Banco de metadados: %s:%s/%s",
             DB_CONFIG["host"], DB_CONFIG["port"], DB_CONFIG["dbname"])

    lower_target = None
    lower_since = None

    while running:
        try:
            queued, active = get_task_demand()
            current = get_current_workers()
            desired = calculate_desired_workers(queued, active)

            log.info(
                "Tasks queued=%s | running=%s | workers atuais=%s | workers desejados=%s",
                queued, active, current, desired,
            )

            # Crescimento imediato para absorver a fila.
            if desired > current:
                scale_workers(desired)
                lower_target = None
                lower_since = None

            # Redução somente após demanda menor permanecer estável.
            elif desired < current:
                if lower_target != desired:
                    lower_target = desired
                    lower_since = time.monotonic()
                    log.info(
                        "Demanda menor detectada. Aguardando %s segundos antes de reduzir.",
                        SCALE_DOWN_WAIT,
                    )
                elif time.monotonic() - lower_since >= SCALE_DOWN_WAIT:
                    scale_workers(desired)
                    lower_target = None
                    lower_since = None
            else:
                lower_target = None
                lower_since = None

        except (psycopg2.Error, subprocess.CalledProcessError, OSError) as exc:
            log.exception("Falha ao monitorar ou ajustar workers: %s", exc)
        except Exception:
            log.exception("Erro inesperado no autoscaler.")

        for _ in range(POLL_INTERVAL):
            if not running:
                break
            time.sleep(1)

    log.info("Calangos Autoscaler finalizado.")


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        log.error("Não foi possível iniciar o autoscaler: %s", error)
        sys.exit(1)
