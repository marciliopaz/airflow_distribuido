
from datetime import timedelta

import pendulum

from airflow.decorators import dag, task


API_BASE_URL = "https://fakestoreapi.com"


def fetch_and_load(resource, table_name):
    import os
    import socket
    import time

    import psycopg2
    import requests

    from psycopg2.extras import Json

    allowed_tables = {
        "calangos_users",
        "calangos_products",
        "calangos_carts",
    }

    if table_name not in allowed_tables:
        raise ValueError(f"Tabela não permitida: {table_name}")

    url = f"{API_BASE_URL}/{resource}"

    print(f"[CALANGOS] Consultando endpoint: {url}")

    response = requests.get(url, timeout=30)
    response.raise_for_status()

    records = response.json()

    if not isinstance(records, list):
        raise ValueError(
            f"Resposta inesperada da API: {resource}"
        )

    print(f"[CALANGOS] Registros recebidos: {len(records)}")
    print(f"[CALANGOS] Worker: {socket.gethostname()}")

    # Simula 20 segundos de processamento
    time.sleep(20)

    connection = psycopg2.connect(
        host=os.getenv("CALANGOS_DB_HOST"),
        port=os.getenv("CALANGOS_DB_PORT", "5432"),
        dbname=os.getenv("CALANGOS_DB_NAME"),
        user=os.getenv("CALANGOS_DB_USER"),
        password=os.getenv("CALANGOS_DB_PASSWORD"),
        connect_timeout=10,
    )

    try:
        with connection:
            with connection.cursor() as cursor:

                cursor.execute(f"""
                    CREATE TABLE IF NOT EXISTS {table_name} (
                        id BIGINT PRIMARY KEY,
                        payload JSONB NOT NULL,
                        updated_at TIMESTAMPTZ
                            NOT NULL DEFAULT NOW()
                    )
                """)

                for record in records:

                    cursor.execute(
                        f"""
                        INSERT INTO {table_name}
                            (id, payload)
                        VALUES (%s, %s)
                        ON CONFLICT (id)
                        DO UPDATE SET
                            payload = EXCLUDED.payload,
                            updated_at = NOW()
                        """,
                        (
                            int(record["id"]),
                            Json(record),
                        ),
                    )

        print(
            f"[CALANGOS] Carga concluída: "
            f"{table_name} - {len(records)} registros"
        )

    finally:
        connection.close()

    # XCom guarda somente informações pequenas
    return {
        "resource": resource,
        "table": table_name,
        "records_loaded": len(records),
    }


@dag(
    dag_id="calangos_pipeline",
    description="Pipeline de captura de dados do Calangos Marketplace",
    schedule=None,
    start_date=pendulum.datetime(
        2025, 1, 1, tz="America/Sao_Paulo"
    ),
    catchup=False,
    max_active_runs=10,
    max_active_tasks=20,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=10),
    },
    tags=["calangos", "marketplace", "celery"],
)
def calangos_pipeline():

    @task
    def extract_users():
        return fetch_and_load(
            "users",
            "calangos_users",
        )

    @task
    def extract_products():
        return fetch_and_load(
            "products",
            "calangos_products",
        )

    @task
    def extract_carts():
        return fetch_and_load(
            "carts",
            "calangos_carts",
        )

    @task
    def summarize_results(users, products, carts):

        print("[CALANGOS] Pipeline finalizado!")

        print(f"Users: {users['records_loaded']}")
        print(f"Products: {products['records_loaded']}")
        print(f"Carts: {carts['records_loaded']}")

    # As três chamadas independentes podem executar em paralelo
    users_result = extract_users()
    products_result = extract_products()
    carts_result = extract_carts()

    # A função de resumo depende das três capturas
    summarize_results(
        users_result,
        products_result,
        carts_result,
    )


calangos_pipeline()
