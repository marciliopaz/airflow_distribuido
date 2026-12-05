"""
DAG de exemplo: execução distribuída com CeleryExecutor.

Estrutura:
    start → [task_a, task_b, task_c, task_d] → end

IDEIA CENTRAL DA AULA
    Repare que nada neste arquivo fala de Celery, Redis ou workers.
    Esta mesma DAG rodaria sem mudar uma linha com o LocalExecutor.
    Quem distribui as tasks é o EXECUTOR, configurado no docker-compose
    (AIRFLOW__CORE__EXECUTOR: CeleryExecutor), e não o código da DAG:
      1. o scheduler coloca cada task pronta na fila "default" do Redis;
      2. o primeiro worker livre pega a task e a executa;
      3. o resultado (estado e log) volta para o Postgres e para a pasta logs/.

O QUE OBSERVAR
    - No log de cada task (Grid → task → Logs): a linha "Executando no worker".
    - No log da task "end": o resumo de quais workers foram usados.
    - No Flower (http://localhost:5555), aba Tasks: as tasks e o worker de cada uma.
"""

# socket.gethostname() devolve o nome da máquina (aqui, do container) onde o
# código está rodando. No compose dos workers fixos esse nome é worker-1,
# worker-2... (campo "hostname").
import socket
import time
from datetime import datetime

# O decorator @dag transforma a função abaixo em uma DAG e o @task transforma
# uma função Python comum em uma task. É a "TaskFlow API" do Airflow.
# (As outras DAGs da pasta usam o estilo "with DAG(...)": os dois são equivalentes.)
from airflow.decorators import dag, task


@dag(
    dag_id="example_distributed_celery",      # nome que aparece na UI
    description="Demonstra distribuição de tasks entre workers Celery",
    schedule=None,                             # sem agendamento: só roda quando você clicar em Trigger
    start_date=datetime(2025, 1, 1),
    catchup=False,                             # não executa datas passadas
    tags=["aula", "celery", "distribuido"],    # filtro na lista de DAGs
)
def example_distributed():

    # -------------------------------------------------------------------------
    # start: primeira task. Só depois que ela termina as outras quatro começam.
    # -------------------------------------------------------------------------
    @task
    def start():
        hostname = socket.gethostname()
        print(f"[START] Iniciando pipeline no worker: {hostname}")
        return {"status": "started", "worker": hostname}

    # -------------------------------------------------------------------------
    # task_a ... task_d: quatro tasks independentes entre si.
    # Como uma não depende da outra, o scheduler coloca as quatro na fila ao
    # mesmo tempo, e cada uma pode ser pega por um worker diferente.
    # O sleep(3) simula um processamento, para dar tempo de vê-las rodando.
    #
    # O "return hostname" salva o nome do worker como XCom (uma pequena
    # mensagem guardada no Postgres), que a task "end" vai ler depois.
    # -------------------------------------------------------------------------
    @task
    def task_a():
        hostname = socket.gethostname()
        print(f"[TASK_A] Executando no worker: {hostname}")
        time.sleep(3)
        print(f"[TASK_A] Concluída no worker: {hostname}")
        return hostname

    @task
    def task_b():
        hostname = socket.gethostname()
        print(f"[TASK_B] Executando no worker: {hostname}")
        time.sleep(3)
        print(f"[TASK_B] Concluída no worker: {hostname}")
        return hostname

    @task
    def task_c():
        hostname = socket.gethostname()
        print(f"[TASK_C] Executando no worker: {hostname}")
        time.sleep(3)
        print(f"[TASK_C] Concluída no worker: {hostname}")
        return hostname

    @task
    def task_d():
        hostname = socket.gethostname()
        print(f"[TASK_D] Executando no worker: {hostname}")
        time.sleep(3)
        print(f"[TASK_D] Concluída no worker: {hostname}")
        return hostname

    # -------------------------------------------------------------------------
    # end: recebe a lista com os 4 hostnames (lidos dos XComs) e mostra o resumo.
    # Ela também roda em um worker qualquer: os dados chegam pelo banco,
    # não pela memória, por isso funciona mesmo em máquinas diferentes.
    # -------------------------------------------------------------------------
    @task
    def end(workers: list):
        print("[END] Pipeline concluído.")
        print("[END] Tasks executadas nos workers:")
        for letra, w in zip("ABCD", workers):
            print(f"  task_{letra.lower()} → {w}")

        unique_workers = set(workers)
        if len(unique_workers) > 1:
            print(f"[END] Distribuição confirmada: {len(unique_workers)} workers distintos usados.")
        else:
            # Cada worker aceita várias tasks ao mesmo tempo (concorrência),
            # então as 4 podem cair no mesmo worker mesmo com outros ligados.
            print("[END] As 4 tasks rodaram no mesmo worker. Veja no Flower quantos "
                  "workers estão Online e dispare a DAG de novo.")

    # -------------------------------------------------------------------------
    # Grafo de dependências
    # -------------------------------------------------------------------------
    # Chamar uma função @task não executa nada agora: só registra a task na DAG.
    inicio = start()
    a = task_a()
    b = task_b()
    c = task_c()
    d = task_d()

    # ">>" define a ordem: start precisa terminar antes das quatro tasks.
    inicio >> [a, b, c, d]

    # Passar a, b, c, d como argumento já cria a dependência sozinho:
    # end só roda depois das quatro (não precisa de ">>").
    end([a, b, c, d])


# Chamar a função cria a DAG; sem esta linha o Airflow não a encontra.
example_distributed()
