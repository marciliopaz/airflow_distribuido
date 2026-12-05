"""
DAG de carga: 10 tasks independentes de 20 segundos cada.

Para que serve
    Gerar mais tasks do que os workers conseguem executar de uma vez, para
    ver a FILA funcionando:
      - vagas = número de workers × concorrência de cada worker
      - se houver 10 vagas ou mais, as 10 tasks rodam juntas (≈ 20 s no total);
      - se houver menos, as que sobram esperam na fila "default" do Redis
        e o tempo total aumenta (ex.: 4 vagas → 3 "rodadas" → ≈ 60 s).

O QUE OBSERVAR
    - Grid: tasks em "running" (verde-claro) e em "queued" (cinza) ao mesmo tempo.
    - Flower → Workers: a coluna Active de cada worker.
    - Redis Commander → chave "default": as tasks que ainda esperam um worker.
    - Log de cada task: a linha "Worker:" com quem a executou.

Como na outra DAG, nada aqui fala de Celery: a distribuição é feita pelo executor.
"""

from datetime import datetime

from airflow import DAG
from airflow.decorators import task

# Estilo "with DAG(...)": tudo o que for criado dentro do bloco pertence à DAG.
# É equivalente ao decorator @dag usado em example_distributed.py.
with DAG(
    dag_id="example_distributed_celery_fixed_sleep",
    start_date=datetime(2025, 1, 1),
    schedule=None,          # só roda manualmente (botão Trigger)
    catchup=False,          # não executa datas passadas
    tags=["aula", "celery", "distribuido"],
) as dag:

    @task
    def tarefa(numero):
        """
        Mostra em qual worker rodou e espera 20 segundos (simula processamento).
        """
        # Os imports ficam DENTRO da task: assim o scheduler, que lê este
        # arquivo a cada poucos segundos, não precisa carregá-los; eles só são
        # importados no worker, na hora de executar.
        import socket
        import time
        from datetime import datetime

        # Nome do container que pegou a task (worker-1, worker-2...).
        hostname = socket.gethostname()

        print("=" * 50)
        print(f"Tarefa: {numero}")
        print(f"Worker: {hostname}")
        print(f"Início: {datetime.now()}")
        print("=" * 50)

        # Simula processamento. Tempo fixo para facilitar a conta das "rodadas".
        time.sleep(20)

        print(f"Tarefa {numero} finalizada em {hostname}")

        # O retorno fica salvo como XCom (aba XCom da task, na UI).
        return {
            "tarefa": numero,
            "worker": hostname,
        }

    # Cria 10 tasks a partir da mesma função, cada uma com um task_id próprio
    # (tarefa_1 ... tarefa_10). Não há ">>" entre elas: são independentes,
    # então todas vão para a fila ao mesmo tempo e o Celery as distribui
    # entre os workers que tiverem vaga.
    for i in range(1, 11):
        tarefa.override(task_id=f"tarefa_{i}")(i)
