"""
Autoscaler dos workers Celery do Airflow (Calango).

A cada INTERVALO segundos:

  1. Mede a DEMANDA no banco de metadados do Airflow: quantas task instances
     estão em "queued" (esperando worker) ou "running" (executando) na fila
     "default". É a mesma conta do KEDA no Helm chart oficial do Airflow.
  2. Calcula os workers necessários:
         desejado = ceil(demanda / CONCORRENCIA_WORKER), limitado a [MIN, MAX]
  3. Compara com os containers de worker que estão rodando (Docker API):
     - desejado > atual: cria os que faltam NA HORA (pico não pode esperar);
     - desejado < atual: só reduz depois de ESPERA_REDUCAO segundos seguidos
       com sobra (histerese) e respeitando COOLDOWN entre remoções. Remove um
       worker por vez, e só um que esteja OCIOSO.

Para não perder task ao reduzir (três camadas):
  a) escolhe só worker sem task ativa nem reservada (celery inspect) e sem
     task "running" no banco do Airflow;
  b) manda o worker parar de consumir a fila (cancel_consumer) e confere de
     novo que continua ocioso;
  c) para o container com "docker stop" e prazo de TEMPO_DESLIGAMENTO: o worker
     tem DUMB_INIT_SETSID=0, então o Celery faz warm shutdown e termina o que
     estiver executando antes de sair.

Para criar um worker, o autoscaler copia a configuração de um worker que já
existe (imagem, variáveis, volumes, rede, labels do compose) e cria um container
novo com o próximo número. Por isso ele nunca remove o último: MIN_WORKERS >= 1.
"""

import logging
import math
import os
import signal
import sys
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import docker
import psycopg2
import redis
from celery import Celery

# --- configuração (variáveis de ambiente do docker-compose-autoscaler.yaml) ---
MIN_WORKERS = int(os.getenv("MIN_WORKERS", "1"))
MAX_WORKERS = int(os.getenv("MAX_WORKERS", "5"))
CONCORRENCIA_WORKER = int(os.getenv("CONCORRENCIA_WORKER", "2"))
INTERVALO = int(os.getenv("INTERVALO", "10"))
ESPERA_REDUCAO = int(os.getenv("ESPERA_REDUCAO", "60"))
COOLDOWN = int(os.getenv("COOLDOWN", "20"))
TEMPO_DESLIGAMENTO = int(os.getenv("TEMPO_DESLIGAMENTO", "120"))
FILA = os.getenv("FILA", "default")
PROJETO = os.getenv("PROJETO_WORKERS", "calango-workers")
SERVICO = os.getenv("SERVICO_WORKER", "airflow-worker")
METADADOS_URL = os.getenv("METADADOS_URL", "postgresql://airflow:metadados123@calango-postgres:5432/airflow")
BROKER_URL = os.getenv("BROKER_URL", "redis://calango-redis:6379/0")
TZ = ZoneInfo(os.getenv("TZ_LOG", "America/Sao_Paulo"))

LABEL_PROJETO = "com.docker.compose.project"
LABEL_SERVICO = "com.docker.compose.service"
LABEL_NUMERO = "com.docker.compose.container-number"


class FormatoBrasilia(logging.Formatter):
    def formatTime(self, record, datefmt=None):
        return datetime.fromtimestamp(record.created, TZ).strftime("%Y-%m-%d %H:%M:%S")


handler = logging.StreamHandler(sys.stdout)
handler.setFormatter(FormatoBrasilia("%(asctime)s | %(message)s"))
log = logging.getLogger("autoscaler")
log.addHandler(handler)
log.setLevel(logging.INFO)

cliente = docker.from_env()
celery_app = Celery(broker=BROKER_URL)
fila_redis = redis.Redis.from_url(BROKER_URL)


# --- leitura do estado ---

def listar_workers() -> list:
    """Containers do serviço de worker que estão rodando, do menor para o maior número."""
    containers = cliente.containers.list(filters={
        "label": [f"{LABEL_PROJETO}={PROJETO}", f"{LABEL_SERVICO}={SERVICO}"],
        "status": "running",
    })
    return sorted(containers, key=lambda c: int(c.labels.get(LABEL_NUMERO, "0")))


def medir_demanda() -> tuple[int, int]:
    """(queued, running) da fila no banco de metadados do Airflow."""
    with psycopg2.connect(METADADOS_URL, connect_timeout=5) as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                count(*) FILTER (WHERE state = 'queued'),
                count(*) FILTER (WHERE state = 'running')
            FROM task_instance
            WHERE state IN ('queued', 'running') AND queue = %s
            """,
            (FILA,),
        )
        queued, running = cur.fetchone()
    conn.close()
    return queued, running


def tasks_running_no_banco(hostname: str) -> int:
    with psycopg2.connect(METADADOS_URL, connect_timeout=5) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM task_instance WHERE state = 'running' AND hostname = %s",
            (hostname,),
        )
        (total,) = cur.fetchone()
    conn.close()
    return total


def tamanho_fila_redis() -> int:
    try:
        return fila_redis.llen(FILA)
    except redis.RedisError:
        return -1


def ocupacao_celery(nome_celery: str) -> int | None:
    """Tasks ativas + reservadas do worker, ou None se ele não respondeu."""
    inspecao = celery_app.control.inspect(destination=[nome_celery], timeout=3)
    ativas = inspecao.active() or {}
    reservadas = inspecao.reserved() or {}
    if nome_celery not in ativas:
        return None
    return len(ativas.get(nome_celery, [])) + len(reservadas.get(nome_celery, []))


def nome_celery(container) -> str:
    return f"celery@{container.attrs['Config']['Hostname']}"


def curto(container) -> str:
    return f"{container.name} ({nome_celery(container)})"


# --- ações ---

def criar_worker(modelo, numero: int) -> None:
    """Cria e inicia um worker novo copiando a configuração do container modelo."""
    attrs = cliente.api.inspect_container(modelo.id)
    cfg, host = attrs["Config"], attrs["HostConfig"]
    nome = f"{PROJETO}-{SERVICO}-{numero}"

    labels = dict(cfg.get("Labels") or {})
    labels[LABEL_NUMERO] = str(numero)
    labels["calango.criado-por"] = "autoscaler"

    redes = attrs["NetworkSettings"]["Networks"]
    rede_principal = next(iter(redes))

    corpo = {
        "Image": cfg["Image"],
        "Cmd": cfg.get("Cmd"),
        "Entrypoint": cfg.get("Entrypoint"),
        "Env": cfg.get("Env"),
        "User": cfg.get("User"),
        "WorkingDir": cfg.get("WorkingDir"),
        "Labels": labels,
        "Healthcheck": cfg.get("Healthcheck"),
        "StopTimeout": cfg.get("StopTimeout") or TEMPO_DESLIGAMENTO,
        "ExposedPorts": cfg.get("ExposedPorts"),
        # Mesmos volumes (dags, plugins, logs), mesma política de restart e rede.
        "HostConfig": {
            "Mounts": host.get("Mounts") or [],
            "Binds": host.get("Binds"),
            "RestartPolicy": host.get("RestartPolicy"),
            "NetworkMode": rede_principal,
        },
        "NetworkingConfig": {
            "EndpointsConfig": {rede_principal: {"Aliases": [nome, SERVICO]}},
        },
    }
    resposta = cliente.api._post_json(cliente.api._url("/containers/create"), data=corpo, params={"name": nome})
    id_novo = cliente.api._result(resposta, json=True)["Id"]
    cliente.api.start(id_novo)
    log.info("    + criado %s", nome)


def proximos_numeros(quantidade: int) -> list[int]:
    todos = cliente.containers.list(all=True, filters={
        "label": [f"{LABEL_PROJETO}={PROJETO}", f"{LABEL_SERVICO}={SERVICO}"],
    })
    usados = {int(c.labels.get(LABEL_NUMERO, "0")) for c in todos}
    numeros, n = [], 1
    while len(numeros) < quantidade:
        if n not in usados:
            numeros.append(n)
        n += 1
    return numeros


def aumentar(workers: list, alvo: int) -> None:
    if not workers:
        log.error("    nenhum worker rodando para servir de modelo. Suba 1 com: "
                  "docker compose -f docker-compose-workers-dynamic.yaml up -d --scale airflow-worker=1")
        return
    for numero in proximos_numeros(alvo - len(workers)):
        criar_worker(workers[0], numero)


def reduzir_um(workers: list) -> bool:
    """Remove UM worker ocioso, começando pelo de maior número. True se removeu."""
    for container in reversed(workers):
        celery_nome = nome_celery(container)
        hostname = container.attrs["Config"]["Hostname"]

        ocupacao = ocupacao_celery(celery_nome)
        if ocupacao is None or ocupacao > 0 or tasks_running_no_banco(hostname) > 0:
            continue  # ocupado ou sem resposta: não é candidato

        # Para de consumir a fila antes de desligar e confere de novo: entre a
        # primeira checagem e o cancel_consumer ele pode ter pegado uma task.
        celery_app.control.cancel_consumer(FILA, destination=[celery_nome], reply=True, timeout=3)
        ocupacao = ocupacao_celery(celery_nome)
        if ocupacao:
            log.info("    %s pegou uma task durante o dreno; o warm shutdown espera ela terminar",
                     curto(container))

        log.info("    - drenando e parando %s (warm shutdown, prazo %ss)", curto(container), TEMPO_DESLIGAMENTO)
        container.stop(timeout=TEMPO_DESLIGAMENTO)
        container.remove()
        log.info("    - removido %s", container.name)
        return True

    log.info("    nenhum worker ocioso agora; tenta de novo no próximo ciclo")
    return False


# --- laço principal ---

def main() -> None:
    signal.signal(signal.SIGTERM, lambda *_: (log.info("autoscaler encerrado"), sys.exit(0)))
    log.info("autoscaler iniciado: projeto=%s serviço=%s min=%d max=%d concorrência=%d "
             "intervalo=%ss espera_redução=%ss cooldown=%ss",
             PROJETO, SERVICO, MIN_WORKERS, MAX_WORKERS, CONCORRENCIA_WORKER,
             INTERVALO, ESPERA_REDUCAO, COOLDOWN)

    sobra_desde = None       # desde quando há mais workers do que o necessário
    ultima_acao = 0.0
    ultimo_estado = None

    while True:
        try:
            workers = listar_workers()
            atual = len(workers)
            queued, running = medir_demanda()
            demanda = queued + running
            desejado = min(MAX_WORKERS, max(MIN_WORKERS, math.ceil(demanda / CONCORRENCIA_WORKER)))
            agora = time.monotonic()

            estado = (atual, queued, running, desejado)
            if estado != ultimo_estado or desejado != atual:
                log.info("workers=%d | tasks queued=%d running=%d (fila redis=%d) | desejado=%d",
                         atual, queued, running, tamanho_fila_redis(), desejado)
            ultimo_estado = estado

            if desejado > atual:
                sobra_desde = None
                log.info("  ESCALA PARA CIMA: %d -> %d", atual, desejado)
                aumentar(workers, desejado)
                ultima_acao = agora

            elif desejado < atual:
                sobra_desde = sobra_desde or agora
                esperando = agora - sobra_desde
                if esperando < ESPERA_REDUCAO:
                    log.info("  sobra de %d worker(s); espera %.0fs/%ss antes de reduzir",
                             atual - desejado, esperando, ESPERA_REDUCAO)
                elif agora - ultima_acao < COOLDOWN:
                    log.info("  cooldown: %.0fs desde a última ação", agora - ultima_acao)
                else:
                    log.info("  ESCALA PARA BAIXO: %d -> %d", atual, atual - 1)
                    if reduzir_um(workers):
                        ultima_acao = time.monotonic()
                        ultimo_estado = None

            else:
                sobra_desde = None

        except Exception:  # um ciclo com erro (banco reiniciando etc.) não derruba o autoscaler
            log.exception("erro no ciclo; tenta de novo em %ss", INTERVALO)

        time.sleep(INTERVALO)


if __name__ == "__main__":
    main()
