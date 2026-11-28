"""
### Calango — captura do marketplace (FakeStore API)

Captura **Users**, **Products** e **Carts** da FakeStore API em paralelo e grava
no banco de dados do marketplace (Postgres `postgres-dados`, schema `marketplace`).

    preparar_banco ──┬── capturar_usuarios  ──┐
                     ├── capturar_produtos  ──┼── registrar_execucao
                     └── capturar_carrinhos ──┘

- As três capturas não dependem uma da outra: entram juntas na fila do Redis e
  o CeleryExecutor as distribui entre os workers que tiverem vaga.
- Cada captura simula um processamento de `segundos_processamento` (padrão 20 s).
  Dá para mudar no Trigger DAG w/ config ou no `conf` da API.
- A gravação é idempotente: upsert pela chave da API. Rodar de novo atualiza as
  linhas em vez de duplicar.
- Entre as tasks só passa um resumo pequeno (entidade, quantidade, worker,
  duração) por XCom; o payload da API vai direto para o banco.
"""

import logging
import socket
import time
from datetime import timedelta

import pendulum
import requests
from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.providers.postgres.hooks.postgres import PostgresHook

log = logging.getLogger(__name__)

TZ = "America/Sao_Paulo"
CONN_ID = "postgres_calango"          # vem do .env (AIRFLOW_CONN_POSTGRES_CALANGO)
API = "https://fakestoreapi.com"
SCHEMA = "marketplace"

DDL = f"""
CREATE SCHEMA IF NOT EXISTS {SCHEMA};

-- A API devolve a senha do usuário em texto puro: ela NÃO é gravada.
CREATE TABLE IF NOT EXISTS {SCHEMA}.usuarios (
    id            INTEGER PRIMARY KEY,
    username      VARCHAR(100) NOT NULL,
    email         VARCHAR(200) NOT NULL,
    nome          VARCHAR(100),
    sobrenome     VARCHAR(100),
    telefone      VARCHAR(50),
    cidade        VARCHAR(100),
    rua           VARCHAR(200),
    numero        INTEGER,
    cep           VARCHAR(20),
    latitude      NUMERIC(9,4),
    longitude     NUMERIC(9,4),
    dag_run_id    VARCHAR(250) NOT NULL,
    atualizado_em TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS {SCHEMA}.produtos (
    id              INTEGER PRIMARY KEY,
    titulo          VARCHAR(300) NOT NULL,
    preco           NUMERIC(12,2) NOT NULL,
    categoria       VARCHAR(100) NOT NULL,
    descricao       TEXT,
    imagem          VARCHAR(500),
    avaliacao_nota  NUMERIC(3,1),
    avaliacao_qtd   INTEGER,
    dag_run_id      VARCHAR(250) NOT NULL,
    atualizado_em   TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- Carrinho = venda. Sem FK para usuarios/produtos: as três capturas rodam em
-- paralelo e não há garantia de qual termina primeiro.
CREATE TABLE IF NOT EXISTS {SCHEMA}.carrinhos (
    id            INTEGER PRIMARY KEY,
    usuario_id    INTEGER     NOT NULL,
    data_compra   TIMESTAMPTZ NOT NULL,
    dag_run_id    VARCHAR(250) NOT NULL,
    atualizado_em TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS {SCHEMA}.carrinho_itens (
    carrinho_id INTEGER NOT NULL,
    produto_id  INTEGER NOT NULL,
    quantidade  INTEGER NOT NULL,
    PRIMARY KEY (carrinho_id, produto_id)
);

-- Uma linha por captura de cada execução: quantos registros, em qual worker
-- e quanto tempo levou. É a evidência de como o trabalho foi distribuído.
CREATE TABLE IF NOT EXISTS {SCHEMA}.capturas (
    dag_run_id  VARCHAR(250) NOT NULL,
    entidade    VARCHAR(20)  NOT NULL,
    registros   INTEGER      NOT NULL,
    worker      VARCHAR(100) NOT NULL,
    inicio      TIMESTAMPTZ  NOT NULL,
    fim         TIMESTAMPTZ  NOT NULL,
    PRIMARY KEY (dag_run_id, entidade)
);
"""


# --- funções de apoio (rodam dentro das tasks, no worker) ---

def _buscar(endpoint: str) -> list[dict]:
    url = f"{API}/{endpoint}"
    resposta = requests.get(url, timeout=30)
    resposta.raise_for_status()
    dados = resposta.json()
    if not isinstance(dados, list) or not dados:
        raise ValueError(f"{url} devolveu uma lista vazia ou fora do formato")
    log.info("%d registros recebidos de %s", len(dados), url)
    return dados


def _simular_processamento(segundos: int, entidade: str) -> None:
    # Representa a transformação pesada que um volume 8x maior exigiria.
    log.info("[%s] processando por %s s no worker %s", entidade, segundos, socket.gethostname())
    time.sleep(segundos)


def _gravar(entidade: str, comandos: list[tuple[str, list[tuple]]]) -> None:
    """Executa os upserts numa transação só.

    O advisory lock por entidade faz as execuções simultâneas (pico) gravarem
    uma de cada vez na mesma tabela, sem deadlock nem conflito de chave. O lock
    dura só a gravação (milissegundos); o processamento acontece antes, fora dele.
    """
    conn = PostgresHook(postgres_conn_id=CONN_ID).get_conn()
    try:
        with conn, conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (entidade,))
            for sql, linhas in comandos:
                if linhas:
                    cur.executemany(sql, linhas)
    finally:
        conn.close()


def _resumo(entidade: str, registros: int, inicio) -> dict:
    # O que vai para o XCom: poucos bytes, nada do payload da API.
    return {
        "entidade": entidade,
        "registros": registros,
        "worker": socket.gethostname(),
        "inicio": inicio.isoformat(),
        "fim": pendulum.now(TZ).isoformat(),
    }


@dag(
    dag_id="calango_captura_fakestore",
    # Todo dia às 06:00 de Brasília. O cron usa o fuso do start_date.
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 11, 1, tz=TZ),
    catchup=False,
    # O pico da Black Friday dispara várias execuções ao mesmo tempo.
    max_active_runs=10,
    max_active_tasks=30,
    params={
        "segundos_processamento": Param(
            20, type="integer", minimum=0, maximum=600,
            description="Tempo simulado de processamento de cada captura (segundos)",
        ),
    },
    default_args={
        "owner": "engenharia-dados",
        # Para falhas da API. Na evidência do autoscaler todas devem ficar na 1ª tentativa.
        "retries": 2,
        "retry_delay": timedelta(seconds=15),
        "execution_timeout": timedelta(minutes=15),
    },
    tags=["calango", "fakestore", "celery", "atividade-02"],
    doc_md=__doc__,
)
def calango_captura_fakestore():

    @task
    def preparar_banco() -> str:
        """Cria schema e tabelas se ainda não existirem (idempotente)."""
        conn = PostgresHook(postgres_conn_id=CONN_ID).get_conn()
        try:
            with conn, conn.cursor() as cur:
                # Várias execuções podem chegar aqui juntas: uma cria, as outras esperam.
                cur.execute("SELECT pg_advisory_xact_lock(hashtext('ddl'))")
                cur.execute(DDL)
        finally:
            conn.close()
        log.info("Schema %s pronto", SCHEMA)
        return SCHEMA

    @task
    def capturar_usuarios(schema: str, params=None, run_id=None) -> dict:
        inicio = pendulum.now(TZ)
        usuarios = _buscar("users")
        _simular_processamento(params["segundos_processamento"], "usuarios")

        linhas = []
        for u in sorted(usuarios, key=lambda x: x["id"]):
            nome = u.get("name") or {}
            end = u.get("address") or {}
            geo = end.get("geolocation") or {}
            linhas.append((
                u["id"], u["username"], u["email"], nome.get("firstname"), nome.get("lastname"),
                u.get("phone"), end.get("city"), end.get("street"), end.get("number"),
                end.get("zipcode"), geo.get("lat"), geo.get("long"), run_id,
            ))
        _gravar("usuarios", [(f"""
            INSERT INTO {schema}.usuarios
                (id, username, email, nome, sobrenome, telefone, cidade, rua, numero,
                 cep, latitude, longitude, dag_run_id, atualizado_em)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
            ON CONFLICT (id) DO UPDATE SET
                username = EXCLUDED.username, email = EXCLUDED.email,
                nome = EXCLUDED.nome, sobrenome = EXCLUDED.sobrenome,
                telefone = EXCLUDED.telefone, cidade = EXCLUDED.cidade,
                rua = EXCLUDED.rua, numero = EXCLUDED.numero, cep = EXCLUDED.cep,
                latitude = EXCLUDED.latitude, longitude = EXCLUDED.longitude,
                dag_run_id = EXCLUDED.dag_run_id, atualizado_em = NOW()
        """, linhas)])
        log.info("%d usuários gravados", len(linhas))
        return _resumo("usuarios", len(linhas), inicio)

    @task
    def capturar_produtos(schema: str, params=None, run_id=None) -> dict:
        inicio = pendulum.now(TZ)
        produtos = _buscar("products")
        _simular_processamento(params["segundos_processamento"], "produtos")

        linhas = []
        for p in sorted(produtos, key=lambda x: x["id"]):
            avaliacao = p.get("rating") or {}
            linhas.append((
                p["id"], p["title"], p["price"], p["category"], p.get("description"),
                p.get("image"), avaliacao.get("rate"), avaliacao.get("count"), run_id,
            ))
        _gravar("produtos", [(f"""
            INSERT INTO {schema}.produtos
                (id, titulo, preco, categoria, descricao, imagem, avaliacao_nota,
                 avaliacao_qtd, dag_run_id, atualizado_em)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
            ON CONFLICT (id) DO UPDATE SET
                titulo = EXCLUDED.titulo, preco = EXCLUDED.preco,
                categoria = EXCLUDED.categoria, descricao = EXCLUDED.descricao,
                imagem = EXCLUDED.imagem, avaliacao_nota = EXCLUDED.avaliacao_nota,
                avaliacao_qtd = EXCLUDED.avaliacao_qtd,
                dag_run_id = EXCLUDED.dag_run_id, atualizado_em = NOW()
        """, linhas)])
        log.info("%d produtos gravados", len(linhas))
        return _resumo("produtos", len(linhas), inicio)

    @task
    def capturar_carrinhos(schema: str, params=None, run_id=None) -> dict:
        inicio = pendulum.now(TZ)
        carrinhos = _buscar("carts")
        _simular_processamento(params["segundos_processamento"], "carrinhos")

        cabecalhos, itens, limpezas = [], [], []
        for c in sorted(carrinhos, key=lambda x: x["id"]):
            cabecalhos.append((c["id"], c["userId"], c["date"], run_id))
            # soma a quantidade se o mesmo produto aparecer duas vezes no carrinho
            qtd_por_produto: dict[int, int] = {}
            for item in c.get("products") or []:
                pid = item["productId"]
                qtd_por_produto[pid] = qtd_por_produto.get(pid, 0) + item["quantity"]
            itens += [(c["id"], pid, qtd) for pid, qtd in sorted(qtd_por_produto.items())]
            # produto que saiu do carrinho na API sai do banco também
            limpezas.append((c["id"], sorted(qtd_por_produto) or [0]))

        _gravar("carrinhos", [
            (f"""
                INSERT INTO {schema}.carrinhos (id, usuario_id, data_compra, dag_run_id, atualizado_em)
                VALUES (%s, %s, %s, %s, NOW())
                ON CONFLICT (id) DO UPDATE SET
                    usuario_id = EXCLUDED.usuario_id, data_compra = EXCLUDED.data_compra,
                    dag_run_id = EXCLUDED.dag_run_id, atualizado_em = NOW()
            """, cabecalhos),
            (f"""
                INSERT INTO {schema}.carrinho_itens (carrinho_id, produto_id, quantidade)
                VALUES (%s, %s, %s)
                ON CONFLICT (carrinho_id, produto_id) DO UPDATE SET quantidade = EXCLUDED.quantidade
            """, itens),
            (f"""
                DELETE FROM {schema}.carrinho_itens
                WHERE carrinho_id = %s AND produto_id <> ALL(%s)
            """, limpezas),
        ])
        log.info("%d carrinhos e %d itens gravados", len(cabecalhos), len(itens))
        return _resumo("carrinhos", len(cabecalhos), inicio)

    @task
    def registrar_execucao(schema: str, usuarios: dict, produtos: dict, carrinhos: dict,
                           run_id=None) -> dict:
        """Junta os três resumos (XCom) e registra a execução na tabela capturas."""
        resumos = [usuarios, produtos, carrinhos]
        _gravar("capturas", [(f"""
            INSERT INTO {schema}.capturas (dag_run_id, entidade, registros, worker, inicio, fim)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (dag_run_id, entidade) DO UPDATE SET
                registros = EXCLUDED.registros, worker = EXCLUDED.worker,
                inicio = EXCLUDED.inicio, fim = EXCLUDED.fim
        """, [(run_id, r["entidade"], r["registros"], r["worker"], r["inicio"], r["fim"])
              for r in resumos])])

        for r in resumos:
            log.info("%-10s %4d registros | worker %s", r["entidade"], r["registros"], r["worker"])
        workers = sorted({r["worker"] for r in resumos})
        log.info("Execução %s distribuída em %d worker(s): %s", run_id, len(workers), workers)
        return {r["entidade"]: r["registros"] for r in resumos}

    # As dependências saem das chamadas: as três capturas recebem o retorno de
    # preparar_banco e o registrar_execucao recebe o retorno das três.
    schema = preparar_banco()
    registrar_execucao(
        schema,
        usuarios=capturar_usuarios(schema),
        produtos=capturar_produtos(schema),
        carrinhos=capturar_carrinhos(schema),
    )


calango_captura_fakestore()
