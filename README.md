# Calango - Airflow distribuído com escala automática de workers

Atividade 02 de Orquestração de Workflows (pós em Engenharia de IA e MLOps, PUC Minas).

## Contexto

A Calango Investimentos comprou 70% de um marketplace. O MVP da Atividade 01 capturava produtos por endpoint numa esteira medalhão e funcionava para um MVP, mas não escala. Na primeira Black Friday o volume foi 8 vezes o normal entre 20h e 23h: com 2 workers fixos, as tasks esperaram mais de uma hora na fila. Deixar 5 workers ligados o dia todo resolve o pico, mas fica caro no resto do dia.

Este projeto:

1. captura **Users**, **Products** e **Carts** da [FakeStore API](https://fakestoreapi.com/docs) em paralelo e grava num **banco de dados** (Postgres);
2. roda num Airflow distribuído com **CeleryExecutor**, primeiro com 3 workers fixos e depois com workers dinâmicos (`--scale`);
3. tem um **autoscaler** que ajusta sozinho a quantidade de workers entre 1 e 5 conforme a fila, sem perder task em execução.

## Arquitetura

```mermaid
flowchart LR
    API[(FakeStore API)]

    subgraph M1["Máquina 1: airflow-scheduler/"]
        WS[webserver :8080]
        SC[scheduler]
        TR[triggerer]
        FL[flower :5555]
        PGM[(postgres<br/>metadados)]
        RD[(redis<br/>fila default)]
        PGD[(postgres-dados<br/>schema marketplace)]
    end

    subgraph M2["Máquina 2: airflow-workers/"]
        W1[worker 1]
        W2[worker ...]
        W5[worker 5]
    end

    AS["autoscaler/<br/>(1 a 5 workers)"]

    SC -- publica tasks --> RD
    RD -- worker pega --> W1 & W2 & W5
    W1 & W2 & W5 -- estado --> PGM
    W1 & W2 & W5 -- dados --> PGD
    W1 & W2 & W5 -- HTTP --> API
    WS --> PGM
    FL --> RD
    AS -- lê queued + running --> PGM
    AS -- drena workers --> RD
    AS -- cria / remove containers<br/>Docker API --> M2
```

São três projetos Docker Compose, como no laboratório do Encontro 04, ligados pela rede `calango-scheduler_calango-net`:

| Pasta | Projeto Compose | O que sobe |
|---|---|---|
| `airflow-scheduler/` | `calango-scheduler` | Postgres de metadados, Postgres de dados, Redis, init, webserver, scheduler, triggerer e Flower. Nenhuma task roda aqui. |
| `airflow-workers/` | `calango-workers` | Os workers Celery. `docker-compose-workers.yaml` tem 3 fixos; `docker-compose-workers-dynamic.yaml` tem um serviço só, replicado com `--scale`. |
| `autoscaler/` | `calango-autoscaler` | Um container Python que mede a fila e cria ou remove workers pela Docker API. |

Os dois bancos ficam separados de propósito: `postgres` guarda os metadados do Airflow (DAGs, runs, estado das tasks) e `postgres-dados` guarda os dados do marketplace. Nenhum dos dois, nem o Redis, é exposto no host: só o webserver (8080) e o Flower (5555) têm porta publicada. Os logs das tasks ficam no volume `calango-airflow-logs`, que a Máquina 1 cria e os workers usam.

## A DAG `calango_captura_fakestore`

```
preparar_banco ──┬── capturar_usuarios  ──┐
                 ├── capturar_produtos  ──┼── registrar_execucao
                 └── capturar_carrinhos ──┘
```

- **TaskFlow API:** `@dag` e `@task`. As dependências saem das chamadas: as três capturas recebem o retorno de `preparar_banco()` e `registrar_execucao(...)` recebe o retorno das três. Não há `>>` no código.
- **Paralelismo:** as três capturas não dependem uma da outra, então entram juntas na fila e o Celery as manda para workers diferentes.
- **XCom só com dados pequenos:** cada captura grava o payload direto no banco e devolve só um resumo (`entidade`, `registros`, `worker`, `inicio`, `fim`).
- **Agendamento:** todo dia às 06:00 de Brasília, `start_date=pendulum.datetime(2026, 11, 1, tz="America/Sao_Paulo")`, `catchup=False`. `max_active_runs=10` deixa o pico rodar várias execuções ao mesmo tempo.
- **Processamento simulado:** cada captura espera `segundos_processamento` (Param, padrão 20 s) entre buscar e gravar. Muda no *Trigger DAG w/ config* ou no `conf` da API.
- **Banco (`postgres-dados`, schema `marketplace`):** `usuarios`, `produtos`, `carrinhos`, `carrinho_itens` e `capturas` (uma linha por captura de cada execução, com o worker que a executou). `preparar_banco` cria tudo com `IF NOT EXISTS`.
- **Gravação idempotente:** upsert pela chave da API (`ON CONFLICT ... DO UPDATE`). Rodar de novo atualiza as linhas em vez de duplicar. Como no pico várias execuções gravam nas mesmas tabelas ao mesmo tempo, cada gravação pega um `pg_advisory_xact_lock` por entidade: as transações entram uma de cada vez, sem deadlock. O lock dura só a gravação; os 20 s de processamento ficam fora dele.
- A senha que a API devolve em `/users` não é gravada.

## Como rodar

Precisa de Docker Desktop (ou Docker Engine) com Compose v2, uns 4 GB de memória livres para o Docker e as portas 8080 e 5555 livres. Os comandos abaixo valem para PowerShell e para bash. Login da UI: `airflow` / `airflow`.

### Máquina 1

```bash
cd airflow-scheduler
docker compose -f docker-compose-scheduler.yaml up -d
docker compose -f docker-compose-scheduler.yaml ps -a
```

Espere todos ficarem `healthy` (o `calango-init` termina com `Exited (0)`, é o esperado). Airflow em http://localhost:8080 e Flower em http://localhost:5555.

### Etapa 1 - 3 workers fixos

```bash
cd ../airflow-workers
docker compose -f docker-compose-workers.yaml up -d
docker compose -f docker-compose-workers.yaml ps
```

No Flower aparecem `celery@worker-1`, `celery@worker-2` e `celery@worker-3`. Na UI do Airflow, ligue a DAG `calango_captura_fakestore` e clique em *Trigger DAG*. Ao ligar, o Airflow também cria a execução agendada mais recente (`scheduled__...`), por causa do `catchup=False`.

Para ver o resultado nos bancos (da raiz do repositório, no Git Bash ou Linux):

```bash
./scripts/conferir.sh
```

O script mostra o estado de cada execução, quantos registros há em cada tabela e em qual worker rodou cada captura. As consultas também podem ser feitas à mão:

```bash
docker exec -it calango-postgres-dados psql -U calango -d calango -c "SELECT entidade, registros, worker FROM marketplace.capturas ORDER BY fim DESC LIMIT 6;"
```

### Etapa 2 - interromper e destruir os workers

```bash
docker compose -f docker-compose-workers.yaml stop
docker compose -f docker-compose-workers.yaml down
docker compose -f docker-compose-workers.yaml ps -a
```

`stop` interrompe os containers e `down` os remove. A Máquina 1 continua de pé, e no Flower os 3 workers passam a `Offline`.

### Etapa 3 - workers dinâmicos, subindo com 5

```bash
docker compose -f docker-compose-workers-dynamic.yaml up -d --scale airflow-worker=5
docker compose -f docker-compose-workers-dynamic.yaml ps
```

Um serviço só (`airflow-worker`) com 5 cópias: `calango-workers-airflow-worker-1` a `-5`. No Flower cada um aparece com o ID do container (`celery@3f2a9c1b7d4e`).

### Etapa 4 - reduzir para 2 sem derrubar os serviços

```bash
docker compose -f docker-compose-workers-dynamic.yaml up -d --no-recreate --scale airflow-worker=2
docker compose -f docker-compose-workers-dynamic.yaml ps
```

O Compose remove só os workers 3, 4 e 5; os workers 1 e 2, a Máquina 1 e as execuções em andamento continuam. Dá para reduzir até no meio de uma execução: o worker removido termina as tasks que já pegou antes de sair (ver [Desligamento gracioso](#desligamento-gracioso)).

### Etapa 5 - escala automática

Com os workers dinâmicos rodando (o autoscaler precisa de pelo menos um como modelo):

```bash
cd ../autoscaler
docker compose -f docker-compose-autoscaler.yaml up -d --build
docker compose -f docker-compose-autoscaler.yaml logs -f
```

Sem demanda, o autoscaler espera 60 s e reduz de 2 para 1. Para simular o pico, dispare 5 execuções ao mesmo tempo (outro terminal, na raiz do repositório):

```bash
./scripts/disparar_pico.sh           # Git Bash, Linux ou macOS
.\scripts\disparar_pico.ps1          # PowerShell
```

Os dois scripts aceitam a quantidade de execuções e os segundos de processamento (`./scripts/disparar_pico.sh 8 30`, `.\scripts\disparar_pico.ps1 -Quantidade 8 -Segundos 30`). Eles despausam a DAG e mandam todas as requisições para a API REST do Airflow (`POST /api/v1/dags/{dag_id}/dagRuns`) antes de esperar a primeira resposta.

No log do autoscaler aparece a capacidade subindo até 5 no pico e, depois que a fila esvazia, descendo um worker por vez até 1. Exemplo real de um teste com 5 execuções de 20 s:

```
13:24:30  (disparo das 5 execuções)
13:24:31 | workers=1 | tasks queued=5 running=0 (fila redis=3) | desejado=3
13:24:31 |   ESCALA PARA CIMA: 1 -> 3
13:24:42 | workers=3 | tasks queued=13 running=2 (fila redis=13) | desejado=5
13:24:42 |   ESCALA PARA CIMA: 3 -> 5
13:25:13 | workers=5 | tasks queued=3 running=10 (fila redis=3) | desejado=5
13:25:44 | workers=5 | tasks queued=0 running=0 (fila redis=0) | desejado=1
13:26:24 |   ESCALA PARA BAIXO: 5 -> 4
13:26:24 |     - drenando e parando calango-workers-airflow-worker-5 (celery@26c2d30bd93f) (warm shutdown, prazo 120s)
13:26:47 |   ESCALA PARA BAIXO: 4 -> 3
13:27:09 |   ESCALA PARA BAIXO: 3 -> 2
13:27:32 |   ESCALA PARA BAIXO: 2 -> 1
```

As 5 execuções terminaram em `success`, todas as tasks na primeira tentativa (`./scripts/conferir.sh` mostra a coluna `maior_tentativa`).

### Encerrar

A ordem importa: a rede e o volume de logs são da Máquina 1.

```bash
cd autoscaler        && docker compose -f docker-compose-autoscaler.yaml down
cd ../airflow-workers && docker compose -f docker-compose-workers-dynamic.yaml down
cd ../airflow-scheduler && docker compose -f docker-compose-scheduler.yaml down
```

Sem `-v`, os bancos continuam nos volumes para a próxima vez. `down -v` na Máquina 1 apaga tudo.

## Como o autoscaler funciona

O código está em `autoscaler/autoscaler.py`. A cada 10 segundos ele faz três coisas.

**1. Mede a demanda.** Conta no banco de metadados do Airflow as task instances da fila `default` em `queued` (já enviadas ao Celery, esperando vaga) e em `running` (executando):

```sql
SELECT count(*) FILTER (WHERE state = 'queued'),
       count(*) FILTER (WHERE state = 'running')
FROM task_instance
WHERE state IN ('queued', 'running') AND queue = 'default';
```

É a mesma informação que o KEDA usa no Helm chart oficial do Airflow. Contar só o tamanho da lista no Redis não basta: ela mostra quem espera, mas não quem está executando. Um autoscaler que olhasse só o Redis veria a fila vazia no meio do processamento e removeria workers ocupados. O tamanho da lista no Redis aparece no log só como informação.

**2. Calcula quantos workers precisa.**

```
desejado = ceil((queued + running) / CONCORRENCIA_WORKER), limitado entre 1 e 5
```

Com `CONCORRENCIA_WORKER=2` (igual ao `AIRFLOW__CELERY__WORKER_CONCURRENCY` dos workers), 15 tasks pedem 8 workers, que viram 5 pelo teto da diretoria.

**3. Ajusta.** Compara com a quantidade de containers de worker rodando (filtrados pelos labels `com.docker.compose.project=calango-workers` e `com.docker.compose.service=airflow-worker`).

- **Quando aumenta:** assim que `desejado > atual`, cria todos os que faltam de uma vez. No pico, esperar custa caro: um worker novo leva uns 30 s para ficar pronto. Como a conta é absoluta (quantos workers a demanda pede) e não incremental, ele não passa do necessário mesmo criando vários de uma vez.
- **Quando diminui:** só depois de `ESPERA_REDUCAO=60` s seguidos com `desejado < atual` (histerese), e com pelo menos `COOLDOWN=20` s entre duas remoções. Remove **um worker por vez** e só um que esteja ocioso. A espera evita o vai e vem: entre uma onda de tasks e a próxima a fila zera por alguns segundos, e sem a espera o autoscaler removeria um worker para recriar logo depois.
- **Mínimo de 1:** sempre fica pelo menos um worker. Ele também serve de modelo: para criar um worker novo, o autoscaler copia a configuração de um que já existe (imagem, variáveis, volumes, rede, labels do Compose) e cria o container com o próximo número. Assim o worker criado pelo autoscaler é igual ao do `docker-compose-workers-dynamic.yaml` e aparece no `docker compose ps`.

### Desligamento gracioso

Remover um worker no meio de uma task faz a task falhar com `Task received SIGTERM signal` (Passo 8 do laboratório). O projeto evita isso em três camadas:

1. **Escolhe só worker ocioso.** Antes de remover, pergunta ao próprio worker pelo Celery (`inspect active` e `inspect reserved`) se ele tem task executando ou reservada, e confere no banco do Airflow se há task `running` com aquele `hostname`. Se todos estiverem ocupados, não remove nada e tenta no próximo ciclo.
2. **Drena antes de parar.** Manda `cancel_consumer("default")` para o worker escolhido, que para de pegar tasks novas, e confere de novo se ele continua ocioso.
3. **Warm shutdown.** Os workers rodam com `DUMB_INIT_SETSID: "0"`. Sem isso, o `dumb-init` (PID 1 da imagem do Airflow) repassa o SIGTERM do `docker stop` para todos os processos do container, inclusive para as tasks. Com `0`, só o processo principal do Celery recebe o sinal e faz o *warm shutdown*: para de consumir a fila e espera as tasks atuais terminarem. O `stop_grace_period: 2m` (e o `TEMPO_DESLIGAMENTO=120` do autoscaler) dá tempo de sobra para uma task de 20 s antes do SIGKILL.

A terceira camada é a que protege também a redução manual da etapa 4. Teste feito: com 5 workers e 15 tasks rodando, `up -d --no-recreate --scale airflow-worker=2` levou 17 s (o tempo de as tasks dos workers removidos terminarem) e as 5 execuções terminaram em `success`, sem nenhuma segunda tentativa.

### Parâmetros

Todos ficam em `autoscaler/docker-compose-autoscaler.yaml`:

| Variável | Padrão | O que é |
|---|---|---|
| `MIN_WORKERS` / `MAX_WORKERS` | 1 / 5 | Limites da diretoria |
| `CONCORRENCIA_WORKER` | 2 | Tasks por worker (igual ao dos workers) |
| `INTERVALO` | 10 | Segundos entre duas medições |
| `ESPERA_REDUCAO` | 60 | Segundos seguidos com sobra antes de reduzir |
| `COOLDOWN` | 20 | Segundos mínimos entre duas ações |
| `TEMPO_DESLIGAMENTO` | 120 | Prazo do warm shutdown no `docker stop` |

### Alternativas consideradas

| Alternativa | Por que não foi a escolhida aqui |
|---|---|
| `celery worker --autoscale=max,min` | Escala **processos** dentro de um worker que já existe, não workers. Não cria máquina nem container, então não tira capacidade de outro lugar nem economiza quando a demanda cai: o container fica ligado do mesmo jeito. Serve para ajustar a concorrência, não a quantidade de workers. |
| **KEDA** no Kubernetes | É o que o Helm chart oficial do Airflow usa: um `ScaledObject` com a mesma consulta de `queued + running` e escala o Deployment dos workers, inclusive para zero. Seria a escolha em produção num cluster Kubernetes. Aqui o ambiente é Docker Compose, sem cluster. O autoscaler deste projeto reproduz a mesma lógica. |
| **HPA por CPU** (Kubernetes) | CPU não mede fila. Tasks de captura passam a maior parte do tempo esperando rede (aqui, o `sleep` que simula o processamento), com CPU baixa: o HPA não veria o pico enquanto as tasks esperam na fila. Também não sabe quais pods estão ocupados na hora de reduzir. |
| Script no host com `docker compose --scale` (cron ou laço) | Simples, mas na redução o Compose escolhe sozinho quais containers remover (os de número maior), ocupados ou não. Depende do warm shutdown para não perder task, sem a camada de escolher o ocioso. E precisa rodar fora dos containers, no sistema do host. |
| Olhar só o tamanho da fila no Redis | Mostra quem espera, não quem executa: com 10 tasks rodando e fila vazia, mandaria reduzir. |
| Serviço gerenciado (Amazon MWAA, Cloud Composer, Astronomer) | Já escalam os workers por fila, mas exigem nuvem paga e tiram de vista a parte que a atividade pede para implementar. |

## Resultados medidos

Máquina de teste: 4 CPUs, 6 GB de memória para o Docker. Pico: 5 execuções disparadas juntas, 20 s por captura (15 capturas + 10 tasks curtas).

| Cenário | Workers | Resultado |
|---|---|---|
| Etapa 1 | 3 fixos | execução em ~28 s, as 3 capturas em workers diferentes |
| Etapa 4 | 5 → 2 no meio do pico | 5 execuções `success`, nenhuma task repetida |
| Sem autoscaler (linha de base) | 1 fixo | pico de 5 execuções terminou em 174 s: as capturas esperaram na fila, 2 por vez |
| Etapa 5 | autoscaler 1 → 3 → 5 → 1 | o mesmo pico terminou em 67 s; subiu para 5 em 12 s; voltou a 1 cerca de 2 min depois do fim |
| Etapa 5, task longa | autoscaler | pico + 1 execução com 150 s por captura: removeu só os workers ociosos e manteve os 2 que rodavam as tasks longas até elas terminarem. 6 execuções `success` na 1ª tentativa |

Com 5 workers o ambiente usou cerca de 3,8 GB de memória (cada worker ~400 MB).

## Onde está cada requisito

| Requisito | Onde |
|---|---|
| Capturar Users, Products e Carts em paralelo | `capturar_usuarios`, `capturar_produtos`, `capturar_carrinhos` em `airflow-scheduler/dags/calango_captura_fakestore.py` |
| Gravar em banco de dados | `postgres-dados`, schema `marketplace`, upsert idempotente |
| TaskFlow, dependências pela chamada das funções | fim da DAG: `registrar_execucao(schema, usuarios=capturar_usuarios(schema), ...)` |
| XCom automático via `return`, só dados pequenos | `_resumo()` devolve 5 campos; o payload vai direto ao banco |
| `pendulum`, `America/Sao_Paulo`, `start_date`, `catchup=False` | decorador `@dag` |
| CeleryExecutor com 3 workers fixos | `airflow-workers/docker-compose-workers.yaml` |
| Workers dinâmicos, 5 e depois 2 | `airflow-workers/docker-compose-workers-dynamic.yaml` + `--scale` |
| Escala automática entre 1 e 5 sem perder task | `autoscaler/` + `DUMB_INIT_SETSID` e `stop_grace_period` nos workers |
| Simular o pico com 5+ execuções | `scripts/disparar_pico.sh` e `scripts/disparar_pico.ps1` |
| ~20 s de processamento por captura | Param `segundos_processamento` |

## Limitações

- O autoscaler monta o `/var/run/docker.sock`, o que dá a ele controle total do Docker do host. Para um laboratório numa máquina só é aceitável; em produção a escala ficaria com o orquestrador (KEDA, ECS, Nomad), sem esse acesso.
- Com o autoscaler ligado, não rode `up --scale` à mão: os dois brigariam pela quantidade de workers. Para voltar ao controle manual, derrube o autoscaler antes.
- Ele só cria worker a partir de outro que já existe. Se alguém remover todos à mão, é preciso subir 1 com `--scale airflow-worker=1`.
- Um worker novo leva uns 30 s para ficar pronto. Picos mais curtos que isso não se beneficiam da escala.
- O Flower guarda os workers removidos como `Offline` até ser reiniciado.
- As chaves e senhas estão versionadas nos `.env` para o projeto subir com um comando só. Em produção seriam geradas por ambiente e guardadas fora do repositório.
