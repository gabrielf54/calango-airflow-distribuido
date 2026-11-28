# Roteiro de execução e prints

Passo a passo para gerar as evidências do relatório, na ordem do "Modo de Entrega" do enunciado. Cada print tem um código (`P01`, `P02`...) que é o mesmo do marcador `[PRINT: ...]` no rascunho do relatório.

Tempo total: uns 25 minutos, sem contar o download das imagens na primeira vez.

## Antes de começar

- [ ] Docker Desktop aberto, com uns 4 GB de memória livres.
- [ ] Portas 8080 e 5555 livres (nenhum outro Airflow rodando).
- [ ] Dois terminais PowerShell abertos na raiz do repositório (`calango-airflow-distribuido/`). Vou chamar de **T1** e **T2**.
- [ ] Se o PowerShell recusar rodar os scripts `.ps1` ("execução de scripts foi desabilitada"), libere só para aquele terminal: `Set-ExecutionPolicy -Scope Process Bypass`.
- [ ] Para começar do zero (opcional, apaga execuções e dados antigos): `cd airflow-scheduler; docker compose -f docker-compose-scheduler.yaml down -v; cd ..`

Abas do navegador que vão ser usadas:

- Airflow: http://localhost:8080 (`airflow` / `airflow`)
- Flower: http://localhost:5555/workers

Dica: no Airflow, a DAG `calango_captura_fakestore` → coluna da execução no **Grid** → aba **Graph**. Para o print do Graph, espere todas as caixas ficarem com borda verde.

---

## 1. Subida de cada serviço, separada

### Máquina 1 (nó central)

T1:

```powershell
cd airflow-scheduler
docker compose -f docker-compose-scheduler.yaml up -d
docker compose -f docker-compose-scheduler.yaml ps -a
```

Rode o `ps -a` de novo até tudo ficar `healthy` (1 a 2 minutos). O `calango-init` fica `Exited (0)`: é o esperado.

- [ ] **P01** — terminal com a saída do `up -d` e do `ps -a` da Máquina 1, todos `healthy`.
- [ ] **P02** — Flower em http://localhost:5555/workers com a tabela de workers **vazia** (o scheduler sozinho não executa nada).

### Etapa 1: 3 workers fixos

T1:

```powershell
cd ..\airflow-workers
docker compose -f docker-compose-workers.yaml up -d
docker compose -f docker-compose-workers.yaml ps
```

Espere uns 40 s, até os 3 ficarem `healthy`.

- [ ] **P03** — terminal com o `up -d` e o `ps` dos 3 workers fixos.
- [ ] **P04** — Flower com `celery@worker-1`, `celery@worker-2` e `celery@worker-3` **Online**.

No Airflow: ligue a DAG `calango_captura_fakestore` (botão à esquerda do nome). Ao ligar, ela já cria a execução agendada `scheduled__...`. Depois clique no nome da DAG → **Trigger DAG** (▶) → **Trigger**.

- [ ] **P05** — página da DAG na aba **Graph** de uma execução terminada: `preparar_banco` → 3 capturas em paralelo → `registrar_execucao`, tudo verde.
- [ ] **P06** — log da task `registrar_execucao` (clique na caixa → **Logs**), mostrando as linhas `usuarios 10 registros | worker worker-X` e `Execução ... distribuída em N worker(s)`.

T2 (na raiz do repositório):

```powershell
.\scripts\conferir.ps1 -Quantidade 3
```

- [ ] **P07** — saída do `conferir.ps1`: execuções `success`, contagem das tabelas (10 usuários, 20 produtos, 7 carrinhos) e o worker de cada captura.

### Etapa 2: interromper e destruir os workers

T1 (em `airflow-workers`):

```powershell
docker compose -f docker-compose-workers.yaml stop
docker compose -f docker-compose-workers.yaml down
docker compose -f docker-compose-workers.yaml ps -a
docker ps --format "table {{.Names}}\t{{.Status}}"
```

- [ ] **P08** — terminal: `Stopped`, depois `Removed` dos 3 workers, `ps -a` vazio e o `docker ps` só com a Máquina 1.
- [ ] **P09** — Flower com os 3 workers **Offline**.

### Etapa 3: workers dinâmicos, subindo com 5

T1:

```powershell
docker compose -f docker-compose-workers-dynamic.yaml up -d --scale airflow-worker=5
docker compose -f docker-compose-workers-dynamic.yaml ps
```

Espere os 5 ficarem `healthy` (uns 40 s).

- [ ] **P10** — terminal com o `up --scale airflow-worker=5` e o `ps` com `calango-workers-airflow-worker-1` a `-5`.
- [ ] **P11** — Flower com os **5 workers dinâmicos Online** (nomes `celery@<id do container>`).

Para mostrar os 5 trabalhando, dispare o pico (T2):

```powershell
.\scripts\disparar_pico.ps1
```

- [ ] **P12** (opcional) — Flower durante o pico, com a coluna **Active** mostrando tasks em vários workers.

### Etapa 4: reduzir para 2 sem derrubar os serviços

Espere as execuções do P12 terminarem (ou faça durante, para mostrar que nada falha). T1:

```powershell
docker compose -f docker-compose-workers-dynamic.yaml up -d --no-recreate --scale airflow-worker=2
docker compose -f docker-compose-workers-dynamic.yaml ps
docker ps --format "table {{.Names}}\t{{.Status}}"
```

- [ ] **P13** — terminal: workers 3, 4 e 5 `Removed`, `ps` com os workers 1 e 2 e o `docker ps` com a Máquina 1 intacta (webserver, scheduler etc. com o mesmo tempo de `Up`).
- [ ] **P14** — Flower: 2 workers dinâmicos Online, os outros Offline.

---

## 2. Escala automática

### Subir o autoscaler

T1:

```powershell
cd ..\autoscaler
docker compose -f docker-compose-autoscaler.yaml up -d --build
docker compose -f docker-compose-autoscaler.yaml logs -f
```

Deixe o `logs -f` aberto em T1. Sem demanda, em uns 60 s ele mostra `ESCALA PARA BAIXO: 2 -> 1`.

- [ ] **P15** — log do autoscaler: linha `autoscaler iniciado: ... min=1 max=5`, a contagem `espera 10s/60s ... 50s/60s` e a redução `2 -> 1` com `drenando e parando` e `removido`.

### Simular o pico

T2 (na raiz do repositório), com o T1 visível ao lado:

```powershell
.\scripts\disparar_pico.ps1
```

São 5 execuções ao mesmo tempo, com 20 s por captura.

- [ ] **P16** — T2 com as 5 respostas `HTTP 200` no mesmo segundo.
- [ ] **P17** — log do autoscaler **subindo**: `tasks queued=...`, `ESCALA PARA CIMA: 1 -> 3` e `3 -> 5` (ou direto `1 -> 5`), com as linhas `+ criado`.
- [ ] **P18** — Flower com os 5 workers Online e tasks na coluna Active (tire nos primeiros 30 a 60 s do pico).
- [ ] **P19** — Grid da DAG com as 5 execuções do pico em andamento (verde-claro = running, cinza = queued).

Espere uns 3 minutos: a fila esvazia, o autoscaler espera 60 s e depois remove um worker a cada ~20 s.

- [ ] **P20** — log do autoscaler **descendo**: `desejado=1`, depois `ESCALA PARA BAIXO: 5 -> 4`, `4 -> 3`, `3 -> 2`, `2 -> 1`, cada uma com `drenando e parando` e `removido`.
- [ ] **P21** — Grid da DAG com as 5 execuções `pico_...` verdes, e o **Graph** de uma delas sem nenhuma task com falha.
- [ ] **P22** — T2: `.\scripts\conferir.ps1 -Quantidade 5` com as 5 execuções `success`, `tasks_nao_ok = 0`, `maior_tentativa = 1` (nenhuma task precisou de segunda tentativa) e as capturas espalhadas por vários workers.
- [ ] **P23** — Flower no fim: 1 worker Online, os removidos pelo autoscaler Offline.

---

## 3. Encerrar

Pare o `logs -f` (Ctrl+C) e, na ordem:

```powershell
cd ..\autoscaler;        docker compose -f docker-compose-autoscaler.yaml down
cd ..\airflow-workers;   docker compose -f docker-compose-workers-dynamic.yaml down
cd ..\airflow-scheduler; docker compose -f docker-compose-scheduler.yaml down
docker ps
```

- [ ] **P24** (opcional) — `docker ps` sem nenhum container `calango-*`.

Sem `-v`, os dados ficam nos volumes para a próxima vez.

## Se algo der errado

| Sintoma | O que fazer |
|---|---|
| `port is already allocated` na Máquina 1 | Outro Airflow (do lab ou da Atividade 01) está usando 8080 ou 5555. Derrube-o com `docker compose down` na pasta dele. |
| Execução parada em `queued` | DAG pausada ou nenhum worker Online. Confira o botão da DAG e o Flower. |
| `network calango-scheduler_calango-net not found` ao subir workers | A Máquina 1 não está rodando. Suba ela primeiro. |
| Autoscaler: `nenhum worker rodando para servir de modelo` | Suba 1 worker: `docker compose -f docker-compose-workers-dynamic.yaml up -d --scale airflow-worker=1` (em `airflow-workers`). |
| Quer repetir o pico | Espere o autoscaler voltar a `workers=1` e rode o `disparar_pico.ps1` de novo. |
