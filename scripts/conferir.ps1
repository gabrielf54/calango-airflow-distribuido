# =============================================================================
# Versão PowerShell do conferir.sh. Mostra, direto nos bancos:
#   1. estado de cada execução da DAG e quantas tasks falharam/tentaram de novo
#   2. quantos registros há em cada tabela do marketplace
#   3. em qual worker rodou cada captura (tabela marketplace.capturas)
#
# Uso: .\scripts\conferir.ps1 [-Quantidade 10]
# =============================================================================
param([int]$Quantidade = 10)

Write-Host "== Execuções mais recentes (banco de metadados) =="
docker exec calango-postgres psql -U airflow -d airflow -P pager=off -c @"
SELECT r.run_id, r.state AS estado_run,
       count(*) FILTER (WHERE t.state = 'success') AS tasks_ok,
       count(*) FILTER (WHERE t.state NOT IN ('success')) AS tasks_nao_ok,
       max(t.try_number) AS maior_tentativa,
       to_char(r.start_date AT TIME ZONE 'America/Sao_Paulo', 'HH24:MI:SS') AS inicio,
       to_char(r.end_date   AT TIME ZONE 'America/Sao_Paulo', 'HH24:MI:SS') AS fim
FROM dag_run r JOIN task_instance t USING (dag_id, run_id)
WHERE r.dag_id = 'calango_captura_fakestore'
GROUP BY r.run_id, r.state, r.start_date, r.end_date
ORDER BY r.start_date DESC NULLS LAST LIMIT $Quantidade;
"@

Write-Host "== Registros no banco de dados do marketplace =="
docker exec calango-postgres-dados psql -U calango -d calango -P pager=off -c @"
SELECT 'usuarios' AS tabela, count(*) FROM marketplace.usuarios
UNION ALL SELECT 'produtos', count(*) FROM marketplace.produtos
UNION ALL SELECT 'carrinhos', count(*) FROM marketplace.carrinhos
UNION ALL SELECT 'carrinho_itens', count(*) FROM marketplace.carrinho_itens
UNION ALL SELECT 'capturas', count(*) FROM marketplace.capturas;
"@

Write-Host "== Em qual worker rodou cada captura (últimas $Quantidade execuções) =="
docker exec calango-postgres-dados psql -U calango -d calango -P pager=off -c @"
SELECT dag_run_id, entidade, registros, worker,
       to_char(inicio AT TIME ZONE 'America/Sao_Paulo', 'HH24:MI:SS') AS inicio,
       to_char(fim    AT TIME ZONE 'America/Sao_Paulo', 'HH24:MI:SS') AS fim
FROM marketplace.capturas
WHERE dag_run_id IN (SELECT dag_run_id FROM marketplace.capturas
                     GROUP BY dag_run_id ORDER BY max(fim) DESC LIMIT $Quantidade)
ORDER BY fim DESC, entidade;
"@
