#!/usr/bin/env bash
# =============================================================================
# Simula o pico da Black Friday: dispara N execuções da DAG AO MESMO TEMPO
# pela API REST do Airflow (uma requisição em paralelo para cada execução).
#
# Uso (Git Bash, Linux ou macOS), a partir da raiz do repositório:
#   ./scripts/disparar_pico.sh            # 5 execuções, 20 s por captura
#   ./scripts/disparar_pico.sh 8 30       # 8 execuções, 30 s por captura
#
# Variáveis opcionais: AIRFLOW_URL (padrão http://localhost:8080),
# AIRFLOW_USUARIO e AIRFLOW_SENHA (padrão airflow / airflow).
# =============================================================================
set -euo pipefail

QTD="${1:-5}"
SEGUNDOS="${2:-20}"
URL="${AIRFLOW_URL:-http://localhost:8080}"
AUTH="${AIRFLOW_USUARIO:-airflow}:${AIRFLOW_SENHA:-airflow}"
DAG="calango_captura_fakestore"
LOTE="$(date +%Y%m%dT%H%M%S)"

# A DAG nasce pausada: execução disparada em DAG pausada fica parada em "queued".
curl -sf -u "$AUTH" -X PATCH "$URL/api/v1/dags/$DAG?update_mask=is_paused" \
  -H "Content-Type: application/json" -d '{"is_paused": false}' > /dev/null
echo "DAG $DAG despausada. Disparando $QTD execuções (${SEGUNDOS} s por captura)..."

for i in $(seq 1 "$QTD"); do
  RUN_ID="pico_${LOTE}_${i}"
  curl -s -u "$AUTH" -X POST "$URL/api/v1/dags/$DAG/dagRuns" \
    -H "Content-Type: application/json" \
    -d "{\"dag_run_id\": \"$RUN_ID\", \"conf\": {\"segundos_processamento\": $SEGUNDOS}}" \
    -o /dev/null -w "$(date +%H:%M:%S)  $RUN_ID -> HTTP %{http_code}\n" &
done
wait

echo "Pronto. Acompanhe: Grid da DAG (localhost:8080), Flower (localhost:5555) e"
echo "  docker logs -f calango-autoscaler"
