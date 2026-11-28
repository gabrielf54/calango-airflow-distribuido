# =============================================================================
# Simula o pico da Black Friday: dispara N execuções da DAG ao mesmo tempo pela
# API REST do Airflow. Versão PowerShell do disparar_pico.sh.
#
# Uso, a partir da raiz do repositório:
#   .\scripts\disparar_pico.ps1                       # 5 execuções, 20 s
#   .\scripts\disparar_pico.ps1 -Quantidade 8 -Segundos 30
# =============================================================================
param(
    [int]$Quantidade = 5,
    [int]$Segundos = 20,
    [string]$Url = "http://localhost:8080",
    [string]$Usuario = "airflow",
    [string]$Senha = "airflow"
)
$ErrorActionPreference = "Stop"
$dag = "calango_captura_fakestore"
$token = [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes("${Usuario}:${Senha}"))
$headers = @{ Authorization = "Basic $token" }
$lote = Get-Date -Format "yyyyMMddTHHmmss"

# A DAG nasce pausada: execução disparada em DAG pausada fica parada em "queued".
Invoke-RestMethod -Method Patch -Uri "$Url/api/v1/dags/${dag}?update_mask=is_paused" `
    -Headers $headers -ContentType "application/json" -Body '{"is_paused": false}' | Out-Null
Write-Host "DAG $dag despausada. Disparando $Quantidade execuções ($Segundos s por captura)..."

# Uma requisição assíncrona por execução, todas enviadas antes de esperar a primeira.
Add-Type -AssemblyName System.Net.Http   # necessário no Windows PowerShell 5.1
$cliente = New-Object System.Net.Http.HttpClient
$cliente.DefaultRequestHeaders.Authorization = New-Object System.Net.Http.Headers.AuthenticationHeaderValue("Basic", $token)
$envios = @()
foreach ($i in 1..$Quantidade) {
    $runId = "pico_${lote}_$i"
    $corpo = "{""dag_run_id"": ""$runId"", ""conf"": {""segundos_processamento"": $Segundos}}"
    $conteudo = New-Object System.Net.Http.StringContent($corpo, [Text.Encoding]::UTF8, "application/json")
    $envios += [pscustomobject]@{ RunId = $runId; Tarefa = $cliente.PostAsync("$Url/api/v1/dags/$dag/dagRuns", $conteudo) }
}
foreach ($e in $envios) {
    $resposta = $e.Tarefa.GetAwaiter().GetResult()
    Write-Host ("{0}  {1} -> HTTP {2}" -f (Get-Date -Format "HH:mm:ss"), $e.RunId, [int]$resposta.StatusCode)
}
Write-Host "Pronto. Acompanhe: Grid da DAG (localhost:8080), Flower (localhost:5555) e"
Write-Host "  docker logs -f calango-autoscaler"
