<#
    Enviar-QVD-Snowflake.ps1
    Faz upload dos arquivos BS_2026*.qvd para o stage Snowflake FSJ_PRD_LZ.SAP.BS via SnowSQL.

    PRE-REQUISITOS:
      - SnowSQL instalado (https://docs.snowflake.com/en/user-guide/snowsql-install-config)
      - Acesso ao share de rede com os arquivos
      - Rodar este script NA MAQUINA LOCAL que enxerga o share \\192.168.0.220

    USO (exemplos):
      # autenticacao por senha (vai pedir a senha)
      .\Enviar-QVD-Snowflake.ps1 -Usuario SEU_USUARIO

      # autenticacao SSO / login pela empresa (abre o navegador)
      .\Enviar-QVD-Snowflake.ps1 -Usuario SEU_USUARIO -SSO

      # so testar (lista os arquivos que casam, sem enviar)
      .\Enviar-QVD-Snowflake.ps1 -Usuario SEU_USUARIO -SomenteListar
#>

param(
    [Parameter(Mandatory = $true)]
    [string]$Usuario,

    [string]$Conta   = "vua39895.east-us-2.azure",
    [string]$Database = "FSJ_PRD_LZ",
    [string]$Schema   = "SAP",
    [string]$Stage    = "BS",

    # Pasta de origem (UNC). Ajuste se mapear um drive (ex.: "Z:\...\BS")
    [string]$PastaOrigem = "\\192.168.0.220\QlikViewProd\BI\04_Dados_Extraidos\SAP\Movimentos\BS",

    [string]$Padrao = "BS_2026*.qvd",

    [switch]$SSO,
    [switch]$SomenteListar,
    [switch]$Comprimir   # se setado, AUTO_COMPRESS=TRUE
)

$ErrorActionPreference = "Stop"

# --- 1. Verifica SnowSQL ---
$snowsql = Get-Command snowsql -ErrorAction SilentlyContinue
if (-not $snowsql) {
    Write-Host "ERRO: SnowSQL nao encontrado no PATH." -ForegroundColor Red
    Write-Host "Instale em: https://docs.snowflake.com/en/user-guide/snowsql-install-config"
    exit 1
}

# --- 2. Verifica a pasta e lista os arquivos ---
if (-not (Test-Path -LiteralPath $PastaOrigem)) {
    Write-Host "ERRO: Nao consegui acessar a pasta:" -ForegroundColor Red
    Write-Host "  $PastaOrigem"
    Write-Host "Confirme que este PC tem acesso ao share e que voce esta logado nele."
    exit 1
}

$arquivos = Get-ChildItem -LiteralPath $PastaOrigem -Filter $Padrao -File
if ($arquivos.Count -eq 0) {
    Write-Host "Nenhum arquivo casou com o padrao '$Padrao' em:" -ForegroundColor Yellow
    Write-Host "  $PastaOrigem"
    exit 0
}

$tamanhoTotal = [math]::Round(($arquivos | Measure-Object Length -Sum).Sum / 1MB, 1)
Write-Host "Arquivos encontrados ($($arquivos.Count)), total $tamanhoTotal MB:" -ForegroundColor Cyan
$arquivos | ForEach-Object {
    "{0,10:N1} MB  {1}" -f ($_.Length / 1MB), $_.Name | Write-Host
}

if ($SomenteListar) {
    Write-Host "`nModo -SomenteListar: nada foi enviado." -ForegroundColor Yellow
    exit 0
}

# --- 3. Monta o caminho file:// (UNC -> barras normais, sem as duas barras iniciais) ---
$caminhoPut = "file://" + ($PastaOrigem.TrimStart('\').Replace('\','/').TrimEnd('/')) + "/" + $Padrao

$autoCompress = if ($Comprimir) { "TRUE" } else { "FALSE" }

$sql = @"
USE DATABASE $Database;
USE SCHEMA $Schema;
PUT '$caminhoPut' @$Stage AUTO_COMPRESS=$autoCompress OVERWRITE=TRUE PARALLEL=8;
LIST @$Stage;
"@

Write-Host "`nSQL que sera executado:" -ForegroundColor Cyan
Write-Host $sql

# --- 4. Executa via SnowSQL ---
$argsSnow = @("-a", $Conta, "-u", $Usuario)
if ($SSO) { $argsSnow += @("--authenticator", "externalbrowser") }
$argsSnow += @("-q", $sql)

Write-Host "`nIniciando upload via SnowSQL..." -ForegroundColor Green
& snowsql @argsSnow

if ($LASTEXITCODE -eq 0) {
    Write-Host "`nConcluido com sucesso. Confira a saida do LIST acima." -ForegroundColor Green
} else {
    Write-Host "`nSnowSQL retornou erro (codigo $LASTEXITCODE). Veja as mensagens acima." -ForegroundColor Red
    exit $LASTEXITCODE
}
