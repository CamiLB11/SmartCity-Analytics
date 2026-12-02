param([switch]$ReprocesarETL, [switch]$SimularHistorico)
$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
function Ejecutar-Spark {
    param([string[]]$Argumentos)
    & docker exec -e 'PYSPARK_SUBMIT_ARGS=--driver-memory 1536m pyspark-shell' smartcity-spark python -u @Argumentos
    if ($LASTEXITCODE -ne 0) { throw "Fallo Spark: $($Argumentos -join ' ')" }
}
if ($ReprocesarETL) {
    foreach ($m in @(3,2,1,0)) {
        Ejecutar-Spark -Argumentos @('/app/etl.py','--meter',"$m")
    }
}
foreach ($i in 1..10) {
    Ejecutar-Spark -Argumentos @('/app/consultas.py','--consulta',"$i",'--exportar','--limite','5')
}
if ($SimularHistorico) {
    Ejecutar-Spark -Argumentos @('/app/consultas.py','--consulta','9','--exportar','--simular-historico','--limite','5')
}
Write-Host 'Exportacion completada. Revisar spark/resultados/.'
