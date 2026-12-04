$ErrorActionPreference = 'Stop'
Set-Location -LiteralPath $PSScriptRoot
function Run-Docker {
    & docker @args
    if ($LASTEXITCODE -ne 0) { throw "Docker a échoué : $args" }
}
New-Item -ItemType Directory -Force -Path evidence | Out-Null
Run-Docker compose up -d --build --scale spark-worker=2
$online = $false
for ($i=0; $i -lt 45; $i++) {
    try {
        $cluster = Invoke-RestMethod http://127.0.0.1:8080/json/ -TimeoutSec 3
        $workers = @($cluster.workers | Where-Object state -eq 'ALIVE').Count
        $minio = docker compose exec -T notebook python3 -c "import urllib.request; urllib.request.urlopen('http://minio:9000/minio/health/live', timeout=3).close(); print('ok')" 2>$null
        if ($workers -eq 2 -and $minio -eq 'ok') { $online = $true; break }
    } catch {}
    Start-Sleep 2
}
if (!$online) { throw 'Deux Workers Spark actifs et MinIO sont requis.' }
$cluster | ConvertTo-Json -Depth 10 | Set-Content -Encoding utf8 evidence/spark-master.json
$kafka = 'compose','exec','-T','kafka','/opt/kafka/bin/kafka-topics.sh','--bootstrap-server','kafka:9092'
Run-Docker compose up -d --wait --wait-timeout 90 kafka
Run-Docker @kafka --create --if-not-exists --topic orders --partitions 3 --replication-factor 1
$topic = & docker @kafka --describe --topic orders
if ($LASTEXITCODE -ne 0 -or ($topic -join ' ') -notmatch 'PartitionCount:\s*3\b') { throw 'Le topic orders doit avoir trois partitions.' }
$topic | Tee-Object -FilePath evidence/kafka-orders.txt
foreach ($job in 'partie1_cluster','partie2_rdd','partie3_sql','partie4_graphframes') {
    $driver = if ($job -eq 'partie4_graphframes') { '1024m' } else { '768m' }
    & docker compose exec -T notebook /opt/spark/bin/spark-submit --driver-memory $driver "/app/$job.py" 2>&1 | ForEach-Object { "$_" } | Tee-Object -FilePath "evidence/$job.log"
    if ($LASTEXITCODE -ne 0) { throw "Échec : $job. Voir evidence/$job.log." }
    if (!(Select-String -Quiet -Path "evidence/$job.log" -Pattern 'P[1-4]_OK')) { throw "Résultat non confirmé : $job." }
}
Write-Output 'JALON_1_OK'
