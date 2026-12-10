# Parties 1 et 2 : infrastructure Docker + producteur Kafka (Docker Desktop doit être démarré)
Set-Location (Split-Path $PSScriptRoot -Parent)
docker compose -f docker\docker-compose.yml up -d
Start-Sleep 40
docker compose -f docker\docker-compose.yml ps
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic smartcity.sensors
Start-Process "http://localhost:8080"     # interface Spark (2 workers attendus)
Start-Process "http://localhost:9001"     # console MinIO (minioadmin / minioadmin123)
Set-Location src
python producer_kafka.py --n 100000 --rate 5000 --zones 10 --anom 0.01 --key sensor_id
Write-Host "== Messages réellement présents dans le topic ==" -ForegroundColor Cyan
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:29092 --topic smartcity.sensors --time -1
