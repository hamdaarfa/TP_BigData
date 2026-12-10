# Partie 5 : score Z + Isolation Forest (nécessite 02_batch.ps1 d'abord)
Set-Location (Split-Path $PSScriptRoot -Parent)
$env:PYSPARK_PYTHON = (Resolve-Path .\.venv\Scripts\python.exe).Path
Set-Location src
python anomalies.py ..\results\batch100k\silver ..\data\events_100k.json.labels.csv ..\results\anomalies100k
python key_partitions.py
