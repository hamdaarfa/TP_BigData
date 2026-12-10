# Partie 3 + 6 : batch Spark, Bronze/Silver/Gold, DataFrame vs SQL
Set-Location (Split-Path $PSScriptRoot -Parent)
$env:PYSPARK_PYTHON = (Resolve-Path .\.venv\Scripts\python.exe).Path
Set-Location src
python batch.py ..\data\events_100k.json ..\results\batch100k
Get-Content ..\results\batch100k\plan_dataframe.txt     # plan physique DataFrame
Get-Content ..\results\batch100k\plan_sql.txt           # plan physique SQL
