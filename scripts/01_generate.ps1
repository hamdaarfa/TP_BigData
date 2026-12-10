# Partie 2 : génération des données (100 000 événements, graine 42)
Set-Location (Split-Path $PSScriptRoot -Parent)
python src\generator.py --n 100000 --out data\events_100k.json
Get-Content data\events_100k.json -TotalCount 3          # aperçu pour la capture d'écran
(Get-Content data\events_100k.json | Measure-Object -Line).Lines
