# Exécuter depuis C:\TP_BigData :  .\scripts\00_setup.ps1
$ErrorActionPreference = "Stop"
Set-Location (Split-Path $PSScriptRoot -Parent)
Write-Host "== Vérification des prérequis ==" -ForegroundColor Cyan
python --version
java -version
if (-not $env:HADOOP_HOME) { Write-Warning "HADOOP_HOME non défini : Spark ne pourra pas ECRIRE de fichiers sous Windows (voir GUIDE, étape 1.4)" }
else { if (-not (Test-Path "$env:HADOOP_HOME\bin\winutils.exe")) { Write-Warning "winutils.exe introuvable dans $env:HADOOP_HOME\bin" } }
Write-Host "== Environnement virtuel Python ==" -ForegroundColor Cyan
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
# pyspark 4.0.0 pour correspondre à l'image Docker apache/spark:4.0.0
.\.venv\Scripts\python.exe -m pip install pyspark==4.0.0 numpy pandas scikit-learn kafka-python python-docx
New-Item -ItemType Directory -Force data, results | Out-Null
Write-Host "OK. Activez l'environnement : .\.venv\Scripts\Activate.ps1" -ForegroundColor Green
