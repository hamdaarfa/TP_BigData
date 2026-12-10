# Partie 4 : streaming en 2 phases (démonstration du checkpoint)
Set-Location (Split-Path $PSScriptRoot -Parent)
$env:PYSPARK_PYTHON = (Resolve-Path .\.venv\Scripts\python.exe).Path
python src\generator.py --n 100000 --span-hours 4 --surge --chunks 20 --out data\stream_src
Remove-Item -Recurse -Force data\stream_in, results\stream -ErrorAction SilentlyContinue
New-Item -ItemType Directory data\stream_in | Out-Null
$files = Get-ChildItem data\stream_src\part-*.json | Sort-Object Name
Write-Host "== PHASE 1 : 10 premiers fichiers ==" -ForegroundColor Cyan
$files[0..9] | Copy-Item -Destination data\stream_in
Set-Location src
python streaming.py ..\data\stream_in ..\results\stream
Write-Host "== PHASE 2 : 10 fichiers suivants, MEME checkpoint ==" -ForegroundColor Cyan
Set-Location ..
$files[10..19] | Copy-Item -Destination data\stream_in
Set-Location src
python streaming.py ..\data\stream_in ..\results\stream
python analyze_stream.py
