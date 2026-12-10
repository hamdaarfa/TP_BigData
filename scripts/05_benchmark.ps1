# Partie 7 : benchmark (compter 15 à 40 min selon le PC). Résultats : results\benchmark.jsonl
Set-Location (Split-Path $PSScriptRoot -Parent)
$env:PYSPARK_PYTHON = (Resolve-Path .\.venv\Scripts\python.exe).Path
Set-Location src
$out = "..\results\benchmark.jsonl"; Set-Content $out ""
$cfgs = @("1 200 default","2 200 default","2 8 default","2 8 by_event_id")   # à adapter à votre nombre de coeurs
foreach ($n in 100000,500000,1000000,2000000) {
  $f = "..\data\bench_$n.json"
  if (-not (Test-Path $f)) { python generator.py --n $n --out $f | Out-Null }
  $reps = if ($n -le 100000) { 3 } else { 1 }
  for ($r=1; $r -le $reps; $r++) {
    python bench_local.py $f | Select-String RESULT | ForEach-Object { Add-Content $out $_.Line }
    foreach ($c in $cfgs) {
      python bench_one.py $f $c.Split(" ") 2>$null | Select-String RESULT | ForEach-Object { Add-Content $out $_.Line }
    }
  }
}
Get-Content $out
