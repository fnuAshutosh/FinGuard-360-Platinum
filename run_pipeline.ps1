$Root = $PSScriptRoot
$PyExe = Join-Path $Root ".venv311\Scripts\python.exe"
$ComposeFile = Join-Path $Root "implementation\docker-compose.yml"
$Src = Join-Path $Root "implementation\src"
$Streamlit = Join-Path $Root ".venv311\Scripts\streamlit.exe"

Write-Host "--- 1. Nuclear Cleanup ---"
Get-CimInstance Win32_Process | Where-Object { 
    $_.CommandLine -like "*FinGuard*" -or $_.CommandLine -like "*serving_layer*" -or $_.CommandLine -like "*producer.py*" -or $_.CommandLine -like "*streaming_etl*"
} | ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }

docker-compose -f "$ComposeFile" down -v --remove-orphans
$CkptDir = Join-Path $Root ".spark_checkpoints"
if (Test-Path $CkptDir) { Remove-Item $CkptDir -Recurse -Force -ErrorAction SilentlyContinue }

Write-Host "--- 2. Infra Warmup ---"
docker-compose -f "$ComposeFile" up -d
Write-Host "Waiting 30 seconds for stability..."
Start-Sleep 30

Write-Host "Creating Kafka Topic..."
docker exec finguard-kafka kafka-topics --create --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1 --topic transactions --if-not-exists

Write-Host "--- 3. Foundation ---"
& "$PyExe" "$Src\setup_static_data.py"
& "$PyExe" "$Src\train_model.py"

Write-Host "--- 4. Launching ---"

# Launch Serving Layer (Hidden)
$SrvScript = Join-Path $Src "serving_layer.py"
Start-Process "$PyExe" -ArgumentList "`"$SrvScript`"" -WindowStyle Hidden -WorkingDirectory $Root

# Launch Producer (VISIBLE - so you can see it working)
$ProdScript = Join-Path $Src "producer.py"
Start-Process powershell -ArgumentList "-NoExit", "-Command", "title FinGuard-Producer; & '$PyExe' '$ProdScript' --eps 15" -WorkingDirectory $Root

# Launch Dashboard (Hidden)
Start-Process "$Streamlit" -ArgumentList "run", "`"$Src\dashboard.py`"", "--server.headless", "true" -WindowStyle Hidden -WorkingDirectory $Root

Write-Host "Launching Spark Engine..."
$EtlScript = Join-Path $Src "streaming_etl.py"
Start-Process powershell -ArgumentList "-NoExit", "-Command", "title FinGuard-Engine; & '$PyExe' '$EtlScript'"

Write-Host "SUCCESS: System running."
Write-Host "Check the Producer window to ensure transactions are flowing!"
