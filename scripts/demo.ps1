$ErrorActionPreference = 'Stop'

function Invoke-Checked {
    param([string]$Program, [string[]]$Arguments, [string[]]$InputLines)
    if ($PSBoundParameters.ContainsKey('InputLines')) {
        $InputLines | & $Program @Arguments
    } else {
        & $Program @Arguments
    }
    if ($LASTEXITCODE -ne 0) {
        throw "$Program $($Arguments[0]) failed with exit code $LASTEXITCODE."
    }
}

function Assert-Demo {
    param([bool]$Condition, [string]$Message)
    if (-not $Condition) { throw $Message }
}

$repo = Split-Path -Parent $PSScriptRoot
$run = 'inventory_demo_' + [Guid]::NewGuid().ToString('N').Substring(0, 12)
$api = $null
$dbCreated = $false
$topicCreated = $false
$success = $false
$envNames = @('DATABASE_URL', 'KAFKA_TOPIC', 'KAFKA_BOOTSTRAP_SERVERS',
    'INVENTORY_OPERATOR_TOKEN', 'INVENTORY_REVIEWER_TOKEN', 'OLLAMA_MODEL')
$savedEnv = @{}
foreach ($name in $envNames) {
    $savedEnv[$name] = [Environment]::GetEnvironmentVariable($name, 'Process')
}
$logs = Join-Path ([System.IO.Path]::GetTempPath()) $run

Push-Location $repo
try {
    Write-Output 'DEMO | Starting Kafka and PostgreSQL'
    Invoke-Checked docker -Arguments @('compose', 'up', '-d', '--wait', '--wait-timeout', '120')

    if ($env:OS -eq 'Windows_NT') {
        $python = Join-Path $repo '.venv/Scripts/python.exe'
        if (-not (Test-Path $python)) { Invoke-Checked py -Arguments @('-m', 'venv', '.venv') }
    } else {
        $python = Join-Path $repo '.venv/bin/python'
        if (-not (Test-Path $python)) { Invoke-Checked python3 -Arguments @('-m', 'venv', '.venv') }
    }
    Invoke-Checked $python -Arguments @('-m', 'pip', 'install', '--quiet', '-e', '.')

    $env:DATABASE_URL = "postgresql://inventory:inventory-local@127.0.0.1:15432/$run"
    $env:KAFKA_TOPIC = $run
    $env:KAFKA_BOOTSTRAP_SERVERS = '127.0.0.1:19092'
    $env:INVENTORY_OPERATOR_TOKEN = [Guid]::NewGuid().ToString('N')
    $env:INVENTORY_REVIEWER_TOKEN = [Guid]::NewGuid().ToString('N')
    Remove-Item Env:OLLAMA_MODEL -ErrorAction SilentlyContinue

    Invoke-Checked docker -Arguments @('compose', 'exec', '-T', 'postgres', 'createdb', '-U', 'inventory', $run)
    $dbCreated = $true
    $kafka = @('compose', 'exec', '-T', 'kafka')
    $topics = $kafka + @('/opt/kafka/bin/kafka-topics.sh', '--bootstrap-server', 'kafka:9092')
    Invoke-Checked docker -Arguments ($topics + @('--create', '--topic', $run, '--partitions', '1', '--replication-factor', '1'))
    $topicCreated = $true

    $order = '{"event_id":"order-event-1","event_type":"order_placed","order_id":"order-1","warehouse_id":"WH-01","sku":"SKU-001","quantity":2}'
    $shipment = '{"event_id":"ship-1","event_type":"shipment_dispatched","order_id":"order-1","warehouse_id":"WH-01","sku":"SKU-001","quantity":2,"sequence":1}'
    $receipt = '{"event_id":"receipt-1","event_type":"stock_received","warehouse_id":"WH-01","sku":"SKU-001","quantity":1,"sequence":2}'
    $count = '{"event_id":"count-1","event_type":"warehouse_counted","warehouse_id":"WH-01","sku":"SKU-001","counted_stock":8,"shipment_watermark":2}'
    $producer = $kafka + @('/opt/kafka/bin/kafka-console-producer.sh', '--bootstrap-server', 'kafka:9092', '--topic', $run)
    Invoke-Checked docker -Arguments $producer -InputLines @($order, $shipment, $shipment, $receipt, $count)

    $lines = @(Invoke-Checked $python -Arguments @('-m', 'inventory.consumer', '--group', 'demo', '--max-messages', '5'))
    Assert-Demo ($lines -contains 'Applied ship-1 | stock=8') 'The shipment was not applied.'
    Assert-Demo ($lines -contains 'Skipped duplicate ship-1 | stock=8') 'The duplicate was not skipped.'
    Assert-Demo ($lines -contains 'Applied receipt-1 | stock=9') 'The receipt stock is incorrect.'
    Assert-Demo ($lines -contains 'Recorded count count-1 | expected=9 counted=8 variance=-1') 'The count did not produce the expected variance.'
    Write-Output 'DEMO | Shipment applied once. Duplicate left stock at 8.'
    Write-Output 'DEMO | Warehouse counted 8. Ledger expected 9. Variance: -1.'

    New-Item -ItemType Directory -Path $logs | Out-Null
    $apiOut = Join-Path $logs 'api.out'
    $apiErr = Join-Path $logs 'api.err'
    $api = Start-Process -FilePath $python -ArgumentList @('-m', 'uvicorn', 'inventory.api:app', '--host', '127.0.0.1', '--port', '0') -RedirectStandardOutput $apiOut -RedirectStandardError $apiErr -PassThru

    $base = $null
    for ($i = 0; $i -lt 80; $i++) {
        $api.Refresh()
        if ($api.HasExited) { throw 'The API exited during startup.' }
        $startup = Get-Content $apiErr -Raw
        if ($startup -match 'Uvicorn running on (http://127\.0\.0\.1:\d+)') {
            $base = $Matches[1]
            break
        }
        Start-Sleep -Milliseconds 250
    }
    if (-not $base) { throw 'The API did not become ready within 20 seconds.' }

    $operator = @{ Authorization = "Bearer $env:INVENTORY_OPERATOR_TOKEN" }
    $reviewer = @{ Authorization = "Bearer $env:INVENTORY_REVIEWER_TOKEN" }
    $orderResult = Invoke-RestMethod -Uri "$base/orders/order-1" -Headers $operator
    Assert-Demo ($orderResult.status -eq 'fulfilled') 'The order should be fulfilled.'
    $case = "$base/counts/count-1"
    $evidence = Invoke-RestMethod -Uri $case -Headers $operator
    Assert-Demo ($evidence.count.variance -eq -1) 'The API returned an unexpected variance.'

    $proposal = Invoke-RestMethod -Method Post -Uri "$case/correction" -Headers $operator -ContentType 'application/json' -Body '{"justification":"Verified physical recount"}'
    Assert-Demo ($null -eq $proposal.approved_at) 'A new proposal was already approved.'
    $approval = "$case/correction/approve"
    try {
        Invoke-RestMethod -Method Post -Uri $approval -Headers $operator | Out-Null
        throw 'The operator was allowed to approve a correction.'
    } catch {
        if ($null -eq $_.Exception.Response -or [int]$_.Exception.Response.StatusCode -ne 403) { throw }
    }
    Write-Output 'DEMO | Operator approval denied with HTTP 403.'

    $applied = Invoke-RestMethod -Method Post -Uri $approval -Headers $reviewer
    $repeated = Invoke-RestMethod -Method Post -Uri $approval -Headers $reviewer
    Assert-Demo ($applied.applied_stock -eq 8 -and $applied.applied_sequence -eq 3) 'The reviewer correction should leave 8 units at sequence 3.'
    Assert-Demo ($applied.approved_at -and $applied.approved_at -eq $repeated.approved_at -and $repeated.applied_stock -eq 8) 'Approval replay changed the result.'

    $after = Invoke-RestMethod -Uri "$base/counts?status=discrepant" -Headers $reviewer
    $stored = @($after | Where-Object { $_.event_id -eq 'count-1' })
    Assert-Demo ($stored.Count -eq 1 -and $stored[0].corrected -and $stored[0].current_stock -eq 8) 'The corrected stock was not persisted.'
    Write-Output 'DEMO | Reviewer approved. Stock is 8 at ledger sequence 3.'
    Write-Output 'DEMO | Approval replay returned the same decision. Stock is still 8.'
    $success = $true
} finally {
    if ($api) {
        $api.Refresh()
        if (-not $api.HasExited) {
            if ($env:OS -eq 'Windows_NT') {
                & taskkill.exe /PID $api.Id /T /F | Out-Null
            } else {
                Stop-Process -Id $api.Id -ErrorAction SilentlyContinue
            }
            $null = $api.WaitForExit(5000)
        }
    }
    if (-not $success -and (Test-Path $logs)) {
        Get-Content (Join-Path $logs 'api.err') -Tail 20 -ErrorAction SilentlyContinue
    }
    if (Test-Path $logs) { Remove-Item $logs -Recurse -Force }
    if ($topicCreated) {
        try {
            Invoke-Checked docker -Arguments ($topics + @('--delete', '--topic', $run)) | Out-Null
        } catch { Write-Warning "Could not remove test topic $run." }
    }
    if ($dbCreated) {
        try {
            Invoke-Checked docker -Arguments @('compose', 'exec', '-T', 'postgres', 'dropdb', '-U', 'inventory', $run) | Out-Null
        } catch { Write-Warning "Could not remove test database $run." }
    }
    foreach ($name in $envNames) {
        [Environment]::SetEnvironmentVariable($name, $savedEnv[$name], 'Process')
    }
    Pop-Location
}

Write-Output 'DEMO | PASS. All checks completed.'
