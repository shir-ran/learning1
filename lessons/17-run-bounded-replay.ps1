param(
    [string]$JavaHome = 'C:\Program Files\Eclipse Adoptium\jdk-21.0.13.10002-hotspot',
    [string]$Maven = 'C:\Program Files\JetBrains\IntelliJ IDEA Community Edition 2023.1.3\plugins\maven\lib\maven3\bin\mvn.cmd',
    [hashtable]$CutoffOffsets = @{ '0' = 17; '1' = 14; '2' = 16 },
    [ValidatePattern('^session17_[a-z0-9_]{1,53}$')]
    [string]$Schema = 'session17_replay'
)

$ErrorActionPreference = 'Stop'
$baseUrl = 'http://127.0.0.1:8080'
$topic = 'orders.created.v1'
$runId = [guid]::NewGuid().ToString('N')
$processedTable = "processed_event_$runId"
$projectionTable = "order_projection_$runId"
$composeFiles = @('-f', 'compose.yaml', '-f', 'compose.schema-registry.yaml')

function Invoke-ComposeCommand {
    & docker compose @composeFiles @args
    if ($LASTEXITCODE -ne 0) { throw "Docker Compose failed: $($args -join ' ')" }
}

function Invoke-Sql([string]$Sql) {
    Invoke-ComposeCommand exec -T postgres psql -X -Atq -v ON_ERROR_STOP=1 -U orders -d orders -c $Sql
}

function Wait-Until([scriptblock]$Check, [int]$Seconds, [string]$FailureMessage) {
    $deadline = [DateTime]::UtcNow.AddSeconds($Seconds)
    do {
        if (& $Check) { return }
        Start-Sleep -Seconds 2
    } while ([DateTime]::UtcNow -lt $deadline)
    throw $FailureMessage
}

function Get-TopicOffsets([string]$Position) {
    $lines = Invoke-ComposeCommand exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh `
        --bootstrap-server kafka:9092 --topic $topic --time $Position
    $offsets = @{}
    foreach ($line in $lines) {
        if ($line -match '^orders\.created\.v1:(\d+):(\d+)$') {
            $offsets[$Matches[1]] = [long]$Matches[2]
        }
    }
    return $offsets
}

$originalJavaHome = $env:JAVA_HOME
$originalReplayEnabled = $env:REPLAY_ENABLED
$originalReplaySchema = $env:REPLAY_SCHEMA

Push-Location (Join-Path $PSScriptRoot '..')
try {
    $env:JAVA_HOME = $JavaHome
    $env:REPLAY_ENABLED = 'true'
    $env:REPLAY_SCHEMA = $Schema

    & $Maven --batch-mode -DskipTests package
    if ($LASTEXITCODE -ne 0) { throw 'Maven packaging failed.' }
    Invoke-ComposeCommand up -d --build kafka postgres order-service schema-registry

    Wait-Until {
        try {
            (Invoke-RestMethod "$baseUrl/actuator/health" -TimeoutSec 3).status -eq 'UP'
        } catch {
            $false
        }
    } 90 'The service did not report UP. Check its Compose logs.'

    # Check the window before placing the new order, so whichever partition receives it,
    # it will be at or after that partition's cutoff.
    $earliest = Get-TopicOffsets earliest
    $latest = Get-TopicOffsets latest
    if ($latest.Count -eq 0 -or $CutoffOffsets.Count -ne $latest.Count) {
        throw 'Supply one cutoff for every partition so this smoke test covers the topic.'
    }

    $cutoffs = @{}
    foreach ($key in $CutoffOffsets.Keys) {
        $partition = [string]$key
        $offset = [long]$CutoffOffsets[$key]
        if (-not $earliest.ContainsKey($partition) -or -not $latest.ContainsKey($partition)) {
            throw "Unknown partition $partition."
        }
        if ($offset -lt $earliest[$partition] -or $offset -gt $latest[$partition]) {
            throw "Partition $partition cutoff $offset is outside [$($earliest[$partition]), $($latest[$partition])]. Rerun the seed script and pass its LatestAfter offsets with -CutoffOffsets."
        }
        $cutoffs[$partition] = $offset
    }

    # Use a fresh table pair so an earlier exercise cannot affect this verification.
    Invoke-Sql @"
CREATE SCHEMA IF NOT EXISTS $Schema;
CREATE TABLE $Schema.$processedTable (LIKE public.processed_event INCLUDING ALL);
CREATE TABLE $Schema.$projectionTable (LIKE public.order_projection INCLUDING ALL);
"@
    Write-Host "Replay tables: $Schema.$processedTable and $Schema.$projectionTable"

    $newOrder = Invoke-RestMethod -Method Post -Uri "$baseUrl/orders" `
        -ContentType 'application/json' -TimeoutSec 10 -Body (@{
            customerId = "session17-after-cutoff-$runId"
            totalAmount = 49.90
            currency = 'USD'
        } | ConvertTo-Json)
    $eventId = [guid]$newOrder.eventId
    $liveSql = "SELECT COUNT(*) FROM public.order_projection WHERE event_id = '$eventId';"
    Wait-Until { (Invoke-Sql $liveSql) -eq '1' } 60 "New event $eventId did not reach the live projection."

    $request = @{
        schema = $Schema
        processedEventTable = $processedTable
        projectionTable = $projectionTable
        cutoffOffsets = $cutoffs
    }
    $body = $request | ConvertTo-Json -Depth 4
    Write-Host "POST $baseUrl/replays/orders"
    Write-Host $body
    $result = Invoke-RestMethod -Method Post -Uri "$baseUrl/replays/orders" `
        -ContentType 'application/json' -TimeoutSec 90 -Body $body

    $rebuiltCount = [long](Invoke-Sql "SELECT COUNT(*) FROM $Schema.$projectionTable;")
    $dedupCount = [long](Invoke-Sql "SELECT COUNT(*) FROM $Schema.$processedTable;")
    $newOrderProjectionCount = Invoke-Sql "SELECT COUNT(*) FROM $Schema.$projectionTable WHERE event_id = '$eventId';"
    $newOrderDedupCount = Invoke-Sql "SELECT COUNT(*) FROM $Schema.$processedTable WHERE event_id = '$eventId';"
    if ($rebuiltCount -eq 0 -or $rebuiltCount -ne $result.rowsInserted -or $dedupCount -ne $rebuiltCount) {
        throw "Replay did not rebuild the expected rows. Projection: $rebuiltCount. Deduplication: $dedupCount. Response: $($result.rowsInserted)."
    }
    if ((Invoke-Sql $liveSql) -ne '1' -or $newOrderProjectionCount -ne '0' -or $newOrderDedupCount -ne '0') {
        throw "Expected event $eventId only in the live projection."
    }

    $result | ConvertTo-Json -Depth 4
    Write-Host "PASS: $rebuiltCount historical orders rebuilt. New event $eventId appears only in the live projection."
} finally {
    Pop-Location
    $env:JAVA_HOME = $originalJavaHome
    $env:REPLAY_ENABLED = $originalReplayEnabled
    $env:REPLAY_SCHEMA = $originalReplaySchema
}
