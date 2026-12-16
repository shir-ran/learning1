param(
    [string]$JavaHome = 'C:\Program Files\Eclipse Adoptium\jdk-21.0.13.10002-hotspot',
    [string]$Maven = 'C:\Program Files\JetBrains\IntelliJ IDEA Community Edition 2023.1.3\plugins\maven\lib\maven3\bin\mvn.cmd'
)

$ErrorActionPreference = 'Stop'
$composeFiles = @('-f', 'compose.yaml', '-f', 'compose.schema-registry.yaml')
$topic = 'orders.created.v1'
$ordersUrl = 'http://localhost:8080/orders'
$runPrefix = "session17-replay-$([guid]::NewGuid().ToString('N'))"

function Get-TopicOffsets([string]$Position) {
    $lines = & docker compose @composeFiles exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh `
        --bootstrap-server kafka:9092 --topic $topic --time $Position
    if ($LASTEXITCODE -ne 0) { throw "Could not read Kafka $Position offsets." }

    $offsets = @{}
    foreach ($line in $lines) {
        if ($line -match '^orders\.created\.v1:(\d+):(\d+)$') {
            $offsets[[int]$Matches[1]] = [long]$Matches[2]
        }
    }
    if ($offsets.Count -eq 0) { throw "No offsets returned for $topic." }
    return $offsets
}

function Wait-ForProjections([int]$ExpectedCount) {
    $sql = @"
SELECT COUNT(*)
FROM outbox_event o
JOIN order_projection p ON p.event_id = o.event_id
WHERE o.published_at IS NOT NULL
  AND p.customer_id LIKE '$runPrefix-%';
"@
    $deadline = [DateTime]::UtcNow.AddSeconds(60)
    do {
        $count = & docker compose @composeFiles exec -T postgres psql -X -Atq `
            -v ON_ERROR_STOP=1 -U orders -d orders -c $sql
        if ($LASTEXITCODE -ne 0) { throw 'Could not read PostgreSQL projections.' }
        if ($count -eq [string]$ExpectedCount) { return }
        Start-Sleep -Seconds 2
    } while ([DateTime]::UtcNow -lt $deadline)
    throw "Only $count of $ExpectedCount orders were published and projected. Run prefix: $runPrefix"
}

$originalJavaHome = $env:JAVA_HOME
Push-Location (Join-Path $PSScriptRoot '..')
try {
    $env:JAVA_HOME = $JavaHome
    if (-not (Test-Path (Join-Path $JavaHome 'bin/java.exe'))) {
        throw "Java was not found at $JavaHome. Pass -JavaHome with the Java 21 directory."
    }

    & $Maven --batch-mode -DskipTests package
    if ($LASTEXITCODE -ne 0) { throw 'Maven packaging failed.' }

    & docker compose @composeFiles up -d --build kafka postgres order-service schema-registry
    if ($LASTEXITCODE -ne 0) { throw 'Docker Compose startup failed.' }

    $healthDeadline = [DateTime]::UtcNow.AddSeconds(90)
    $healthy = $false
    do {
        try {
            $health = Invoke-RestMethod 'http://localhost:8080/actuator/health' -TimeoutSec 3
            $healthy = $health.status -eq 'UP'
        } catch {
            $healthy = $false
        }
        if (-not $healthy) { Start-Sleep -Seconds 2 }
    } while (-not $healthy -and [DateTime]::UtcNow -lt $healthDeadline)
    if (-not $healthy) { throw 'Order service did not report UP. Check its Compose logs.' }

    $before = Get-TopicOffsets latest
    $partitions = @($before.Keys | Sort-Object)
    $posted = 0
    $readyForReplay = $false

    # The service generates order IDs, so observe the distribution after each batch.
    for ($batch = 1; $batch -le 6; $batch++) {
        for ($i = 1; $i -le 6; $i++) {
            $customerId = "$runPrefix-$($posted + 1)"
            $request = @{ customerId = $customerId; totalAmount = 49.90 }
            if (($posted % 2) -eq 1) { $request['currency'] = 'USD' }

            $response = Invoke-WebRequest -UseBasicParsing -Method Post -Uri $ordersUrl `
                -ContentType 'application/json' -Body ($request | ConvertTo-Json) -TimeoutSec 10
            if ($response.StatusCode -ne 202) { throw "Expected HTTP 202 for $customerId." }
            $eventId = ($response.Content | ConvertFrom-Json).eventId
            $posted++
            Write-Host "Accepted $customerId (event $eventId)"
        }

        Wait-ForProjections $posted
        $after = Get-TopicOffsets latest
        $advanced = @($partitions | Where-Object { $after[$_] -gt $before[$_] })
        $distinctEnds = @($after.Values | Sort-Object -Unique)
        if ($advanced.Count -eq $partitions.Count -and $distinctEnds.Count -eq $partitions.Count) {
            $readyForReplay = $true
            break
        }
    }

    $earliest = Get-TopicOffsets earliest
    $partitions | ForEach-Object {
        [pscustomobject]@{
            Partition    = $_
            Earliest     = $earliest[$_]
            LatestBefore = $before[$_]
            LatestAfter  = $after[$_]
        }
    } | Format-Table -AutoSize

    if (-not $readyForReplay) {
        throw "All $posted orders were projected, but the partitions did not reach distinct end offsets with new records in every partition. Run prefix: $runPrefix"
    }
    Write-Host "$posted orders published and projected. Run prefix: $runPrefix"
} finally {
    Pop-Location
    $env:JAVA_HOME = $originalJavaHome
}
