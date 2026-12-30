
# Week 4 - TV2
# Athena regression testing Q01-Q10

$ErrorActionPreference = "Stop"

$env:AWS_PROFILE = "traffic-project"
$env:AWS_DEFAULT_REGION = "us-east-1"
$env:AWS_PAGER = ""

$DB = "traffic_analytics_db"
$WG = "primary"
$BUCKET = "open-traffic-nyc-taxi-2026"
$EXPECTED_TOTAL = 98834208

$effectiveEngine = aws athena get-work-group `
    --work-group $WG `
    --query 'WorkGroup.Configuration.EngineVersion.EffectiveEngineVersion' `
    --output text

if ($LASTEXITCODE -ne 0) {
    throw "Cannot verify Athena workgroup"
}

if ($effectiveEngine -ne "Athena engine version 3") {
    throw "Unexpected Athena Engine: $effectiveEngine"
}

Write-Host "WorkGroup: $WG"
Write-Host "Engine: $effectiveEngine"


New-Item -ItemType Directory -Force `
    -Path results/week4 | Out-Null

$expectedRows = @{
    Q01 = 24
    Q02 = 7
    Q03 = 48
    Q04 = 18
    Q05 = 10
    Q06 = 10
    Q07 = 10
    Q08 = 240
    Q09 = 24
    Q10 = 10
}

$fullTotalQueries = @("Q01", "Q02", "Q03", "Q04", "Q09")

$decimalColumns = @(
    "avg_trips_per_day",
    "avg_duration_minutes",
    "avg_speed_kmh"
)

$culture = [System.Globalization.CultureInfo]::InvariantCulture

function Invoke-Aws {
    param([string[]]$Arguments)

    $output = & aws @Arguments

    if ($LASTEXITCODE -ne 0) {
        throw "AWS CLI command failed: $($Arguments -join ' ')"
    }

    return $output
}

$summary = @()

foreach ($i in 1..10) {

    $name = "Q{0:D2}" -f $i

    Write-Host "`n========== $name ==========" `
        -ForegroundColor Cyan

    $qid = ""
    $state = "NOT_STARTED"
    $bytes = $null
    $engine = $null
    $totalTime = $null
    $rowCount = 0
    $differentRows = $null
    $status = "FAIL"
    $note = ""

    try {

        # 1. Read original SQL and Week 3 baseline

        $sql = Get-Content ".\sql\$name.sql" -Raw
        $w3 = @(Import-Csv ".\results\week3\$name.csv")

        # 2. Start a fresh Athena query

        $qid = Invoke-Aws -Arguments @(
            "athena", "start-query-execution",
            "--query-string", $sql,
            "--query-execution-context", "Database=$DB,Catalog=AwsDataCatalog",
            "--work-group", $WG,
            "--result-configuration",
            "OutputLocation=s3://$BUCKET/athena-results/",
            "--result-reuse-configuration",
            "ResultReuseByAgeConfiguration={Enabled=false}",
            "--query", "QueryExecutionId",
            "--output", "text"
        )

        Write-Host "Query ID: $qid"

        # 3. Wait for completion (maximum 5 minutes)

        $deadline = (Get-Date).AddMinutes(5)

        do {
            Start-Sleep -Seconds 2

            $execution = (
                Invoke-Aws -Arguments @(
                    "athena", "get-query-execution",
                    "--query-execution-id", $qid,
                    "--output", "json"
                )
            ) | ConvertFrom-Json

            $state = $execution.QueryExecution.Status.State

            if ((Get-Date) -gt $deadline -and
                $state -in @("QUEUED", "RUNNING")) {

                Invoke-Aws -Arguments @(
                    "athena", "stop-query-execution",
                    "--query-execution-id", $qid
                ) | Out-Null

                throw "Query timeout; cancellation requested"
            }

        } while ($state -in @("QUEUED", "RUNNING"))

        # 4. Save execution metadata

        $execution | ConvertTo-Json -Depth 30 |
            Set-Content `
                "results/week4/${name}_execution.json" `
                -Encoding utf8

        if ($state -ne "SUCCEEDED") {
            throw $execution.QueryExecution.Status.StateChangeReason
        }

        $stats = $execution.QueryExecution.Statistics

        $bytes = $stats.DataScannedInBytes
        $engine = $stats.EngineExecutionTimeInMillis
        $totalTime = $stats.TotalExecutionTimeInMillis

        # 5. Download CSV

        $location = $execution.QueryExecution.
            ResultConfiguration.OutputLocation

        Invoke-Aws -Arguments @(
            "s3", "cp", $location,
            "results/week4/$name.csv"
        ) | Out-Host

        $w4 = @(Import-Csv "results/week4/$name.csv")
        $rowCount = $w4.Count

        # 6. Validate row count

        if ($w3.Count -ne $expectedRows[$name] -or
            $w4.Count -ne $expectedRows[$name]) {
            throw "Unexpected row count"
        }

        # 7. Validate column names

        $columns3 = @($w3[0].PSObject.Properties.Name)
        $columns4 = @($w4[0].PSObject.Properties.Name)

        if (($columns3 -join "|") -cne
            ($columns4 -join "|")) {
            throw "Column names do not match"
        }

        # 8. Compare rows and values
        # SQL files already contain deterministic ORDER BY

        $differentRows = 0

        for ($r = 0; $r -lt $w4.Count; $r++) {

            $rowDifferent = $false

            foreach ($col in $columns3) {

                $v3 = [string]$w3[$r].$col
                $v4 = [string]$w4[$r].$col

                if ($v3 -ceq $v4) {
                    continue
                }

                if ($col -in $decimalColumns) {

                    $n3 = [double]::Parse($v3, $culture)
                    $n4 = [double]::Parse($v4, $culture)

                    if ([math]::Abs($n3 - $n4) -gt 0.000001) {
                        $rowDifferent = $true
                    }

                } else {
                    $rowDifferent = $true
                }
            }

            if ($rowDifferent) {
                $differentRows++
            }
        }

        if ($differentRows -ne 0) {
            throw "$differentRows rows differ from Week 3"
        }

        # 9. Validate total trips where applicable

        if ($name -in $fullTotalQueries) {

            $sum = [long](
                ($w4 | Measure-Object trip_count -Sum).Sum
            )

            if ($sum -ne $EXPECTED_TOTAL) {
                throw "Trip total mismatch: $sum"
            }
        }

        # 10. Additional Q10 validation

        if ($name -eq "Q10") {

            $peakHours = @(
                Import-Csv "results/week4/Q01.csv" |
                Sort-Object `
                    @{Expression={[long]$_.trip_count};Descending=$true},
                    @{Expression={[int]$_.pickup_hour};Descending=$false} |
                Select-Object -First 3 |
                ForEach-Object { [int]$_.pickup_hour }
            )

            $invalid = @($w4 | Where-Object {
                ([int]$_.pickup_hour -notin $peakHours) -or
                ([long]$_.trip_count -lt 100) -or
                ($_.pulocationid -eq $_.dolocationid) -or
                ([double]::Parse($_.avg_speed_kmh, $culture) -le 0) -or
                ([double]::Parse($_.avg_speed_kmh, $culture) -gt 120)
            })

            if ($invalid.Count -gt 0) {
                throw "Q10 business rule validation failed"
            }
        }

        $status = "PASS"
        $note = "Regression and configured checks passed"

        Write-Host "$name : PASS" -ForegroundColor Green

    } catch {

        $note = $_.Exception.Message

        Write-Host "$name : FAIL" -ForegroundColor Red
        Write-Host $note
    }

    # 11. Save test summary

    $summary += [PSCustomObject]@{
        Query = $name
        QueryID = $qid
        State = $state
        ExpectedRows = $expectedRows[$name]
        ActualRows = $rowCount
        DifferentRows = $differentRows
        BytesScanned = $bytes
        EngineTimeMs = $engine
        TotalTimeMs = $totalTime
        Status = $status
        Note = $note
        Time = (Get-Date -Format "yyyy-MM-dd HH:mm:ss zzz")
    }

    $summary | Export-Csv `
        "results/week4/Q01_Q10_test_summary.csv" `
        -NoTypeInformation -Encoding utf8
}

# 12. Display final results

$passed = @($summary | Where-Object {
    $_.Status -eq "PASS"
}).Count

Get-Date -Format "yyyy-MM-dd HH:mm:ss zzz"

aws sts get-caller-identity --query Account --output text

Write-Host "Region: $env:AWS_DEFAULT_REGION"

Write-Host "`n===== WEEK 4 REGRESSION TEST ====="

$summary | Select-Object `
    Query, State, ExpectedRows, ActualRows, DifferentRows, Status |
    Format-Table -AutoSize

Write-Host "Passed: $passed/10"

Write-Host "`n===== ATHENA PERFORMANCE ====="

$summary | Select-Object `
    Query, BytesScanned, EngineTimeMs, TotalTimeMs |
    Format-Table -AutoSize

if ($passed -eq 10) {
    Write-Host "Q01-Q10 Regression Test: PASS" `
        -ForegroundColor Green
} else {
    Write-Host "Q01-Q10 Regression Test: FAIL" `
        -ForegroundColor Red
}


