param(
    [int]$Runs = 3,
    [int]$Users = 8,
    [int]$SpawnRate = 1,
    [string]$Duration = "45s",
    [int]$CooldownSeconds = 10,
    [string]$WarmupDuration = "15s",
    [ValidateSet("baseline", "read", "point_read", "report", "mixed", "write")]
    [string]$WorkloadProfile = "report"
)

$ErrorActionPreference = "Continue"

$targets = @(
    @{ Name = "direct"; Port = 5433 },
    @{ Name = "static"; Port = 6436 },
    @{ Name = "ml"; Port = 6435 }
)

# Verify every target before starting any workload.
foreach ($target in $targets) {
    $listener = Get-NetTCPConnection -LocalPort $target.Port -State Listen -ErrorAction SilentlyContinue
    if (-not $listener) {
        throw "Target $($target.Name) on port $($target.Port) is not listening. No benchmarks started."
    }
}

if (-not (Get-Command locust -ErrorAction SilentlyContinue)) {
    throw "Locust was not found. Activate the project .venv first."
}

$staticPid = Get-NetTCPConnection -LocalPort 6436 -State Listen |
    Select-Object -First 1 -ExpandProperty OwningProcess
$mlPid = Get-NetTCPConnection -LocalPort 6435 -State Listen |
    Select-Object -First 1 -ExpandProperty OwningProcess
$stamp = Get-Date -Format "yyyyMMdd_HHmmss"
$resultDir = "bench\results\comparison_$stamp"
New-Item -ItemType Directory -Path $resultDir -Force | Out-Null

Write-Host "`nResults folder: $resultDir"
Write-Host "Runs: $Runs | Users: $Users | Duration: $Duration"
Write-Host "Order is randomized each repetition."
Write-Host "Warm-up duration per target: $WarmupDuration"

# Warm up every target before collecting measured results.
$locust = (Get-Command locust).Source
foreach ($target in $targets) {
    Write-Host "`nWarming up $($target.Name) on port $($target.Port)..."
    $env:TARGET_PORT = "$($target.Port)"
    $env:WORKLOAD_PROFILE = $WorkloadProfile

    & $locust -f "bench\locustfile.py" --headless `
        -u "$Users" -r "$SpawnRate" -t $WarmupDuration `
        --host "http://127.0.0.1"

    if ($LASTEXITCODE -ne 0) {
        throw "Warm-up failed for $($target.Name). Exit code: $LASTEXITCODE"
    }
}
Write-Host "`nWarm-up completed. Starting measured repetitions."
for ($run = 1; $run -le $Runs; $run++) {
    Write-Host "`n========== REPETITION $run / $Runs =========="

    $runTargets = @($targets | Get-Random -Count $targets.Count)
    for ($i = 0; $i -lt $runTargets.Count; $i++) {
        $target = $runTargets[$i]
        $prefix = Join-Path $resultDir "r${run}_$($target.Name)"
        $logFile = "${prefix}_console.log"

        $env:TARGET_PORT = "$($target.Port)"
        $env:WORKLOAD_PROFILE = $WorkloadProfile

        Write-Host "`nRunning $($target.Name) on port $($target.Port)..."

        $stdoutFile = "$(Join-Path (Get-Location) $prefix)_stdout.tmp"
        $stderrFile = "$(Join-Path (Get-Location) $prefix)_stderr.tmp"

        $locust = (Get-Command locust).Source
        Write-Host "DEBUG Users=[$Users] SpawnRate=[$SpawnRate] Target=[$($target.Name)]"
        $arguments = @(
            "-f", "bench\locustfile.py",
            "--headless",
            "-u", "$Users",
            "-r", "$SpawnRate",
            "-t", $Duration,
            "--host", "http://127.0.0.1",
            "--csv", $prefix,
            "--csv-full-history"
        )

        $resourceFile = "${prefix}_resources.csv"
        $samplerScript = Join-Path (Get-Location) "bench\sample_resources.ps1"

        $sampler = Start-Process -FilePath "powershell.exe" -PassThru -ArgumentList @(
            "-NoProfile", "-ExecutionPolicy", "Bypass",
            "-File", $samplerScript,
            "-StaticPid", "$staticPid",
            "-MlPid", "$mlPid",
            "-OutputCsv", (Join-Path (Get-Location) $resourceFile)
        )

        try {
            $resourceReady = $false
            for ($wait = 0; $wait -lt 10; $wait++) {
                if ((Test-Path $resourceFile) -and (Get-Item $resourceFile).Length -gt 63) {
                    $resourceReady = $true
                    break
                }
                if (-not (Get-Process -Id $sampler.Id -ErrorAction SilentlyContinue)) {
                    break
                }
                Start-Sleep -Seconds 1
            }

            if (-not $resourceReady) {
                throw "Resource sampler failed to produce samples for $($target.Name), repetition $run. Check $resourceFile"
            }
            $process = Start-Process -FilePath $locust `
                -ArgumentList $arguments `
                -NoNewWindow -Wait -PassThru `
                -RedirectStandardOutput $stdoutFile `
                -RedirectStandardError $stderrFile
        }
        finally {
            if ($sampler -and (Get-Process -Id $sampler.Id -ErrorAction SilentlyContinue)) {
                Stop-Process -Id $sampler.Id -Force
            }
        }

        @(
            Get-Content $stdoutFile
            Get-Content $stderrFile
        ) | Set-Content -Path $logFile

        Get-Content $logFile

        Remove-Item $stdoutFile, $stderrFile -ErrorAction SilentlyContinue

        $exitCode = $process.ExitCode
        if ($exitCode -ne 0) {
            throw "Locust failed for $($target.Name), repetition $run. Exit code: $exitCode"
        }
        Write-Host "Completed: $($target.Name)"

        if ($CooldownSeconds -gt 0 -and ($run -lt $Runs -or $i -lt $targets.Count - 1)) {
            Start-Sleep -Seconds $CooldownSeconds
        }
    }
}

Remove-Item Env:\TARGET_PORT -ErrorAction SilentlyContinue
Remove-Item Env:\WORKLOAD_PROFILE -ErrorAction SilentlyContinue

Write-Host "`nAll benchmark runs completed."
Write-Host "Results: $resultDir"
