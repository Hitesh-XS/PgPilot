param(
    [int]$Runs = 3,
    [int]$Users = 8,
    [int]$SpawnRate = 1,
    [string]$Duration = "45s",
    [int]$CooldownSeconds = 10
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

$stamp = Get-Date -Format "yyyyMMdd_HHmmss"
$resultDir = "bench\results\comparison_$stamp"
New-Item -ItemType Directory -Path $resultDir -Force | Out-Null

Write-Host "`nResults folder: $resultDir"
Write-Host "Runs: $Runs | Users: $Users | Duration: $Duration"
Write-Host "Order rotates each repetition."

for ($run = 1; $run -le $Runs; $run++) {
    Write-Host "`n========== REPETITION $run / $Runs =========="

    for ($i = 0; $i -lt $targets.Count; $i++) {
        $target = $targets[($i + $run - 1) % $targets.Count]
        $prefix = Join-Path $resultDir "r${run}_$($target.Name)"
        $logFile = "${prefix}_console.log"

        $env:TARGET_PORT = "$($target.Port)"
        $env:WORKLOAD_PROFILE = "report"

        Write-Host "`nRunning $($target.Name) on port $($target.Port)..."

        $stdoutFile = "$(Join-Path (Get-Location) $prefix)_stdout.tmp"
        $stderrFile = "$(Join-Path (Get-Location) $prefix)_stderr.tmp"

        $locust = (Get-Command locust).Source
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

        $process = Start-Process -FilePath $locust `
            -ArgumentList $arguments `
            -NoNewWindow -Wait -PassThru `
            -RedirectStandardOutput $stdoutFile `
            -RedirectStandardError $stderrFile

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





