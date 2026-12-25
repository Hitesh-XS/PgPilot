param(
    [int]$StaticPid,
    [int]$MlPid,
    [string]$OutputCsv,
    [int]$IntervalSeconds = 1
)

$containers = @(
    "pgpilot-pg-primary-1",
    "pgpilot-pg-replica1-1",
    "pgpilot-pg-replica2-1"
)

$processes = @(
    @{ Name = "static_proxy"; Id = $StaticPid },
    @{ Name = "ml_proxy"; Id = $MlPid }
)

"Timestamp,Component,DockerCPUPercent,ProcessCPUSeconds,Memory" |
    Set-Content -Path $OutputCsv

while ($true) {
    $timestamp = (Get-Date).ToString("o")

    $docker = docker stats --no-stream --format "{{.Name}},{{.CPUPerc}},{{.MemUsage}}" @containers 2>$null

    foreach ($line in $docker) {
        $parts = $line -split ",", 3
        if ($parts.Count -eq 3) {
            [pscustomobject]@{
                Timestamp = $timestamp
                Component = $parts[0]
                DockerCPUPercent = ($parts[1] -replace '%','')
                ProcessCPUSeconds = ""
                Memory = $parts[2]
            } | Export-Csv -Path $OutputCsv -Append -NoTypeInformation
        }
    }

    foreach ($entry in $processes) {
        try {
            $p = Get-Process -Id $entry.Id -ErrorAction Stop
            [pscustomobject]@{
                Timestamp = $timestamp
                Component = $entry.Name
                DockerCPUPercent = ""
                ProcessCPUSeconds = $p.CPU
                Memory = $p.WorkingSet64
            } | Export-Csv -Path $OutputCsv -Append -NoTypeInformation
        } catch {}
    }

    Start-Sleep -Seconds $IntervalSeconds
}
