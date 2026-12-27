$end = (Get-Date).AddSeconds(35)
"timestamp,cpu_percent" | Set-Content "bench\gate2_cpu_2qps_20261227.csv"
while ((Get-Date) -lt $end) {
    $timestamp = (Get-Date).ToString("o")
    $value = docker stats --no-stream --format "{{.CPUPerc}}" pgpilot-pg-replica1-1
    "$timestamp,$($value.Trim().Replace("%",""))" |
        Add-Content "bench\gate2_cpu_2qps_20261227.csv"
    Start-Sleep -Seconds 1
}
