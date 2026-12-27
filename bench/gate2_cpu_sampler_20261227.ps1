$end = (Get-Date).AddSeconds(35)
"timestamp,cpu_percent" | Set-Content "bench\gate2_cpu_live_20261227.csv"

while ((Get-Date) -lt $end) {
    $timestamp = (Get-Date).ToString("o")
    $value = docker stats --no-stream --format "{{.CPUPerc}}" pgpilot-pg-replica1-1
    $value = $value.Trim().Replace("%", "")
    "$timestamp,$value" | Add-Content "bench\gate2_cpu_live_20261227.csv"
    Start-Sleep -Seconds 1
}
Get-Content "bench\gate2_cpu_live_20261227.csv"
