$path = "bench\gate2_cpu_2qpsb_20261227.csv"
"timestamp,cpu_percent,usage_usec" | Set-Content $path

$previousUsage = $null
$previousTime = $null
$end = (Get-Date).AddSeconds(36)

while ((Get-Date) -lt $end) {
    $now = [DateTimeOffset]::Now
    $lines = docker exec pgpilot-pg-replica1-1 sh -c "cat /sys/fs/cgroup/cpu.stat"
    $line = $lines | Where-Object { $_ -match '^usage_usec\s+' } | Select-Object -First 1

    if ($line -match '^usage_usec\s+(\d+)') {
        $usage = [double]$Matches[1]
        $cpu = ""

        if ($null -ne $previousUsage) {
            $elapsed = ($now - $previousTime).TotalMilliseconds * 1000
            if ($elapsed -gt 0) {
                $cpu = [math]::Round((($usage - $previousUsage) / $elapsed) * 100, 2)
            }
        }

        "$($now.ToString('o')),$cpu,$usage" | Add-Content $path
        $previousUsage = $usage
        $previousTime = $now
    }

    Start-Sleep -Milliseconds 700
}
