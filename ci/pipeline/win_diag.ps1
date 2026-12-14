# TEMPORARY (triage): read-only facts about the Windows CI host and container.
$ErrorActionPreference = 'Continue'
function Try-Run($name, $block) {
    Write-Host "DIAG === $name"
    try { & $block | Out-String -Width 200 | ForEach-Object { $_.TrimEnd() } | Write-Host }
    catch { Write-Host "DIAG $name failed: $($_.Exception.Message)" }
}
Try-Run 'os' { Get-CimInstance Win32_OperatingSystem | Select-Object Caption, Version, BuildNumber }
Try-Run 'cpu' { Get-CimInstance Win32_Processor | Select-Object Name, NumberOfLogicalProcessors }
Try-Run 'defender status' { Get-MpComputerStatus | Select-Object AMServiceEnabled, AntivirusEnabled, RealTimeProtectionEnabled, OnAccessProtectionEnabled, AMProductVersion }
Try-Run 'defender exclusions' { Get-MpPreference | Select-Object ExclusionPath, ExclusionProcess, DisableRealtimeMonitoring }
Try-Run 'defender service' { Get-Service WinDefend, Sense, WdFilter -ErrorAction SilentlyContinue | Select-Object Name, Status, StartType }
Try-Run 'defender process' { Get-Process MsMpEng -ErrorAction SilentlyContinue | Select-Object Name, Id, CPU }
Try-Run 'filter drivers' { fltmc filters }
Try-Run 'docker version' { docker version --format '{{.Server.Version}} os={{.Server.Os}}' }
Try-Run 'docker info' { docker info --format 'isolation={{.Isolation}} driver={{.Driver}} root={{.DockerRootDir}} kernel={{.KernelVersion}} osversion={{.OSVersion}}' }
Try-Run 'this container' { docker ps --format '{{.ID}} {{.Image}} {{.Status}}' }
exit 0
