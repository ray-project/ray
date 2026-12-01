# TEMPORARY, for the Windows Server 2022 experimental-queue test only.
#
# The 2022 AMI has Docker 29, which on Windows cannot resolve the special
# `host-gateway` name unless the daemon is told the address. wanda passes
# `--add-host rayci.localhost:host-gateway` to every image build, so builds with
# a RUN step fail with "unable to derive the IP value for host-gateway".
# The Server 2019 AMI has Docker 24, which does not need this.
$path = 'C:\ProgramData\docker\config\daemon.json'
$cfg = Get-Content $path -Raw | ConvertFrom-Json
if (-not $cfg.'host-gateway-ip') {
    $gw = (Get-HnsNetwork | Where-Object Name -eq 'nat').Subnets.GatewayAddress
    $cfg | Add-Member -NotePropertyName 'host-gateway-ip' -NotePropertyValue $gw -Force
    $cfg | ConvertTo-Json | Set-Content $path -Encoding ascii
    Restart-Service docker
    Start-Sleep 8
    Write-Output "Set docker host-gateway-ip to $gw"
}
docker version --format 'docker server {{.Server.Version}}'
