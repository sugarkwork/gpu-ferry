param(
  [Parameter(Mandatory=$true)][string]$HostName,
  [int]$Port = 22,
  [string]$User = 'root',
  [string]$Key = "$HOME/.ssh/vps.key",
  [string]$RemotePath = '/usr/local/bin/gpu-ferry'
)

$ErrorActionPreference = 'Stop'
$Root = Split-Path -Parent $PSScriptRoot
$Bin = Join-Path $Root 'bin\gpu-ferry-linux-amd64'
if (-not (Test-Path -LiteralPath $Bin)) {
  & (Join-Path $PSScriptRoot 'build.ps1')
}

scp -i $Key -P $Port $Bin "${User}@${HostName}:/tmp/gpu-ferry"
ssh -i $Key -p $Port "${User}@${HostName}" "install -m 0755 /tmp/gpu-ferry $RemotePath && $RemotePath version"
