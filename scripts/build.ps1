$ErrorActionPreference = 'Stop'
$Root = Split-Path -Parent $PSScriptRoot
$Go = Join-Path $Root '.tools\go\bin\go.exe'
if (-not (Test-Path -LiteralPath $Go)) {
  throw "Go not found at $Go"
}

New-Item -ItemType Directory -Force -Path (Join-Path $Root 'bin') | Out-Null
Push-Location $Root
try {
  & $Go mod tidy
  & $Go build -o (Join-Path $Root 'bin\gpu-ferry.exe') .\cmd\gpu-ferry
  $env:GOOS = 'linux'
  $env:GOARCH = 'amd64'
  & $Go build -o (Join-Path $Root 'bin\gpu-ferry-linux-amd64') .\cmd\gpu-ferry
}
finally {
  Pop-Location
  Remove-Item Env:\GOOS -ErrorAction SilentlyContinue
  Remove-Item Env:\GOARCH -ErrorAction SilentlyContinue
}
