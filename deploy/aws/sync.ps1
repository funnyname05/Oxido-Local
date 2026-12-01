param(
  [Parameter(Mandatory = $true)][string]$KeyPath,
  [Parameter(Mandatory = $true)][string]$Server,
  [string]$User = "ec2-user",
  [string]$RemoteDir = "/home/ec2-user/oxido"
)

# Empaqueta el proyecto (sin node_modules, .git, dist ni .env) y lo sube por scp.
# No borra .env.prod que ya exista en el servidor.
#
#   .\sync.ps1 -KeyPath C:\ruta\llave.pem -Server 3.82.1.10
$ErrorActionPreference = "Stop"

# deploy/aws -> deploy -> raiz del repo
$repo = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$tar = Join-Path $env:TEMP "oxido-deploy.tar.gz"
if (Test-Path $tar) { Remove-Item $tar -Force }

& tar -czf $tar `
  --exclude=node_modules `
  --exclude=.git `
  --exclude=dist `
  --exclude=dist-ssr `
  --exclude=.env `
  "--exclude=*.log" `
  --exclude=Backend `
  --exclude=rust_tiendaa `
  -C $repo .
if ($LASTEXITCODE -ne 0) { throw "tar fallo" }

& ssh -i $KeyPath "$User@$Server" "mkdir -p '$RemoteDir'"
if ($LASTEXITCODE -ne 0) { throw "ssh fallo" }

& scp -i $KeyPath $tar "$User@$Server`:$RemoteDir/oxido.tar.gz"
if ($LASTEXITCODE -ne 0) { throw "scp fallo" }

& ssh -i $KeyPath "$User@$Server" "cd '$RemoteDir' && tar -xzf oxido.tar.gz && rm oxido.tar.gz && ls -1"
if ($LASTEXITCODE -ne 0) { throw "descompresion fallo" }

Write-Host "Proyecto subido a $User@$Server`:$RemoteDir" -ForegroundColor Green
