param(
  [Parameter(Mandatory = $true)][string]$KeyPath,
  [Parameter(Mandatory = $true)][string]$Server,
  [string]$User = "ec2-user",
  [string]$RemoteDir = "/home/ec2-user/oxido",
  [string]$EnvFile = ""
)

# Sube el frontend LOCAL (rust_tiendaa + deploy/aws/frontend) a la EC2 y lo
# construye con Caddy. No clona el repo del frontend: usa exactamente la copia
# que tenes en tu PC.
#
#   .\deploy-frontend.ps1 -KeyPath .\deploy\aws\keys\oxido-key.pem -Server 54.1.2.3
#
# Requiere que provision-all.ps1 haya generado deploy/aws/frontend/.env.frontend
# y que la EC2 ya tenga Docker (cloud-init).
$ErrorActionPreference = "Stop"

$frontendDir = Join-Path $PSScriptRoot "frontend"
if (-not $EnvFile) { $EnvFile = Join-Path $frontendDir ".env.frontend" }
if (-not (Test-Path $EnvFile)) {
  throw "Falta $EnvFile. Generalo con provision-all.ps1."
}
$repo = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)

# Si la IP se reutilizo despues de un reset del lab, la host key vieja rompe SSH.
& ssh-keygen -R $Server 2>$null | Out-Null

$sshArgs = @(
  "-i", $KeyPath,
  "-o", "StrictHostKeyChecking=accept-new",
  "-o", "ConnectTimeout=10",
  "-o", "LogLevel=ERROR",
  "$User@$Server"
)

Write-Host "Esperando cloud-init y Docker en $Server..." -ForegroundColor Cyan
$ready = $false
for ($i = 0; $i -lt 30; $i++) {
  & ssh @sshArgs "test -f /var/log/oxido-cloud-init.log && docker --version >/dev/null 2>&1"
  if ($LASTEXITCODE -eq 0) { $ready = $true; break }
  Start-Sleep -Seconds 10
}
if (-not $ready) {
  throw "La EC2 no quedo lista. Revisa /var/log/cloud-init-output.log por SSH."
}

$tar = Join-Path $env:TEMP "oxido-frontend.tar.gz"
if (Test-Path $tar) { Remove-Item $tar -Force }

Write-Host "Empaquetando frontend local..." -ForegroundColor Cyan
& tar -czf $tar `
  --exclude=node_modules `
  --exclude=.git `
  --exclude=dist `
  --exclude=dist-ssr `
  --exclude=.env `
  --exclude=.env.frontend `
  "--exclude=*.log" `
  -C $repo `
  rust_tiendaa deploy/aws/frontend .dockerignore
if ($LASTEXITCODE -ne 0) { throw "tar fallo" }

& ssh @sshArgs "mkdir -p '$RemoteDir'"
if ($LASTEXITCODE -ne 0) { throw "ssh fallo" }

& scp -i $KeyPath -o StrictHostKeyChecking=accept-new "$tar" "$User@$Server`:$RemoteDir/oxido-frontend.tar.gz"
if ($LASTEXITCODE -ne 0) { throw "scp del tar fallo" }

& ssh @sshArgs "cd '$RemoteDir' && tar -xzf oxido-frontend.tar.gz && rm oxido-frontend.tar.gz"
if ($LASTEXITCODE -ne 0) { throw "No se pudo descomprimir en la EC2" }

& scp -i $KeyPath -o StrictHostKeyChecking=accept-new "$EnvFile" "$User@$Server`:$RemoteDir/deploy/aws/frontend/.env.frontend"
if ($LASTEXITCODE -ne 0) { throw "scp de .env.frontend fallo" }

Write-Host "Construyendo y levantando Caddy (puede tardar varios minutos)..." -ForegroundColor Cyan
& ssh @sshArgs "cd '$RemoteDir/deploy/aws/frontend' && docker compose --env-file .env.frontend -f docker-compose.frontend.yml up -d --build"
if ($LASTEXITCODE -ne 0) { throw "docker compose fallo. Revisa los logs por SSH." }

& ssh @sshArgs "cd '$RemoteDir/deploy/aws/frontend' && docker compose --env-file .env.frontend -f docker-compose.frontend.yml ps"

$site = (Get-Content $EnvFile | Where-Object { $_ -match '^SITE_ADDRESS=' } | Select-Object -First 1) -replace '^SITE_ADDRESS=', ''

Write-Host ""
Write-Host "Frontend desplegado: https://$site" -ForegroundColor Green
Write-Host "El primer certificado de Caddy puede tardar 30-60 s." -ForegroundColor Yellow
Write-Host "Logs:"
Write-Host "  ssh -i `"$KeyPath`" $User@$Server `"cd $RemoteDir/deploy/aws/frontend && docker compose --env-file .env.frontend -f docker-compose.frontend.yml logs -f frontend`""
