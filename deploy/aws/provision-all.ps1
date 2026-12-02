param(
  [string]$Region = "us-east-1",
  [string]$AvailabilityZone = "",
  [string]$BackendInstanceType = "t3.medium",
  [string]$FrontendInstanceType = "t3.micro",
  [int]$BackendVolumeGB = 30,
  [int]$FrontendVolumeGB = 8,
  [string]$KeyName = "oxido-key",
  [string]$RepoUrl = "https://github.com/funnyname05/Oxido-Local.git",
  [string]$VpcCidr = "10.20.0.0/16",
  [string]$FrontendSubnetCidr = "10.20.1.0/24",
  [string]$BackendSubnetCidr = "10.20.2.0/24",
  [string]$SshLocation = "",
  [string]$Domain = "",
  [string]$AmiId = "",
  [string]$InstanceProfileName = "",
  [string]$AzureClientId = "",
  [string]$AzureTenantId = "",
  [string]$AzureApiScope = "",
  [switch]$SkipEip
)

# Provisiona el escenario de 2 EC2 para la demo:
#
#   VPC propia 10.20.0.0/16
#   ├── subred frontend (misma AZ) -> EC2 frontend + Elastic IP (80/443)
#   └── subred backend  (misma AZ) -> EC2 backend (3000 solo desde el SG frontend)
#
# No crea roles IAM: si querés SSM, pasá -InstanceProfileName LabInstanceProfile
# (en AWS Academy el instance profile suele llamarse asi; LabRole es el rol).
#
# Requiere AWS CLI con credenciales validas (AWS Academy -> Learner Lab -> AWS Details).
#
#   .\provision-all.ps1
#   .\provision-all.ps1 -Domain app.midominio.com
#   .\provision-all.ps1 -FrontendInstanceType t3.small   # si el build de Vite se queda sin RAM
#
# Si PowerShell bloquea el script por la execution policy:
#   powershell -NoProfile -ExecutionPolicy Bypass -File .\provision-all.ps1
$ErrorActionPreference = "Stop"

function AwsRun([string[]]$AwsArgs) {
  # Ejecuta AWS CLI sin que un mensaje en stderr dispare ErrorActionPreference=Stop.
  # stderr se guarda aparte para poder mostrar el error real si el comando falla.
  $prev = $ErrorActionPreference
  $ErrorActionPreference = "Continue"
  $errFile = [System.IO.Path]::GetTempFileName()
  try {
    $out = & aws @AwsArgs 2>$errFile
    $code = $LASTEXITCODE
    $err = (Get-Content $errFile -Raw -ErrorAction SilentlyContinue)
  } finally {
    $ErrorActionPreference = $prev
    Remove-Item $errFile -Force -ErrorAction SilentlyContinue
  }
  return [pscustomobject]@{
    Code = $code
    Out  = (($out | Out-String).Trim())
    Err  = ("$err").Trim()
  }
}

function AwsText([string[]]$AwsArgs) {
  $r = AwsRun $AwsArgs
  if ($r.Code -ne 0) {
    throw "Fallo: aws $($AwsArgs -join ' ')`n$($r.Err)"
  }
  return $r.Out
}

function Invoke-AwsQuiet([string[]]$AwsArgs) {
  return (AwsRun $AwsArgs).Code
}

function Assert-Aws {
  param([string[]]$AwsArgs, [string]$What)
  $r = AwsRun $AwsArgs
  if ($r.Code -ne 0) {
    throw "$What`n  Comando: aws $($AwsArgs -join ' ')`n$($r.Err)"
  }
  return $r.Out
}

function ToFileUri([string]$Path) {
  return "file://" + ($Path -replace '\\', '/')
}

function Add-OxidoTags([string]$ResourceId, [string]$Name) {
  Invoke-AwsQuiet @("ec2", "create-tags", "--region", $Region,
    "--resources", $ResourceId,
    "--tags", "Key=Name,Value=$Name", "Key=Project,Value=oxido") | Out-Null
}

# ---------------------------------------------------------------- preflight --
Write-Host "== Preflight ==" -ForegroundColor Cyan

if (-not (Get-Command aws -ErrorAction SilentlyContinue)) {
  throw "No encuentro el AWS CLI en PATH."
}

$identity = AwsRun @("sts", "get-caller-identity", "--region", $Region)
if ($identity.Code -ne 0) {
  throw "AWS CLI sin credenciales validas. En AWS Academy: Learner Lab -> AWS Details -> AWS CLI, y pega las credenciales en ~/.aws/credentials."
}
Write-Host "Credenciales OK." -ForegroundColor DarkGray

# AZ: usar una donde existan los dos tipos de instancia.
$az = $AvailabilityZone
if (-not $az) {
  $offerings = AwsRun @("ec2", "describe-instance-type-offerings", "--region", $Region,
    "--location-type", "availability-zone",
    "--filters", "Name=instance-type,Values=$BackendInstanceType,$FrontendInstanceType",
    "--query", "InstanceTypeOfferings[].[InstanceType,Location]", "--output", "json")
  if ($offerings.Code -eq 0 -and $offerings.Out) {
    # Ojo: en PowerShell 5.1 no envolver en @(...): ConvertFrom-Json ya
    # devuelve el arreglo completo y @(...) lo dejaria como un solo elemento.
    $pairs = $offerings.Out | ConvertFrom-Json
    $byAz = @{}
    foreach ($p in $pairs) {
      $type = [string]$p[0]
      $loc = [string]$p[1]
      if (-not $byAz.ContainsKey($loc)) { $byAz[$loc] = @{} }
      $byAz[$loc][$type] = $true
    }
    $candidates = @($byAz.Keys | Where-Object {
        $byAz[$_].ContainsKey($BackendInstanceType) -and $byAz[$_].ContainsKey($FrontendInstanceType)
      })
    if ($candidates.Count -gt 0) { $az = $candidates[0] }
  }
  if (-not $az) {
    $az = AwsText @("ec2", "describe-availability-zones", "--region", $Region,
      "--filters", "Name=state,Values=available",
      "--query", "AvailabilityZones[0].ZoneName", "--output", "text")
    Write-Warning "No pude confirmar que $BackendInstanceType y $FrontendInstanceType coexistan en una AZ; uso $az."
  }
}
Write-Host "AZ: $az" -ForegroundColor DarkGray

# Cuota de vCPU (2 + 2). Si la llamada esta bloqueada, solo se avisa.
$quota = AwsRun @("service-quotas", "get-service-quota", "--region", $Region,
  "--service-code", "ec2", "--quota-code", "L-1216C47A",
  "--query", "Quota.Value", "--output", "text")
if ($quota.Code -eq 0 -and $quota.Out -match '^[0-9.]+$') {
  $vcpus = [double]$quota.Out
  if ($vcpus -lt 4) { throw "La cuota de vCPU on-demand es $vcpus; se necesitan al menos 4 (2 + 2)." }
  Write-Host "Cuota vCPU on-demand: $vcpus" -ForegroundColor DarkGray
} else {
  Write-Warning "No pude verificar la cuota de vCPU on-demand; sigo igual."
}

if ($InstanceProfileName) {
  if ($InstanceProfileName -eq "LabRole") {
    throw "LabRole es el rol. El instance profile de AWS Academy suele ser 'LabInstanceProfile'."
  }
  if ((Invoke-AwsQuiet @("iam", "get-instance-profile", "--instance-profile-name", $InstanceProfileName)) -ne 0) {
    Write-Warning "No pude verificar el instance profile '$InstanceProfileName'. run-instances fallara si no existe o no se puede pasar."
  } else {
    Write-Host "Instance profile: $InstanceProfileName" -ForegroundColor DarkGray
  }
}

# No duplicar recursos: si ya hay algo de oxido, hay que limpiar primero.
$existingInstances = AwsRun @("ec2", "describe-instances", "--region", $Region,
  "--filters", "Name=tag:Project,Values=oxido", "Name=instance-state-name,Values=pending,running,stopping,stopped",
  "--query", "Reservations[].Instances[].InstanceId", "--output", "text")
if ($existingInstances.Code -eq 0 -and $existingInstances.Out) {
  throw "Ya existen instancias de oxido ($($existingInstances.Out)). Ejecuta destroy.ps1 antes de volver a provisionar."
}

$existingVpc = AwsRun @("ec2", "describe-vpcs", "--region", $Region,
  "--filters", "Name=tag:Name,Values=oxido-vpc",
  "--query", "Vpcs[].VpcId", "--output", "text")
if ($existingVpc.Code -eq 0 -and $existingVpc.Out) {
  throw "Ya existe la VPC oxido-vpc ($($existingVpc.Out)). Ejecuta destroy.ps1 antes de volver a provisionar."
}

$existingEips = AwsRun @("ec2", "describe-addresses", "--region", $Region,
  "--filters", "Name=tag:Project,Values=oxido",
  "--query", "Addresses[].AllocationId", "--output", "text")
if ($existingEips.Code -eq 0 -and $existingEips.Out) {
  throw "Hay Elastic IPs de oxido sin liberar ($($existingEips.Out)). Ejecuta destroy.ps1 antes de volver a provisionar."
}

# IP de origen para SSH.
if (-not $SshLocation) {
  try {
    $publicIp = (Invoke-RestMethod "https://checkip.amazonaws.com" -TimeoutSec 15).Trim()
    $SshLocation = "$publicIp/32"
  } catch {
    throw "No pude detectar tu IP publica. Pasa -SshLocation x.x.x.x/32."
  }
} elseif ($SshLocation -notmatch "/") {
  $SshLocation = "$SshLocation/32"
}
Write-Host "SSH permitido desde: $SshLocation" -ForegroundColor DarkGray

if (-not $AmiId) {
  $AmiId = AwsText @("ssm", "get-parameter", "--region", $Region,
    "--name", "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64",
    "--query", "Parameter.Value", "--output", "text")
}

# Key pair: se reutiliza si ya existe y el .pem esta en disco.
$keyDir = Join-Path $PSScriptRoot "keys"
New-Item -ItemType Directory -Force -Path $keyDir | Out-Null
$keyPath = Join-Path $keyDir "$KeyName.pem"

if ((Invoke-AwsQuiet @("ec2", "describe-key-pairs", "--region", $Region, "--key-names", $KeyName)) -ne 0) {
  $material = AwsText @("ec2", "create-key-pair", "--region", $Region,
    "--key-name", $KeyName, "--query", "KeyMaterial", "--output", "text")
  $material = $material -replace "`r`n", "`n"
  [System.IO.File]::WriteAllText($keyPath, $material)
  icacls $keyPath /inheritance:r /grant:r "$($env:USERNAME):(R)" | Out-Null
  Write-Host "Key pair creado: $keyPath" -ForegroundColor Green
} else {
  if (-not (Test-Path $keyPath)) {
    throw "El key pair '$KeyName' existe en AWS pero no esta el .pem en $keyPath. Usa -KeyName otro-nombre."
  }
  Write-Host "Key pair existente: $keyPath" -ForegroundColor Yellow
}

$cloudInit = Get-Content (Join-Path $PSScriptRoot "cloud-init.sh") -Raw
$cloudInit = $cloudInit.Replace("__REPO_URL__", $RepoUrl) -replace "`r`n", "`n"

# ---------------------------------------------------------------- red --------
Write-Host "== Creando VPC, subredes y salida a internet ==" -ForegroundColor Cyan

$vpcId = AwsText @("ec2", "create-vpc", "--region", $Region,
  "--cidr-block", $VpcCidr, "--query", "Vpc.VpcId", "--output", "text")
Add-OxidoTags $vpcId "oxido-vpc"
Invoke-AwsQuiet @("ec2", "modify-vpc-attribute", "--region", $Region, "--vpc-id", $vpcId, "--enable-dns-support") | Out-Null
Invoke-AwsQuiet @("ec2", "modify-vpc-attribute", "--region", $Region, "--vpc-id", $vpcId, "--enable-dns-hostnames") | Out-Null
Write-Host "VPC: $vpcId ($VpcCidr)" -ForegroundColor Green

$frontendSubnetId = AwsText @("ec2", "create-subnet", "--region", $Region,
  "--vpc-id", $vpcId, "--cidr-block", $FrontendSubnetCidr, "--availability-zone", $az,
  "--query", "Subnet.SubnetId", "--output", "text")
Add-OxidoTags $frontendSubnetId "oxido-frontend-subnet"
Invoke-AwsQuiet @("ec2", "modify-subnet-attribute", "--region", $Region,
  "--subnet-id", $frontendSubnetId, "--map-public-ip-on-launch") | Out-Null

$backendSubnetId = AwsText @("ec2", "create-subnet", "--region", $Region,
  "--vpc-id", $vpcId, "--cidr-block", $BackendSubnetCidr, "--availability-zone", $az,
  "--query", "Subnet.SubnetId", "--output", "text")
Add-OxidoTags $backendSubnetId "oxido-backend-subnet"
Invoke-AwsQuiet @("ec2", "modify-subnet-attribute", "--region", $Region,
  "--subnet-id", $backendSubnetId, "--map-public-ip-on-launch") | Out-Null
Write-Host "Subredes: $frontendSubnetId / $backendSubnetId ($az)" -ForegroundColor Green

$igwId = AwsText @("ec2", "create-internet-gateway", "--region", $Region,
  "--query", "InternetGateway.InternetGatewayId", "--output", "text")
Add-OxidoTags $igwId "oxido-igw"
Assert-Aws -AwsArgs @("ec2", "attach-internet-gateway", "--region", $Region,
  "--internet-gateway-id", $igwId, "--vpc-id", $vpcId) -What "No pude adjuntar el Internet Gateway" | Out-Null
Write-Host "Internet Gateway: $igwId" -ForegroundColor Green

$rtId = AwsText @("ec2", "create-route-table", "--region", $Region,
  "--vpc-id", $vpcId, "--query", "RouteTable.RouteTableId", "--output", "text")
Add-OxidoTags $rtId "oxido-rt"
Assert-Aws -AwsArgs @("ec2", "create-route", "--region", $Region,
  "--route-table-id", $rtId, "--destination-cidr-block", "0.0.0.0/0",
  "--gateway-id", $igwId) -What "No pude crear la ruta a internet" | Out-Null
Assert-Aws -AwsArgs @("ec2", "associate-route-table", "--region", $Region,
  "--route-table-id", $rtId, "--subnet-id", $frontendSubnetId) -What "No pude asociar la route table al frontend" | Out-Null
Assert-Aws -AwsArgs @("ec2", "associate-route-table", "--region", $Region,
  "--route-table-id", $rtId, "--subnet-id", $backendSubnetId) -What "No pude asociar la route table al backend" | Out-Null
Write-Host "Route table: $rtId (0.0.0.0/0 -> IGW)" -ForegroundColor Green

# ---------------------------------------------------------------- seguridad --
Write-Host "== Creando Security Groups ==" -ForegroundColor Cyan

$frontendSgId = AwsText @("ec2", "create-security-group", "--region", $Region,
  "--group-name", "oxido-frontend-sg", "--description", "Frontend: 80/443 publico y SSH restringido",
  "--vpc-id", $vpcId, "--query", "GroupId", "--output", "text")
Add-OxidoTags $frontendSgId "oxido-frontend-sg"
Assert-Aws -AwsArgs @("ec2", "authorize-security-group-ingress", "--region", $Region,
  "--group-id", $frontendSgId, "--protocol", "tcp", "--port", "22", "--cidr", $SshLocation) -What "No pude abrir SSH en el SG del frontend" | Out-Null
Assert-Aws -AwsArgs @("ec2", "authorize-security-group-ingress", "--region", $Region,
  "--group-id", $frontendSgId, "--protocol", "tcp", "--port", "80", "--cidr", "0.0.0.0/0") -What "No pude abrir el puerto 80" | Out-Null
Assert-Aws -AwsArgs @("ec2", "authorize-security-group-ingress", "--region", $Region,
  "--group-id", $frontendSgId, "--protocol", "tcp", "--port", "443", "--cidr", "0.0.0.0/0") -What "No pude abrir el puerto 443" | Out-Null
Write-Host "SG frontend: $frontendSgId (22 desde $SshLocation, 80/443 publicos)" -ForegroundColor Green

$backendSgId = AwsText @("ec2", "create-security-group", "--region", $Region,
  "--group-name", "oxido-backend-sg", "--description", "Backend: 3000 solo desde el SG del frontend",
  "--vpc-id", $vpcId, "--query", "GroupId", "--output", "text")
Add-OxidoTags $backendSgId "oxido-backend-sg"
Assert-Aws -AwsArgs @("ec2", "authorize-security-group-ingress", "--region", $Region,
  "--group-id", $backendSgId, "--protocol", "tcp", "--port", "22", "--cidr", $SshLocation) -What "No pude abrir SSH en el SG del backend" | Out-Null
Assert-Aws -AwsArgs @("ec2", "authorize-security-group-ingress", "--region", $Region,
  "--group-id", $backendSgId, "--protocol", "tcp", "--port", "3000", "--source-group", $frontendSgId) -What "No pude permitir 3000 desde el SG del frontend" | Out-Null
Write-Host "SG backend: $backendSgId (3000 solo desde $frontendSgId)" -ForegroundColor Green

# ---------------------------------------------------------------- instancias -
function Launch-OxidoEc2 {
  param(
    [string]$Name,
    [string]$InstanceType,
    [int]$VolumeGB,
    [string]$SubnetId,
    [string]$SgId
  )

  $runInput = [ordered]@{
    ImageId                  = $AmiId
    InstanceType             = $InstanceType
    KeyName                  = $KeyName
    SubnetId                 = $SubnetId
    SecurityGroupIds         = @($SgId)
    # La IP publica la asigna la subred (map-public-ip-on-launch); asi se crea
    # arriba, no es un parametro valido de run-instances.
    MetadataOptions          = @{ HttpTokens = "required"; HttpEndpoint = "enabled" }
    BlockDeviceMappings      = @(@{
        DeviceName = "/dev/xvda"
        Ebs        = @{ VolumeSize = $VolumeGB; VolumeType = "gp3"; DeleteOnTermination = $true }
      })
    UserData                 = [Convert]::ToBase64String([System.Text.Encoding]::UTF8.GetBytes($cloudInit))
    TagSpecifications        = @(@{
        ResourceType = "instance"
        Tags         = @(
          @{ Key = "Name"; Value = $Name },
          @{ Key = "Project"; Value = "oxido" }
        )
      })
  }
  if ($InstanceProfileName) {
    $runInput["IamInstanceProfile"] = @{ Name = $InstanceProfileName }
  }

  $jsonPath = Join-Path $env:TEMP "oxido-run-$Name.json"
  [System.IO.File]::WriteAllText($jsonPath, ($runInput | ConvertTo-Json -Depth 10 -Compress))

  $id = AwsText @("ec2", "run-instances", "--region", $Region,
    "--cli-input-json", (ToFileUri $jsonPath),
    "--query", "Instances[0].InstanceId", "--output", "text")
  Write-Host "$Name lanzada: $id" -ForegroundColor Green

  if ((Invoke-AwsQuiet @("ec2", "wait", "instance-running", "--region", $Region, "--instance-ids", $id)) -ne 0) {
    throw "$Name no llego a running"
  }
  return $id
}

Write-Host "== Lanzando EC2 ==" -ForegroundColor Cyan
$backendId = Launch-OxidoEc2 -Name "oxido-backend" -InstanceType $BackendInstanceType `
  -VolumeGB $BackendVolumeGB -SubnetId $backendSubnetId -SgId $backendSgId
$frontendId = Launch-OxidoEc2 -Name "oxido-frontend" -InstanceType $FrontendInstanceType `
  -VolumeGB $FrontendVolumeGB -SubnetId $frontendSubnetId -SgId $frontendSgId

$backendPrivateIp = AwsText @("ec2", "describe-instances", "--region", $Region,
  "--instance-ids", $backendId,
  "--query", "Reservations[0].Instances[0].PrivateIpAddress", "--output", "text")
$backendPublicIp = AwsText @("ec2", "describe-instances", "--region", $Region,
  "--instance-ids", $backendId,
  "--query", "Reservations[0].Instances[0].PublicIpAddress", "--output", "text")
$frontendPublicIp = AwsText @("ec2", "describe-instances", "--region", $Region,
  "--instance-ids", $frontendId,
  "--query", "Reservations[0].Instances[0].PublicIpAddress", "--output", "text")

# ---------------------------------------------------------------- EIP --------
$eipNote = ""
if (-not $SkipEip) {
  try {
    $allocJson = AwsText @("ec2", "allocate-address", "--region", $Region,
      "--domain", "vpc", "--query", "{AllocationId:AllocationId,PublicIp:PublicIp}", "--output", "json")
    $alloc = $allocJson | ConvertFrom-Json
    Add-OxidoTags $alloc.AllocationId "oxido-frontend-eip"
    Assert-Aws -AwsArgs @("ec2", "associate-address", "--region", $Region,
      "--instance-id", $frontendId, "--allocation-id", $alloc.AllocationId) -What "No pude asociar la Elastic IP al frontend" | Out-Null
    $frontendPublicIp = $alloc.PublicIp
    Write-Host "Elastic IP: $frontendPublicIp" -ForegroundColor Green
  } catch {
    $eipNote = "No se pudo asignar Elastic IP: $($_.Exception.Message). La IP publica del frontend cambiara al Stop/Start."
    Write-Warning $eipNote
  }
} else {
  $eipNote = "Se omitio la Elastic IP (-SkipEip). La IP publica del frontend cambiara al Stop/Start."
  Write-Warning $eipNote
}

# ---------------------------------------------------------------- .env --------
if ($Domain) {
  if ($Domain -match "://" -or $Domain -match "/") {
    throw "-Domain debe ser solo el host (ej. app.midominio.com), sin https:// ni path."
  }
  $site = $Domain.Trim().TrimEnd(".")
} else {
  if (-not $frontendPublicIp) { throw "No tengo IP publica del frontend para construir el dominio sslip.io." }
  $site = ($frontendPublicIp -replace "\.", "-") + ".sslip.io"
  Write-Warning "Sin -Domain se usa $site (DNS publico gratuito de sslip.io). Para produccion usa un dominio propio con un registro A a la EIP."
}

$repoRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$localEnvPath = Join-Path $repoRoot "rust_tiendaa\.env"
$localEnv = @{}
if (Test-Path $localEnvPath) {
  Get-Content $localEnvPath | ForEach-Object {
    $line = $_.Trim()
    if ($line -and -not $line.StartsWith("#") -and $line.Contains("=")) {
      $idx = $line.IndexOf("=")
      $k = $line.Substring(0, $idx).Trim()
      $v = $line.Substring($idx + 1).Trim().Trim('"').Trim("'")
      $localEnv[$k] = $v
    }
  }
}
if (-not $AzureClientId) { $AzureClientId = $localEnv["VITE_AZURE_CLIENT_ID"] }
if (-not $AzureTenantId) { $AzureTenantId = $localEnv["VITE_AZURE_TENANT_ID"] }
if (-not $AzureApiScope) { $AzureApiScope = $localEnv["VITE_AZURE_API_SCOPE"] }
if (-not $AzureClientId) { throw "Falta el client ID de Entra. Esta en rust_tiendaa/.env o pasalo con -AzureClientId." }
if (-not $AzureTenantId) { throw "Falta el tenant ID de Entra. Esta en rust_tiendaa/.env o pasalo con -AzureTenantId." }
if (-not $AzureApiScope) { throw "Falta el scope del API. Esta en rust_tiendaa/.env o pasalo con -AzureApiScope." }

$frontendDir = Join-Path $PSScriptRoot "frontend"
New-Item -ItemType Directory -Force -Path $frontendDir | Out-Null
$envPath = Join-Path $frontendDir ".env.frontend"
$envLines = @(
  "# Generado por provision-all.ps1 el $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss')",
  "# No se versiona. Regeneralo si cambia la IP privada del backend o el dominio.",
  "SITE_ADDRESS=$site",
  "BACKEND_ORIGIN=${backendPrivateIp}:3000",
  "VITE_AZURE_CLIENT_ID=$AzureClientId",
  "VITE_AZURE_TENANT_ID=$AzureTenantId",
  "VITE_AZURE_REDIRECT_URI=https://$site",
  "VITE_AZURE_API_SCOPE=$AzureApiScope",
  "VITE_API_URL=/api"
)
[System.IO.File]::WriteAllLines($envPath, $envLines, ([System.Text.UTF8Encoding]::new($false)))
Write-Host ".env.frontend escrito: $envPath" -ForegroundColor Green

# ---------------------------------------------------------------- resumen ----
Write-Host ""
Write-Host "==========================================================" -ForegroundColor Cyan
Write-Host " Infraestructura lista" -ForegroundColor Green
Write-Host "==========================================================" -ForegroundColor Cyan
Write-Host "Frontend publico : https://$site"
Write-Host "DNS              : $site -> $frontendPublicIp (registro A)"
Write-Host "Backend privado  : ${backendPrivateIp}:3000 (solo desde el SG del frontend)"
Write-Host "SSH frontend     : ssh -i `"$keyPath`" ec2-user@$frontendPublicIp"
Write-Host "SSH backend      : ssh -i `"$keyPath`" ec2-user@$backendPublicIp"
Write-Host "Instancias       : $frontendId / $backendId"
Write-Host ""
Write-Host "1) Entra ID -> App registration -> Authentication -> Single-page application" -ForegroundColor Yellow
Write-Host "   Agrega EXACTO: https://$site"
Write-Host "   (podes dejar tambien http://localhost:5173)"
Write-Host ""
Write-Host "2) Desplegar el frontend (DESPUES de agregar el redirect URI):" -ForegroundColor Yellow
Write-Host "   .\deploy\aws\deploy-frontend.ps1 -KeyPath `"$keyPath`" -Server $frontendPublicIp"
Write-Host ""
Write-Host "3) Desplegar el backend:" -ForegroundColor Yellow
Write-Host "   ssh -i `"$keyPath`" ec2-user@$backendPublicIp"
Write-Host "   cd ~/oxido/deploy/aws"
Write-Host "   cp .env.prod.example .env.prod && vi .env.prod"
Write-Host "   docker compose --env-file .env.prod -f docker-compose.prod.yml up -d --build"
Write-Host "   docker compose --env-file .env.prod -f docker-compose.prod.yml exec backend node ../kafka-local/kafka/admin/setup.js"
Write-Host ""
Write-Host "Limpiar TODO: .\deploy\aws\destroy.ps1" -ForegroundColor DarkGray
Write-Host "Costo: EC2 + EBS + IPv4. Stop corta el computo, no el EBS." -ForegroundColor DarkGray
if ($eipNote) { Write-Host "Aviso: $eipNote" -ForegroundColor Yellow }
