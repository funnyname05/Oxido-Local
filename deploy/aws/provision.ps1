param(
  [string]$Region = "us-east-1",
  [string]$InstanceType = "t3.medium",
  [string]$KeyName = "oxido-key",
  [string]$Name = "oxido-backend",
  [int]$VolumeGB = 30,
  [string]$RepoUrl = "https://github.com/funnyname05/Oxido-Local.git",
  [string]$SshLocation = "",
  [switch]$NoSsh,
  [string]$InstanceProfileName = "",
  [string]$AmiId = ""
)

# Crea key pair, security group y EC2 con user-data (Docker + clonado del repo).
# Requiere AWS CLI con credenciales validas (AWS Academy -> AWS Details).
#
#   .\provision.ps1
#   .\provision.ps1 -Region us-east-1 -InstanceType t3.medium
#   .\provision.ps1 -NoSsh -InstanceProfileName oxido-ssm   # acceso solo por SSM
#
# Si PowerShell bloquea el script por la execution policy:
#   powershell -NoProfile -ExecutionPolicy Bypass -File .\provision.ps1
$ErrorActionPreference = "Stop"

if ($NoSsh -and -not $InstanceProfileName) {
  throw "-NoSsh requiere -InstanceProfileName (rol con AmazonSSMManagedInstanceCore) para poder entrar por SSM."
}

function AwsRun([string[]]$awsArgs) {
  # Ejecuta AWS CLI sin que un mensaje en stderr dispare ErrorActionPreference=Stop.
  # Devuelve @{ Code; Out } para poder consultar el exit code sin excepciones raras.
  $prev = $ErrorActionPreference
  $ErrorActionPreference = "Continue"
  try {
    $out = & aws @awsArgs 2>$null
    $code = $LASTEXITCODE
  } finally {
    $ErrorActionPreference = $prev
  }
  return [pscustomobject]@{
    Code = $code
    Out  = (($out | Out-String).Trim())
  }
}

function AwsText([string[]]$awsArgs) {
  $r = AwsRun $awsArgs
  if ($r.Code -ne 0) { throw "Fallo: aws $($awsArgs -join ' ')" }
  return $r.Out
}

function Invoke-AwsQuiet([string[]]$awsArgs) {
  return (AwsRun $awsArgs).Code
}

function ToFileUri([string]$path) {
  return "file://" + ($path -replace '\\', '/')
}

# 0. Comprobar credenciales
if ((Invoke-AwsQuiet @("sts", "get-caller-identity", "--region", $Region)) -ne 0) {
  throw "AWS CLI sin credenciales validas. En AWS Academy: Learner Lab -> AWS Details -> copiar credenciales a ~/.aws/credentials y reintentar."
}

# 1. IP de origen para SSH (solo si no se usa SSM)
if (-not $NoSsh -and -not $SshLocation) {
  $ip = (Invoke-RestMethod "https://checkip.amazonaws.com" -TimeoutSec 15).Trim()
  $SshLocation = "$ip/32"
}

# 2. AMI Amazon Linux 2023 (parametro publico de SSM)
if (-not $AmiId) {
  $AmiId = AwsText @("ssm", "get-parameter", "--region", $Region,
    "--name", "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64",
    "--query", "Parameter.Value", "--output", "text")
}

# 3. Key pair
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
    throw "El key pair '$KeyName' ya existe en AWS pero no esta el .pem en $keyPath. Usa -KeyName otro-nombre."
  }
  Write-Host "Key pair existente: $keyPath" -ForegroundColor Yellow
}

# 4. VPC default
$vpc = AwsText @("ec2", "describe-vpcs", "--region", $Region,
  "--filters", "Name=is-default,Values=true", "--query", "Vpcs[0].VpcId", "--output", "text")
if (-not $vpc -or $vpc -eq "None") {
  throw "No encontre una VPC default en $Region. Crea una VPC default o adapta el script."
}

# 5. Security group (solo SSH; Postgres/Kafka/backend no se exponen)
$sgName = "$Name-sg"
$sgId = (AwsRun @("ec2", "describe-security-groups", "--region", $Region,
    "--filters", "Name=group-name,Values=$sgName", "Name=vpc-id,Values=$vpc",
    "--query", "SecurityGroups[0].GroupId", "--output", "text")).Out
if (-not $sgId -or $sgId -eq "None") {
  $sgId = AwsText @("ec2", "create-security-group", "--region", $Region,
    "--group-name", $sgName, "--description", "Acceso SSH a $Name", "--vpc-id", $vpc,
    "--query", "GroupId", "--output", "text")
}
if (-not $NoSsh) {
  # Si la regla ya existia, AWS devuelve error de duplicado: se ignora a proposito.
  Invoke-AwsQuiet @("ec2", "authorize-security-group-ingress", "--region", $Region,
    "--group-id", $sgId, "--protocol", "tcp", "--port", "22", "--cidr", $SshLocation) | Out-Null
}

# 6. user-data a partir de cloud-init.sh
$cloudInit = Get-Content (Join-Path $PSScriptRoot "cloud-init.sh") -Raw
$cloudInit = $cloudInit.Replace("__REPO_URL__", $RepoUrl) -replace "`r`n", "`n"

# 7. Parametros de RunInstances en JSON (evita comillas rotas en PowerShell)
$runInput = [ordered]@{
  ImageId                  = $AmiId
  InstanceType             = $InstanceType
  KeyName                  = $KeyName
  SecurityGroupIds         = @($sgId)
  AssociatePublicIpAddress = $true
  MetadataOptions          = @{ HttpTokens = "required"; HttpEndpoint = "enabled" }
  BlockDeviceMappings      = @(@{
      DeviceName = "/dev/xvda"
      Ebs        = @{ VolumeSize = $VolumeGB; VolumeType = "gp3"; DeleteOnTermination = $true }
    })
  UserData                 = [Convert]::ToBase64String([System.Text.Encoding]::UTF8.GetBytes($cloudInit))
  TagSpecifications        = @(@{
      ResourceType = "instance"
      Tags         = @(@{ Key = "Name"; Value = $Name })
    })
}
if ($InstanceProfileName) {
  $runInput["IamInstanceProfile"] = @{ Name = $InstanceProfileName }
}
$runJsonPath = Join-Path $env:TEMP "oxido-run-instances.json"
[System.IO.File]::WriteAllText($runJsonPath, ($runInput | ConvertTo-Json -Depth 10 -Compress))

# 8. Lanzar instancia
$instanceId = AwsText @("ec2", "run-instances", "--region", $Region,
  "--cli-input-json", (ToFileUri $runJsonPath),
  "--query", "Instances[0].InstanceId", "--output", "text")

Write-Host "Instancia lanzada: $instanceId" -ForegroundColor Green
if ((Invoke-AwsQuiet @("ec2", "wait", "instance-running", "--region", $Region, "--instance-ids", $instanceId)) -ne 0) {
  throw "La instancia no llego a running"
}

$publicIp = AwsText @("ec2", "describe-instances", "--region", $Region,
  "--instance-ids", $instanceId,
  "--query", "Reservations[0].Instances[0].PublicIpAddress", "--output", "text")

Write-Host ""
Write-Host "EC2 lista: $instanceId  IP: $publicIp" -ForegroundColor Green
Write-Host "cloud-init tarda ~1-2 min en instalar Docker y clonar el repo." -ForegroundColor Yellow
Write-Host ""
Write-Host "SSH:"
Write-Host "  ssh -i `"$keyPath`" ec2-user@$publicIp"
Write-Host ""
Write-Host "Luego, en la EC2:"
Write-Host "  cd ~/oxido/deploy/aws"
Write-Host "  cp .env.prod.example .env.prod && nano .env.prod"
Write-Host "  docker compose --env-file .env.prod -f docker-compose.prod.yml up -d --build"
Write-Host "  docker compose --env-file .env.prod -f docker-compose.prod.yml exec backend node ../kafka-local/kafka/admin/setup.js"
Write-Host ""
Write-Host "Tunel desde tu PC:"
Write-Host "  .\deploy\aws\tunnel.ps1 -KeyPath `"$keyPath`" -Server $publicIp"
