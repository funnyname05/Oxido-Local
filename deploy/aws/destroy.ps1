param(
  [string]$Region = "us-east-1",
  [string]$KeyName = "oxido-key",
  [switch]$DeleteKeyPair,
  [switch]$Force
)

# Borra TODO lo que crea provision-all.ps1:
#   instancias -> Elastic IP -> Security Groups -> subredes -> route tables -> IGW -> VPC
#
# El orden importa: una VPC con dependencias no se puede borrar.
#
#   .\destroy.ps1
#   .\destroy.ps1 -Force
#   .\destroy.ps1 -DeleteKeyPair -Force
$ErrorActionPreference = "Stop"

function AwsRun([string[]]$AwsArgs) {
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

if (-not $Force) {
  $answer = Read-Host "Se van a TERMINAR las EC2 y borrar VPC, subredes, SG y EIP de 'oxido' en $Region. Escribi 'si' para continuar"
  if ($answer -ne "si") { Write-Host "Cancelado."; exit 0 }
}

if ((Invoke-AwsQuiet @("sts", "get-caller-identity", "--region", $Region)) -ne 0) {
  throw "AWS CLI sin credenciales validas."
}

# 1. Instancias ---------------------------------------------------------------
Write-Host "== Instancias ==" -ForegroundColor Cyan
$idsOut = AwsRun @("ec2", "describe-instances", "--region", $Region,
  "--filters", "Name=tag:Project,Values=oxido", "Name=instance-state-name,Values=pending,running,stopping,stopped",
  "--query", "Reservations[].Instances[].InstanceId", "--output", "text")
$ids = @($idsOut.Out -split "\s+" | Where-Object { $_ })
if ($ids.Count -gt 0) {
  $terminateArgs = @("ec2", "terminate-instances", "--region", $Region, "--instance-ids") + $ids
  AwsText $terminateArgs | Out-Null
  Write-Host "Terminando: $($ids -join ', ')" -ForegroundColor Yellow
  $waitArgs = @("ec2", "wait", "instance-terminated", "--region", $Region, "--instance-ids") + $ids
  Invoke-AwsQuiet $waitArgs | Out-Null
} else {
  Write-Host "No hay instancias oxido." -ForegroundColor DarkGray
}

# 2. Elastic IPs --------------------------------------------------------------
Write-Host "== Elastic IPs ==" -ForegroundColor Cyan
$eips = AwsRun @("ec2", "describe-addresses", "--region", $Region,
  "--filters", "Name=tag:Project,Values=oxido",
  "--query", "Addresses", "--output", "json")
if ($eips.Code -eq 0 -and $eips.Out -and $eips.Out -ne "[]") {
  $addrs = $eips.Out | ConvertFrom-Json
  foreach ($a in $addrs) {
    if ($a.AssociationId) {
      Invoke-AwsQuiet @("ec2", "disassociate-address", "--region", $Region,
        "--association-id", $a.AssociationId) | Out-Null
    }
    if ((Invoke-AwsQuiet @("ec2", "release-address", "--region", $Region,
          "--allocation-id", $a.AllocationId)) -eq 0) {
      Write-Host "Liberada $($a.PublicIp)" -ForegroundColor Yellow
    } else {
      Write-Warning "No pude liberar $($a.PublicIp) ($($a.AllocationId))"
    }
  }
} else {
  Write-Host "No hay Elastic IPs oxido." -ForegroundColor DarkGray
}

# 3. VPC ----------------------------------------------------------------------
$vpcId = (AwsRun @("ec2", "describe-vpcs", "--region", $Region,
    "--filters", "Name=tag:Name,Values=oxido-vpc",
    "--query", "Vpcs[0].VpcId", "--output", "text")).Out

if (-not $vpcId -or $vpcId -eq "None") {
  Write-Host "No hay VPC oxido; no quedan subredes, SG ni IGW que borrar." -ForegroundColor DarkGray
} else {
  Write-Host "VPC: $vpcId" -ForegroundColor DarkGray

  # 3.a Security Groups (reintentar: las ENIs tardan en soltarse)
  Write-Host "== Security Groups ==" -ForegroundColor Cyan
  $sgJson = AwsRun @("ec2", "describe-security-groups", "--region", $Region,
    "--filters", "Name=vpc-id,Values=$vpcId", "Name=group-name,Values=oxido-frontend-sg,oxido-backend-sg",
    "--query", "SecurityGroups[].[GroupId,GroupName]", "--output", "json")
  if ($sgJson.Code -eq 0 -and $sgJson.Out) {
    # Ojo: en PowerShell 5.1 ConvertFrom-Json ya devuelve el arreglo completo.
    $sgs = $sgJson.Out | ConvertFrom-Json
    # El SG del backend tiene una regla que referencia al del frontend:
    # hay que borrar el backend primero o AWS rechaza el borrado por dependencia.
    $sgs = @($sgs | Sort-Object { if ($_[1] -eq "oxido-backend-sg") { 0 } else { 1 } })
    foreach ($sg in $sgs) {
      $sgId = $sg[0]
      $deleted = $false
      for ($i = 0; $i -lt 6; $i++) {
        if ((Invoke-AwsQuiet @("ec2", "delete-security-group", "--region", $Region,
              "--group-id", $sgId)) -eq 0) {
          $deleted = $true
          break
        }
        Start-Sleep -Seconds 10
      }
      if ($deleted) { Write-Host "SG borrado: $sgId" -ForegroundColor Yellow }
      else { Write-Warning "No pude borrar el SG $sgId (puede quedar una ENI adjunta)." }
    }
  }

  # 3.b Subredes
  Write-Host "== Subredes ==" -ForegroundColor Cyan
  $subOut = AwsRun @("ec2", "describe-subnets", "--region", $Region,
    "--filters", "Name=vpc-id,Values=$vpcId",
    "--query", "Subnets[].SubnetId", "--output", "text")
  $subIds = @($subOut.Out -split "\s+" | Where-Object { $_ })
  foreach ($sub in $subIds) {
    if ((Invoke-AwsQuiet @("ec2", "delete-subnet", "--region", $Region,
          "--subnet-id", $sub)) -eq 0) {
      Write-Host "Subred borrada: $sub" -ForegroundColor Yellow
    } else {
      Write-Warning "No pude borrar la subred $sub"
    }
  }

  # 3.c Route tables que no son la principal
  Write-Host "== Route tables ==" -ForegroundColor Cyan
  $rtOut = AwsRun @("ec2", "describe-route-tables", "--region", $Region,
    "--filters", "Name=vpc-id,Values=$vpcId",
    "--query", "RouteTables[].[RouteTableId,Associations[0].Main]", "--output", "json")
  if ($rtOut.Code -eq 0 -and $rtOut.Out) {
    $rts = $rtOut.Out | ConvertFrom-Json
    foreach ($rt in $rts) {
      if (-not $rt[1]) {
        if ((Invoke-AwsQuiet @("ec2", "delete-route-table", "--region", $Region,
              "--route-table-id", $rt[0])) -eq 0) {
          Write-Host "Route table borrada: $($rt[0])" -ForegroundColor Yellow
        } else {
          Write-Warning "No pude borrar la route table $($rt[0])"
        }
      }
    }
  }

  # 3.d Internet Gateway (buscar por adjunto a la VPC, no por tag)
  Write-Host "== Internet Gateway ==" -ForegroundColor Cyan
  $igwOut = AwsRun @("ec2", "describe-internet-gateways", "--region", $Region,
    "--filters", "Name=attachment.vpc-id,Values=$vpcId",
    "--query", "InternetGateways[0].InternetGatewayId", "--output", "text")
  $igwId = $igwOut.Out
  if ($igwId -and $igwId -ne "None") {
    Invoke-AwsQuiet @("ec2", "detach-internet-gateway", "--region", $Region,
      "--internet-gateway-id", $igwId, "--vpc-id", $vpcId) | Out-Null
    if ((Invoke-AwsQuiet @("ec2", "delete-internet-gateway", "--region", $Region,
          "--internet-gateway-id", $igwId)) -eq 0) {
      Write-Host "IGW borrado: $igwId" -ForegroundColor Yellow
    } else {
      Write-Warning "No pude borrar el IGW $igwId"
    }
  }

  # 3.e VPC (reintentar por dependencias que tardan en liberarse)
  Write-Host "== VPC ==" -ForegroundColor Cyan
  $vpcDeleted = $false
  for ($i = 0; $i -lt 6; $i++) {
    if ((Invoke-AwsQuiet @("ec2", "delete-vpc", "--region", $Region,
          "--vpc-id", $vpcId)) -eq 0) {
      $vpcDeleted = $true
      break
    }
    Start-Sleep -Seconds 10
  }
  if ($vpcDeleted) {
    Write-Host "VPC borrada: $vpcId" -ForegroundColor Yellow
  } else {
    throw "No pude borrar la VPC $vpcId. Revisa dependencias en la consola de AWS."
  }
}

# 4. Key pair (opcional) ------------------------------------------------------
if ($DeleteKeyPair) {
  Invoke-AwsQuiet @("ec2", "delete-key-pair", "--region", $Region, "--key-name", $KeyName) | Out-Null
  $pem = Join-Path $PSScriptRoot "keys\$KeyName.pem"
  if (Test-Path $pem) { Remove-Item $pem -Force }
  Write-Host "Key pair borrado: $KeyName" -ForegroundColor Yellow
}

Write-Host "Limpieza completa." -ForegroundColor Green
