param(
  [Parameter(Mandatory = $true)][string]$KeyPath,
  [Parameter(Mandatory = $true)][string]$Server,
  [string]$User = "ec2-user",
  [int]$Port = 3000
)

# Deja el backend de la EC2 accesible en http://localhost:3000 SIN abrir puertos
# en el Security Group. La ventana queda ocupada mientras el tunel este activo
# (Ctrl+C para cerrarlo). El frontend local sigue apuntando a localhost:3000.
#
#   .\tunnel.ps1 -KeyPath C:\ruta\llave.pem -Server 3.82.1.10
$ErrorActionPreference = "Stop"

& ssh -i $KeyPath `
  -o ServerAliveInterval=30 `
  -o ExitOnForwardFailure=yes `
  -N -L "${Port}:localhost:${Port}" `
  "$User@$Server"
