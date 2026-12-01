#!/bin/sh
# Prepara una EC2 nueva (Amazon Linux 2023 o Ubuntu) con Docker + Compose v2.
#   bash bootstrap-ec2.sh
# Al terminar, cierra la sesion SSH y vuelve a entrar para usar docker sin sudo.
set -e

if command -v dnf >/dev/null 2>&1; then
  # Amazon Linux 2023
  sudo dnf install -y docker git tar curl
  sudo systemctl enable --now docker
  sudo usermod -aG docker "$USER"
elif command -v apt-get >/dev/null 2>&1; then
  # Ubuntu
  sudo apt-get update
  sudo apt-get install -y docker.io git tar curl
  sudo systemctl enable --now docker
  sudo usermod -aG docker "$USER"
else
  echo "No reconozco el gestor de paquetes (dnf/apt-get)." >&2
  exit 1
fi

# Compose v2 como plugin del CLI (Amazon Linux 2023 no lo trae en los repos).
if ! sudo docker compose version >/dev/null 2>&1; then
  ARCH="$(uname -m)"
  sudo mkdir -p /usr/local/lib/docker/cli-plugins
  sudo curl -fsSL "https://github.com/docker/compose/releases/latest/download/docker-compose-linux-${ARCH}" \
    -o /usr/local/lib/docker/cli-plugins/docker-compose
  sudo chmod +x /usr/local/lib/docker/cli-plugins/docker-compose
fi

# Logs de Docker acotados: evita llenar el disco de 20-30 GB.
sudo tee /etc/docker/daemon.json >/dev/null <<'JSON'
{
  "log-driver": "json-file",
  "log-opts": { "max-size": "10m", "max-file": "3" }
}
JSON
sudo systemctl restart docker

# 2 GB de swap: margen para Kafka + ZooKeeper + Postgres + Node en 4 GB de RAM.
if ! sudo swapon --show | grep -q '/swapfile'; then
  sudo fallocate -l 2G /swapfile || sudo dd if=/dev/zero of=/swapfile bs=1M count=2048
  sudo chmod 600 /swapfile
  sudo mkswap /swapfile
  sudo swapon /swapfile
  echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab >/dev/null
fi

echo
echo "Docker instalado:"
docker --version
docker compose version
echo
echo "Cierra y vuelve a entrar por SSH para usar docker sin sudo."
