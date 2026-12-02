#!/bin/bash
# user-data de la EC2: se ejecuta una vez, como root, en el primer arranque.
# Instala Docker + Compose, acota logs, agrega swap y clona el repo.
# NO crea .env.prod (la contrasena no viaja en el user-data): eso se hace por SSH.
set -euxo pipefail

REPO_URL="__REPO_URL__"
TARGET="/home/ec2-user/oxido"

# Docker + git (curl ya viene como curl-minimal; pedir "curl" genera conflicto)
dnf install -y docker git tar
systemctl enable --now docker
usermod -aG docker ec2-user || true

# Compose v2 como plugin del CLI
mkdir -p /usr/local/lib/docker/cli-plugins
curl -fsSL "https://github.com/docker/compose/releases/latest/download/docker-compose-linux-$(uname -m)" \
  -o /usr/local/lib/docker/cli-plugins/docker-compose
chmod +x /usr/local/lib/docker/cli-plugins/docker-compose

# buildx: el plugin de compose lo exige para "docker compose build".
# Los assets de buildx usan amd64/arm64 (no x86_64/aarch64).
case "$(uname -m)" in
  x86_64) BUILDX_ARCH=amd64 ;;
  aarch64) BUILDX_ARCH=arm64 ;;
  *) BUILDX_ARCH="$(uname -m)" ;;
esac
BUILDX_TAG="$(curl -fsSL https://api.github.com/repos/docker/buildx/releases/latest \
  | grep -o '"tag_name": *"[^"]*"' | head -1 | cut -d'"' -f4 || true)"
[ -n "$BUILDX_TAG" ] || BUILDX_TAG="v0.39.1"
curl -fsSL -o /usr/local/lib/docker/cli-plugins/docker-buildx \
  "https://github.com/docker/buildx/releases/download/${BUILDX_TAG}/buildx-${BUILDX_TAG}.linux-${BUILDX_ARCH}"
chmod +x /usr/local/lib/docker/cli-plugins/docker-buildx

# Logs de Docker acotados (disco de 20-30 GB)
mkdir -p /etc/docker
cat >/etc/docker/daemon.json <<'JSON'
{
  "log-driver": "json-file",
  "log-opts": { "max-size": "10m", "max-file": "3" }
}
JSON
systemctl restart docker

# Swap de 2 GB para Kafka + ZooKeeper + Postgres en 4 GB de RAM
if ! swapon --show | grep -q '/swapfile'; then
  fallocate -l 2G /swapfile || dd if=/dev/zero of=/swapfile bs=1M count=2048
  chmod 600 /swapfile
  mkswap /swapfile
  swapon /swapfile
  echo '/swapfile none swap sw 0 0' >> /etc/fstab
fi

# Codigo
if [ ! -d "$TARGET/.git" ]; then
  sudo -u ec2-user git clone "$REPO_URL" "$TARGET" || true
fi
chown -R ec2-user:ec2-user "$TARGET" 2>/dev/null || true

echo "cloud-init listo: $TARGET" > /var/log/oxido-cloud-init.log
