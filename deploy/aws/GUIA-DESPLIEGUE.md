# Despliegue en AWS (EC2 t3.medium)

Objetivo: correr **Kafka + ZooKeeper + PostgreSQL + backend** en una sola EC2 y
dejar el **frontend local** (`http://localhost:5173`) hablando con el backend por
un **túnel SSH**. No se abre ningún puerto salvo el 22.

```
[tu PC]                                   [EC2 t3.medium · Docker]
Vite :5173  --(fetch)-->  localhost:3000
                              │
                         túnel SSH -L 3000:localhost:3000
                              │
                    ┌─────────┴──────────┐
                    │  backend :3000     │
                    │  postgres :5432    │  (solo red interna)
                    │  kafka :29092      │  (solo red interna)
                    │  zookeeper :2181   │  (solo red interna)
                    └────────────────────┘
```

Con esto **no cambias** `VITE_API_URL` ni el redirect de Entra: el backend sigue
viéndose como `http://localhost:3000` desde el navegador.

---

## 0. Antes de empezar

- Cuenta AWS Academy con créditos y permiso para EC2.
- Un **key pair** `.pem` descargado (lo usarás para SSH, scp y el túnel).
- En tu PC: OpenSSH (`ssh`, `scp`, `tar`) y PowerShell. Ya están.

---

## 1. Crear la instancia (consola AWS)

1. **EC2 → Launch instance**
   - Name: `oxido-backend`
   - AMI: **Amazon Linux 2023** (x86_64)
   - Instance type: **t3.medium** (2 vCPU, 4 GB)
   - Key pair: el tuyo
2. **Network settings → Edit**
   - Security group nuevo: `oxido-sg`
   - Inbound: **SSH (22)** → Source **My IP** (tu IP pública). Nada más.
   - Outbound: dejar el default (todo).
3. **Configure storage**: **20–30 GB gp3**.
4. Launch y espera a que el estado sea *running*. Anota la **Public IPv4**.

> No abras 3000, 5432, 9092 ni 8080: el túnel SSH cubre el acceso al backend.

---

## 1-bis. Alternativa: provisioning automatizado (AWS CLI)

Si tienes AWS CLI con credenciales válidas, `provision.ps1` crea la key pair,
el Security Group y la EC2, y `cloud-init` instala Docker, Compose, swap y clona
el repo en el primer arranque. Reemplaza los pasos 1, 2 y el `git clone` de 3-bis;
sigues teniendo que crear `.env.prod` en la EC2.

```powershell
cd C:\Users\Usuario\Desktop\Web

# Credenciales de AWS Academy: Learner Lab -> AWS Details -> pegar en ~/.aws/credentials
aws sts get-caller-identity --region us-east-1

.\deploy\aws\provision.ps1
```

> Si Windows bloquea el script por la *execution policy*, ejecútalo así:
>
> ```powershell
> powershell -NoProfile -ExecutionPolicy Bypass -File .\deploy\aws\provision.ps1
> ```
>
> O habilita solo esta sesión: `Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass`.

Parámetros útiles:

| Parámetro | Default | Uso |
|---|---|---|
| `-Region` | `us-east-1` | Región AWS |
| `-InstanceType` | `t3.medium` | Tipo de instancia |
| `-KeyName` | `oxido-key` | Nombre del key pair; el `.pem` queda en `deploy/aws/keys/` |
| `-NoSsh` | off | No abre el puerto 22; exige `-InstanceProfileName` |
| `-InstanceProfileName` | vacío | IAM instance profile con `AmazonSSMManagedInstanceCore` para SSM |
| `-AmiId` | vacío | AMI fija; si se omite, usa la última Amazon Linux 2023 x86_64 |
| `-SshLocation` | tu IP pública/32 | CIDR permitido para SSH |
| `-VolumeGB` | `30` | Tamaño del disco gp3 |

Ejemplos:

```powershell
# SSH normal (detecta tu IP pública)
.\deploy\aws\provision.ps1 -Region us-east-1

# Sin puerto 22, acceso solo por SSM
.\deploy\aws\provision.ps1 -NoSsh -InstanceProfileName LabInstanceProfile
```

El script imprime la IP, el comando SSH y los siguientes pasos. `cloud-init` tarda
~1-2 minutos; compruébalo con:

```bash
ssh -i deploy/aws/keys/oxido-key.pem ec2-user@IP_PUBLICA
tail -f /var/log/cloud-init-output.log   # o: cat /var/log/oxido-cloud-init.log
docker --version && docker compose version
ls ~/oxido/deploy/aws
```

Luego continúa en **3-bis** solo para crear `.env.prod` (el repo ya está clonado),
o salta directo al paso **4**.

---

## 2. Conectarte y preparar Docker

```powershell
ssh -i C:\ruta\llave.pem ec2-user@IP_PUBLICA
```

Sube solo el script de preparación (todavía no hace falta el proyecto):

```powershell
scp -i C:\ruta\llave.pem .\deploy\aws\bootstrap-ec2.sh ec2-user@IP_PUBLICA:~
```

Ya en la EC2, ejecútalo:

```bash
bash bootstrap-ec2.sh
exit            # vuelve a entrar para aplicar el grupo docker
```

> Si usas Ubuntu en vez de Amazon Linux, el usuario SSH es `ubuntu`:
> `scp ... ubuntu@IP:...` y luego pasa `-User ubuntu` a `sync.ps1` y `tunnel.ps1`.

Vuelve a entrar por SSH y comprueba:

```bash
docker --version
docker compose version
```

---

## 3. Subir el proyecto y crear `.env.prod`

Desde tu PC, en la raíz del repo:

```powershell
.\deploy\aws\sync.ps1 -KeyPath C:\ruta\llave.pem -Server IP_PUBLICA
```

En la EC2:

```bash
cd ~/oxido/deploy/aws
cp .env.prod.example .env.prod
nano .env.prod
```

Rellena:
- `AZURE_TENANT_ID` y `AZURE_API_AUDIENCE`: copia los de `local-backend/.env`.
- `POSTGRES_PASSWORD`: una contraseña nueva (no la de desarrollo).
- `LOCAL_GROUP_ID`: déjalo en `local-backend` (o usa `local-backend-aws` si
  quieres reprocesar el topic desde cero).

`.env.prod` **no** se sube al repo ni a la imagen.

---

## 3-bis. Alternativa: desplegar desde GitHub (sin `scp`)

En vez de subir el proyecto desde tu PC con `sync.ps1`, la EC2 puede clonarlo
desde GitHub. Así el código no depende de tu IP ni de tu PC.

Primero, desde tu PC sube los commits:

```powershell
cd C:\Users\Usuario\Desktop\Web
git push origin main
```

### Repo público (estado actual)

```bash
git clone https://github.com/funnyname05/Oxido-Local.git oxido
```

### Si el repo vuelve a ser privado: deploy key

En la EC2 (el `bootstrap-ec2.sh` instala `git`), genera un par de llaves:

```bash
ssh-keygen -t ed25519 -C "ec2-oxido" -f ~/.ssh/oxido_deploy -N ""
cat ~/.ssh/oxido_deploy.pub
```

Copia esa clave pública en GitHub:
**repo → Settings → Deploy keys → Add deploy key**, sin marcar *Allow write access*.

Configura SSH para que `git` la use siempre (y para salir por el 443 si el 22
estuviera restringido). Así `git pull` funciona sin volver a pasar la llave:

```bash
cat >> ~/.ssh/config <<'EOF'
Host github.com
  HostName ssh.github.com
  Port 443
  User git
  IdentityFile ~/.ssh/oxido_deploy
  IdentitiesOnly yes
EOF
chmod 600 ~/.ssh/config

ssh -T git@github.com     # debe decir: "You've successfully authenticated"
git clone git@github.com:funnyname05/Oxido-Local.git ~/oxido
```

### Alternativa privada: PAT fine-grained

Si prefieres HTTPS, crea un token con acceso solo a `Oxido-Local` y permiso
**Contents: Read-only**:

```bash
git clone https://<TOKEN>@github.com/funnyname05/Oxido-Local.git oxido
```

Queda guardado en `.git/config` y en el historial; si lo usas, bórralo de GitHub
cuando termines la demo.

### Actualizar después de un cambio

En tu PC: `git push origin main`.
En la EC2:

```bash
cd ~/oxido
git pull
cd deploy/aws
docker compose --env-file .env.prod -f docker-compose.prod.yml up -d --build backend
```

`.env.prod` está ignorado por git, así que `git pull` nunca lo pisa. `sync.ps1`
sigue sirviendo como plan B si no quieres configurar credenciales en la EC2.

---

## 3-ter. Entrar a la EC2 sin abrir el puerto 22 (SSM)

Si no quieres atar el Security Group a tu IP, usa **Session Manager**:

1. Al crear la instancia, asígnale un **IAM instance profile** con la política
   administrada `AmazonSSMManagedInstanceCore`.
2. El Security Group puede quedar **sin reglas de entrada** (el agente SSM sale
   hacia AWS, no necesita puertos abiertos). El agente viene preinstalado en
   Amazon Linux 2023.
3. En tu PC necesitas AWS CLI configurado (`aws configure`) con las credenciales
   de la cuenta/Academy.

Abrir una shell:

```powershell
aws ssm start-session --target i-0123456789abcdef0 --region us-east-1
```

Reenviar el puerto 3000 (reemplaza al túnel SSH):

```powershell
aws ssm start-session `
  --target i-0123456789abcdef0 `
  --region us-east-1 `
  --document-name AWS-StartPortForwardingSession `
  --parameters '{\"portNumber\":[\"3000\"],\"localPortNumber\":[\"3000\"]}'
```

Con eso `http://localhost:3000` funciona igual y no hay ningún puerto abierto.

> **Ojo con AWS Academy:** algunos laboratorios no permiten crear roles IAM ni
> usar SSM. Si te lo bloquea, quédate con SSH 22 restringido a *My IP*; si tu IP
> cambia, editas la regla del Security Group y listo.

---

## 4. Levantar el stack

```bash
cd ~/oxido/deploy/aws
docker compose --env-file .env.prod -f docker-compose.prod.yml up -d --build
docker compose --env-file .env.prod -f docker-compose.prod.yml ps
```

El contenedor `backend` aplica migraciones y seed solo (idempotentes) antes de
arrancar la API. Espera a que `db`, `kafka` y `backend` estén `healthy`.

Crea los tópicos (una sola vez, y cada vez que cambien en `shared/topics.js`):

```bash
docker compose --env-file .env.prod -f docker-compose.prod.yml \
  exec backend node ../kafka-local/kafka/admin/setup.js
```

Verifica dentro de la propia EC2:

```bash
curl -s http://localhost:3000/health
curl -s http://localhost:3000/catalog | head -c 200
docker compose --env-file .env.prod -f docker-compose.prod.yml logs --tail=40 backend
```

Debes ver `{"ok":true}`, 9 productos y el log de consumidores Kafka iniciados.

---

## 5. Abrir el túnel desde tu PC

En **otra** terminal de Windows:

```powershell
.\deploy\aws\tunnel.ps1 -KeyPath C:\ruta\llave.pem -Server IP_PUBLICA
```

Déjala abierta. Luego levanta el frontend local:

```bash
cd rust_tiendaa
npm run dev
```

Abre `http://localhost:5173`, inicia sesión con Entra y recorre la demo. Todas
las peticiones van por el túnel a la EC2.

Comprobación rápida desde tu PC:

```powershell
Invoke-RestMethod http://localhost:3000/health
```

---

## 6. Operación diaria

**Apagar al terminar** (para no gastar créditos):

```bash
# en la EC2
cd ~/oxido/deploy/aws
docker compose --env-file .env.prod -f docker-compose.prod.yml stop
sudo shutdown -h now
```

O desde la consola AWS: *Instance state → Stop*. El disco y los datos
(volúmenes Docker) se conservan.

**Encender** al día siguiente:

1. *Instance state → Start*.
2. La **IP pública cambia**: usa la nueva en SSH y en el túnel.
3. Los contenedores arrancan solos (`restart: unless-stopped`).
4. Repite el paso 5 (túnel).

**Actualizar código** (con `scp`):

```powershell
.\deploy\aws\sync.ps1 -KeyPath C:\ruta\llave.pem -Server IP_PUBLICA
```

**Actualizar código** (si clonaste desde GitHub, ver 3-bis):

```bash
cd ~/oxido && git pull
```

Y en ambos casos, reconstruir el backend:

```bash
cd ~/oxido/deploy/aws
docker compose --env-file .env.prod -f docker-compose.prod.yml up -d --build backend
```

**Ver logs / estado**:

```bash
docker compose --env-file .env.prod -f docker-compose.prod.yml logs -f backend
docker compose --env-file .env.prod -f docker-compose.prod.yml ps
```

---

## 7. Costos y limpieza

- `t3.medium` on-demand ≈ US$0.04/hora; 20 GB gp3 ≈ US$1.6/mes.
- Apagando la instancia entre sesiones pagas sobre todo el disco, no la CPU.
- Al terminar el semestre: *Terminate instance* y borra el volumen EBS y el
  Security Group para no dejar cargos.

---

## 8. Problemas típicos

| Síntoma | Causa probable | Solución |
|---|---|---|
| `backend` reinicia en loop con "No se pudo conectar con Postgres" | `db` aún no está healthy | `docker compose ... ps`; espera o `logs db` |
| `UNKNOWN_TOPIC_OR_PARTITION` en logs del backend | faltó crear tópicos | ejecuta el `setup.js` del paso 4 |
| El frontend da error de red en `localhost:3000` | túnel cerrado | vuelve a correr `tunnel.ps1` |
| El túnel falla con "address already in use" | algo ocupa 3000 en tu PC | cierra el backend local (`npm start`) |
| El backend no ve Kafka | broker aún arrancando | el consumer reintenta cada 5 s; revisa `logs kafka` |
| Cambió la IP y no conecta | IP pública nueva tras Stop/Start | usa la IP actual |

---

## 9. Seguridad

- Security Group: **solo 22** y **solo tu IP**.
- Postgres/Kafka no publican puertos: viven en la red interna de Docker.
- Backend publica `127.0.0.1:3000`: inalcanzable desde internet, solo por túnel.
- `.env.prod` con la contraseña real queda en la EC2, fuera de Git.
- No uses la contraseña de desarrollo en la EC2.
