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

**Actualizar código**:

```powershell
.\deploy\aws\sync.ps1 -KeyPath C:\ruta\llave.pem -Server IP_PUBLICA
```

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
