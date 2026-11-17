@echo off
rem =====================================================================
rem  CASO 2 - REPLICACION: cae un broker y el cluster sigue
rem
rem  Uso:      demo\caso2.cmd [broker]      (por defecto p360-kafka-2)
rem  Requiere: Docker Desktop encendido.
rem
rem  Que hace:
rem    - Baja el broker unico y levanta el CLUSTER de 3 brokers.
rem    - Crea los topicos con REPLICATION_FACTOR=3.
rem    - Muestra lider/replicas/ISR sano, con un broker caido y recuperado.
rem
rem  Resultado esperado: brokers=3 e ISR completa -> al detener un broker,
rem  brokers=2 y la ISR baja (SUB-REPLICADA) -> al reiniciar, se recupera.
rem =====================================================================
setlocal
set "KAFKA_DIR=%~dp0.."
cd /d "%KAFKA_DIR%" || (echo No se pudo entrar a "%KAFKA_DIR%" & exit /b 1)

set "BROKER=%~1"
if "%BROKER%"=="" set "BROKER=p360-kafka-2"

echo ============================================================
echo  CASO 2 - REPLICACION   (cluster de 3 brokers, RF=3)
echo ============================================================
echo.

rem --- 1) Docker encendido? -------------------------------------------
docker info >nul 2>&1
if errorlevel 1 (
  echo Docker no responde. Intentando abrir Docker Desktop...
  start "" "C:\Program Files\Docker\Docker\Docker Desktop.exe"
  call :esperarDocker
  if errorlevel 1 goto :error
)

rem --- 2) Stack del CLUSTER (libera los puertos del broker unico) -----
echo Bajando stacks previos y levantando el cluster (3 brokers)...
docker compose down >nul 2>&1
docker compose -f docker-compose.cluster.yml down >nul 2>&1
docker compose -f docker-compose.cluster.yml up -d >nul 2>&1

set "REPLICATION_FACTOR=3"
echo Esperando al cluster y creando topicos con RF=3 (puede tardar ~1 min)...
call :esperarKafka
if errorlevel 1 goto :error

echo.
echo == Cluster sano ==
call npm run replicas -- --topic=pedidos.eventos

echo.
echo == Detengo %BROKER% (simula la caida de un broker) ==
docker stop %BROKER% >nul 2>&1
call :dormir 20
call npm run replicas -- --topic=pedidos.eventos

echo.
echo == Reinicio %BROKER% ==
docker start %BROKER% >nul 2>&1
call :dormir 30
call npm run replicas -- --topic=pedidos.eventos

echo.
echo == Resultado esperado ==
echo   Sano:        brokers=3  e ISR completa (OK).
echo   Con caida:   brokers=2, cambia el lider y la ISR baja (SUB-REPLICADA).
echo   Recuperado:  la ISR vuelve a estar completa.
echo.
echo Nota: el cluster queda arriba. Para bajarlo:  npm run down:cluster
echo.

endlocal
exit /b 0

rem ===================== subrutinas ====================================
:dormir
rem %1 = segundos (ping evita el "timeout" que falla sin consola interactiva)
set /a "_p=%1+1"
ping -n %_p% 127.0.0.1 >nul
exit /b 0

:esperarKafka
set "intentos=0"
:espKafka
node admin\setup.js >nul 2>&1
if not errorlevel 1 (
  echo   Cluster listo y topicos creados.
  exit /b 0
)
set /a "intentos+=1"
if %intentos% geq 40 (
  echo   ERROR: el cluster no respondio tras %intentos% intentos.
  exit /b 1
)
call :dormir 5
goto :espKafka

:esperarDocker
set "intentos=0"
:espDocker
docker info >nul 2>&1
if not errorlevel 1 exit /b 0
set /a "intentos+=1"
if %intentos% geq 60 (
  echo   ERROR: Docker no arranco. Abrelo manualmente y reintenta.
  exit /b 1
)
call :dormir 3
goto :espDocker

:error
echo.
echo La demo no pudo completarse. Revisa que Docker Desktop este encendido.
endlocal
exit /b 1
