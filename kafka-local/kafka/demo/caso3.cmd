@echo off
rem =====================================================================
rem  CASO 3 - RETENCION: Kafka borra mensajes viejos
rem
rem  Uso:      demo\caso3.cmd [mensajes] [retencionMs] [segmentMs]
rem            (por defecto 300  20000  5000)
rem  Requiere: Docker Desktop encendido.
rem
rem  Que hace:
rem    - Levanta el broker unico (baja antes el cluster).
rem    - Crea un topico de demo con retencion corta y segmentos cortos.
rem    - Publica en "olas" y muestra como low sube mientras high no cambia.
rem    - Verifica que un consumidor NUEVO arranca en el low actual.
rem
rem  Resultado esperado: high fijo, low subiendo, "disponibles" bajando,
rem  y un consumidor nuevo que empieza en low (no en 0).
rem =====================================================================
setlocal
set "KAFKA_DIR=%~dp0.."
cd /d "%KAFKA_DIR%" || (echo No se pudo entrar a "%KAFKA_DIR%" & exit /b 1)

set "MENSAJES=%~1"
if "%MENSAJES%"=="" set "MENSAJES=300"
set "RETENCION_MS=%~2"
if "%RETENCION_MS%"=="" set "RETENCION_MS=20000"
set "SEGMENT_MS=%~3"
if "%SEGMENT_MS%"=="" set "SEGMENT_MS=5000"

echo ============================================================
echo  CASO 3 - RETENCION   (broker unico)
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

rem --- 2) Stack de UN broker (libera los puertos del cluster) ---------
echo Bajando stacks previos y levantando el broker unico...
docker compose -f docker-compose.cluster.yml down >nul 2>&1
docker compose down >nul 2>&1
docker compose up -d >nul 2>&1

echo Esperando a Kafka y creando topicos...
call :esperarKafka
if errorlevel 1 goto :error

rem --- 3) Demo de retencion -------------------------------------------
echo.
echo Config: mensajes=%MENSAJES%  retention.ms=%RETENCION_MS%  segment.ms=%SEGMENT_MS%
echo.
call npm run retencion -- --mensajes=%MENSAJES% --retencionMs=%RETENCION_MS% --segmentMs=%SEGMENT_MS% --cada=3 --maxEspera=120 --olas=2

echo.
echo == Resultado esperado ==
echo   high NO cambia; low sube (los segmentos se borran); disponibles baja.
echo   Un consumidor nuevo arranca en el low actual, no en 0.
echo   En Kafka UI: Topics -^> pedidos.demo-retencion -^> Messages.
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
  echo   Kafka listo.
  exit /b 0
)
set /a "intentos+=1"
if %intentos% geq 30 (
  echo   ERROR: Kafka no respondio tras %intentos% intentos.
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
