@echo off
rem =====================================================================
rem  CASO 4 - TUNING DEL PRODUCTOR: lotes y compresion
rem
rem  Uso:      demo\caso4.cmd [eventos]      (por defecto 10000)
rem  Requiere: Docker Desktop encendido.
rem
rem  Que hace:
rem    - Levanta el broker unico (baja antes el cluster).
rem    - Publica en pedidos.carga con 3 configuraciones y compara msg/s:
rem        1) simple: un send por evento
rem        2) lote:   agrupa en lotes de 200
rem        3) gzip:   lotes + compresion
rem
rem  Resultado esperado: lote mucho mas rapido que simple (menos llamadas a
rem  send) y gzip con una fraccion del tamano original.
rem =====================================================================
setlocal
set "KAFKA_DIR=%~dp0.."
cd /d "%KAFKA_DIR%" || (echo No se pudo entrar a "%KAFKA_DIR%" & exit /b 1)

set "EVENTOS=%~1"
if "%EVENTOS%"=="" set "EVENTOS=10000"

echo ============================================================
echo  CASO 4 - TUNING DEL PRODUCTOR   (broker unico, topic=pedidos.carga)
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

rem --- 3) Benchmark del productor -------------------------------------
echo.
echo ### 1/3  Baseline: un send por evento (modo=simple) ###
call npm run carga -- --count=%EVENTOS% --modo=simple

echo.
echo ### 2/3  Agrupando en lotes de 200 (modo=lote) ###
call npm run carga -- --count=%EVENTOS% --modo=lote --lote=200

echo.
echo ### 3/3  Lotes + compresion gzip ###
call npm run carga -- --count=%EVENTOS% --modo=lote --lote=200 --compresion=gzip

echo.
echo == Resultado esperado ==
echo   "lote" mucho mas rapido que "simple" (menos llamadas a send),
echo   y gzip con una fraccion del tamano original (revisa la estimacion).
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
