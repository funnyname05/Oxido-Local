@echo off
rem =====================================================================
rem  CASO 1 - ESCALABILIDAD: el lag baja al sumar consumidores
rem
rem  Uso:      demo\caso1.cmd [eventos]        (por defecto 3000)
rem  Requiere: Docker Desktop encendido.
rem
rem  Que hace:
rem    - Levanta el broker unico (baja antes el cluster para liberar puertos).
rem    - Arranca 1 consumidor, genera eventos y mide el lag.
rem    - Suma 2 consumidores al MISMO grupo y vuelve a medir.
rem    - Al final cierra los consumidores que abrio.
rem
rem  Resultado esperado: lagTotal baja hasta 0 y cada consumidor se queda
rem  con una particion ([0] [1] [2]).
rem =====================================================================
setlocal
set "KAFKA_DIR=%~dp0.."
cd /d "%KAFKA_DIR%" || (echo No se pudo entrar a "%KAFKA_DIR%" & exit /b 1)

set "EVENTOS=%~1"
if "%EVENTOS%"=="" set "EVENTOS=3000"
set "DELAY_MS=20"

echo ============================================================
echo  CASO 1 - ESCALABILIDAD   (topic=pedidos.eventos, 3 particiones)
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

rem --- 3) Escenario ---------------------------------------------------
set "g=escala-%RANDOM%"
set "GROUP_ID=%g%"
set "FROM_BEGINNING=false"
set "PROCESS_DELAY_MS=%DELAY_MS%"
set "VERBOSE=false"

echo.
echo Grupo de consumidores: %g%   (FROM_BEGINNING=false)
echo.

echo [1/2] Arranco 1 consumidor...
start "consumidor-1" cmd /c "node report\consumer.js > c1.log 2>&1"
call :dormir 7

echo [2/2] Genero %EVENTOS% eventos...
call npm run generar -- --eventos=%EVENTOS%
echo.

call :medir "1 consumidor, t=0s"
call :dormir 8
call :medir "1 consumidor, t=8s"

echo Arranco 2 consumidores mas (mismo grupo)...
start "consumidor-2" cmd /c "node report\consumer.js > c2.log 2>&1"
start "consumidor-3" cmd /c "node report\consumer.js > c3.log 2>&1"

call :dormir 12
call :medir "3 consumidores, t=20s"
call :dormir 12
call :medir "3 consumidores, t=32s"
call :dormir 12
call :medir "3 consumidores, t=44s"

echo == Particiones asignadas por consumidor ==
if exist c1.log findstr /C:"particiones asignadas" c1.log
if exist c2.log findstr /C:"particiones asignadas" c2.log
if exist c3.log findstr /C:"particiones asignadas" c3.log

echo.
echo == Resultado esperado ==
echo   lagTotal baja hasta 0 al pasar de 1 a 3 consumidores,
echo   y cada consumidor se queda con una particion: [0] [1] [2].
echo.

call :limpiar
endlocal
exit /b 0

rem ===================== subrutinas ====================================
:medir
echo -- %~1 --
call npm run lag -- --grupo=%g% --una-vez
echo.
exit /b 0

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

:limpiar
taskkill /F /T /FI "WINDOWTITLE eq consumidor-*" >nul 2>&1
del c1.log c2.log c3.log >nul 2>&1
exit /b 0

:error
echo.
echo La demo no pudo completarse. Revisa que Docker Desktop este encendido.
call :limpiar
endlocal
exit /b 1
