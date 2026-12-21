@echo off
REM Arranca en este PC las 3 estaciones (Engine + Monitor), los 3 operarios y el clima (WM_W),
REM conectados a Railway, donde corren Kafka, Central + API, Registry y Front. Usa el fichero .env.
cd /d "%~dp0"
if not exist .env (
  copy .env.example .env >nul
  echo He creado .env a partir de .env.example. Rellenalo con los datos de Railway y vuelve a ejecutar este script.
  pause
  exit /b 1
)
if not exist certs mkdir certs
if not exist ws_creds mkdir ws_creds
REM Si estaban en marcha las copias locales de lo que corre en Railway (iniciar_local.bat), se paran.
docker stop wm_front wm_api_central wm_central wm_registry wm_kafka >nul 2>nul
docker compose --env-file .env -f docker-compose.yml up -d --build wm_w wm_ws_m_01 wm_ws_e_01 wm_ws_m_02 wm_ws_e_02 wm_ws_m_03 wm_ws_e_03 wm_fo_01 wm_fo_02 wm_fo_03 %*
if errorlevel 1 (pause & exit /b 1)
echo.
echo Listo. Las estaciones y los operarios se conectan a Railway: mira la Central y el Front de Railway, no localhost.
echo Clima (WM_W): http://localhost:5000
echo Estaciones WS-01/02/03: http://localhost:3001  http://localhost:3002  http://localhost:3003   menu: docker attach wm_ws_m_01
echo Operarios  FO-01/02/03: http://localhost:4001  http://localhost:4002  http://localhost:4003   menu: docker attach wm_fo_01
echo Parar:    docker compose --env-file .env -f docker-compose.yml down
pause
