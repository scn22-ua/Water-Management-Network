@echo off
REM Arranca todo el sistema en local con Docker Desktop (Kafka + Central + Registry + Front + WM_W + 3 estaciones + 3 operarios).
cd /d "%~dp0"
if not exist .env.local (
  copy .env.local.example .env.local >nul
  echo Creado .env.local a partir de .env.local.example ^(revisa OPENWEATHER_API_KEY^).
)
if not exist certs mkdir certs
if not exist logs mkdir logs
if not exist ws_creds mkdir ws_creds
docker compose --env-file .env.local -f docker-compose.yml -f docker-compose.local.yml up -d --build kafka wm_registry wm_central wm_api_central wm_front wm_w wm_ws_m_01 wm_ws_e_01 wm_ws_m_02 wm_ws_e_02 wm_ws_m_03 wm_ws_e_03 wm_fo_01 wm_fo_02 wm_fo_03 %*
if errorlevel 1 (pause & exit /b 1)
echo.
echo Listo. Front: https://localhost:8080   Central: https://localhost:3000   Clima: http://localhost:5000
echo Estaciones WS-01/02/03: http://localhost:3001  http://localhost:3002  http://localhost:3003   menu: docker attach wm_ws_m_01
echo Operarios  FO-01/02/03: http://localhost:4001  http://localhost:4002  http://localhost:4003   menu: docker attach wm_fo_01
echo Parar:    docker compose --env-file .env.local -f docker-compose.yml -f docker-compose.local.yml down
pause
