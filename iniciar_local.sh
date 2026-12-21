#!/usr/bin/env sh
# Arranca todo el sistema en local con Docker (Kafka + Central + Registry + Front + WM_W + 3 estaciones + 3 operarios).
set -e
cd "$(dirname "$0")"
[ -f .env.local ] || { cp .env.local.example .env.local; echo "Creado .env.local a partir de .env.local.example (revisa OPENWEATHER_API_KEY)."; }
mkdir -p certs logs ws_creds
docker compose --env-file .env.local -f docker-compose.yml -f docker-compose.local.yml up -d --build \
  kafka wm_registry wm_central wm_api_central wm_front wm_w wm_ws_m_01 wm_ws_e_01 wm_ws_m_02 wm_ws_e_02 wm_ws_m_03 wm_ws_e_03 wm_fo_01 wm_fo_02 wm_fo_03 "$@"
echo
echo "Listo. Front: https://localhost:8080  Central: https://localhost:3000  Clima: http://localhost:5000"
echo "Estaciones WS-01/02/03: http://localhost:3001  http://localhost:3002  http://localhost:3003   menú: docker attach wm_ws_m_01"
echo "Operarios  FO-01/02/03: http://localhost:4001  http://localhost:4002  http://localhost:4003   menú: docker attach wm_fo_01"
echo "Parar:     docker compose --env-file .env.local -f docker-compose.yml -f docker-compose.local.yml down"
