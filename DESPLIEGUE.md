# Guía de despliegue y seguridad (Release 2)

## 1. Dónde corre cada módulo

| Módulo | Dónde | Dirección |
|---|---|---|
| Kafka | Railway | `caboose.proxy.rlwy.net:37367` (TCP Proxy del puerto 9092) |
| WM_Central + API_Central + BD SQLite | Railway | https://wmcentral-production.up.railway.app |
| Sockets de los Monitores | Railway (WM_Central) | `metro.proxy.rlwy.net:26248` (TCP Proxy del puerto 9000) |
| WM_Registry | Railway | https://wmregistry-production-7b31222a.up.railway.app |
| Front (Node.js) | Railway | https://front-production-0100f93c.up.railway.app |
| WM_W (clima) | PC, Docker Desktop | http://localhost:5000 |
| Estaciones WS-01 a WS-03 (Engine + Monitor) | PC, Docker Desktop | http://localhost:3001, 3002 y 3003 |
| Operarios FO-01 a FO-03 | PC, Docker Desktop | http://localhost:4001, 4002 y 4003 |

### Qué script usar

| Script | Qué arranca | Dónde se mira |
|---|---|---|
| `iniciar_railway.bat` | 3 estaciones, 3 operarios y WM_W, conectados a Railway | Central y Front de Railway |
| `iniciar_local.bat` | Todo en el PC, también Kafka, Central, Registry y Front | https://localhost:3000 y https://localhost:8080 |

Con `iniciar_local.bat` no aparece nada en Railway: las estaciones se conectan a la Central del propio PC.

### Arranque paso a paso (PC + Railway)

1. Comprueba en Railway que Kafka, WM_Central, WM_Registry y Front están en verde.
2. Abre Docker Desktop.
3. Comprueba que la carpeta del proyecto tiene `.env` y `ws_creds/`. No están en GitHub: en un PC nuevo hay que copiarlos a mano.
4. Haz doble clic en `iniciar_railway.bat`. Si había copias locales de Kafka, Central, API, Registry o Front, las para.
5. Abre el Front de Railway: WS-01, WS-02 y WS-03 deben salir DISPONIBLES en unos segundos.

Para parar: `docker compose --env-file .env -f docker-compose.yml down`.

### Repartirlo en dos PCs

Copia a los dos PCs la carpeta del proyecto con `.env` y `ws_creds/` y ejecuta:

```bash
# PC 1: clima y operarios
docker compose build wm_ws_m_01
docker compose up -d wm_w wm_fo_01 wm_fo_02 wm_fo_03

# PC 2: estaciones
docker compose build wm_ws_m_01
docker compose up -d wm_ws_m_01 wm_ws_e_01 wm_ws_m_02 wm_ws_e_02 wm_ws_m_03 wm_ws_e_03
```

No arranques la misma estación en dos PCs a la vez.

### Variables en Railway

| Servicio | Variables | Otros ajustes |
|---|---|---|
| WM_Central | `REGISTRY_URL`, `CENTRAL_RSA_PRIVATE_KEY`, `CENTRAL_API_KEY`, `CENTRAL_SSL=0`, `WM_DB_PATH`, `WM_AUDIT_FILE` | Volumen en `/app/data`, dominio al puerto 3000, TCP Proxy al 9000 |
| WM_Registry | `REGISTRY_PORT=9200`, `REGISTRY_SSL=0`, `REGISTRY_ADMIN_TOKEN`, `WM_DB_PATH`, `WM_AUDIT_FILE` | Volumen en `/app/data`, dominio al puerto 9200, start command `python -u WM_Registry.py --port 9200` |
| Front | `API_CENTRAL_URL` (URL de la Central) | Root directory `/front` |

- La Central valida **siempre** las credenciales de cada WS contra la API REST del Registry, así una baja se aplica al momento.
- Railway pone el TLS en su dominio público. Por eso el navegador ve el certificado de Railway y no el autofirmado.
- Cada push a `main` vuelve a desplegar los tres servicios. Las estaciones se reconectan solas.

### Tokens de las estaciones (`ws_creds/`)

El Registry solo acepta renovar o dar de baja una estación si se presenta su token vigente. El token cambia cada vez que se da de alta o se renueva, así que hay que copiar `ws_creds/` justo antes de pasar a otro PC.

**Si una estación no conecta y su Monitor muestra un 409**, el token de ese PC ya no vale. Con sus contenedores en marcha, ejecuta en PowerShell (el valor de `REGISTRY_ADMIN_TOKEN` está en las variables de WM_Registry en Railway):

```powershell
$t = Read-Host "Token de admin"
Invoke-RestMethod -Method Delete -Uri "https://wmregistry-production-7b31222a.up.railway.app/api/registry/stations/WS-01" -Headers @{"X-Admin-Token"=$t}
```

El Monitor se da de alta solo y guarda el token nuevo.

### Menús

| Contenedor | Entrar | Opciones |
|---|---|---|
| Monitor | `docker attach wm_ws_m_01` | [1] alta, [2] baja, [3] autenticar, [4] estado |
| Operario | `docker attach wm_fo_01` | Pedir un riego |
| Clima | `docker attach wm_w` | [1] cambiar ciudad, [2] simular alerta, [3] quitar simulaciones, [4] estado, [5] recargar ciudades |

Para salir sin parar el contenedor: `Ctrl+P` y `Ctrl+Q`.

- Con `AUTO_REGISTER=1`, tras una baja [2] el Monitor se vuelve a dar de alta solo en 1 o 2 segundos.
- La simulación de clima va por ciudad: afecta a todas las estaciones que la comparten.
- Una alerta por frío real se quita devolviendo la ciudad con [1]; la opción [3] solo quita simulaciones.

### Comprobar el certificado con tu nombre

```powershell
docker exec wm_ws_m_01 openssl x509 -in certs/registry.crt -noout -subject -issuer
```

Debe salir `CN = Sergio Cortes Netlennii`. `https://localhost:9200` solo abre con `iniciar_local.bat`.

### Limitaciones conocidas

- Los operarios trabajan por Kafka y el Front de Railway no los marca como CONECTADO, porque el puerto 9001 no está expuesto.
- Los botones de acción del Front piden la clave `CENTRAL_API_KEY`, la misma del `.env`.

## 1b. Resiliencia

Cada componente se puede parar y volver a arrancar sin reiniciar los demás. Para probarlo en local:
`docker stop <contenedor>`, comprobar el resto y `docker start <contenedor>`.

| Si cae... | Qué deja de funcionar | Qué sigue funcionando | Al volver |
|---|---|---|---|
| API_Central (`wm_api_central`) | El Front avisa "API_Central no disponible"; WM_W no puede notificar | Central, riegos, operarios, Registry | El Front y WM_W se recuperan solos |
| WM_Central | No se admiten riegos nuevos | El riego en curso termina en la WS | Las WS se re-autentican, el resultado pendiente se registra y llega al operario |
| WM_Registry | Altas y bajas | Riegos y WS ya registradas (también si la Central se reinicia) | Se vuelven a admitir altas |
| Kafka | Peticiones y órdenes nuevas | Paneles, Front y riego en curso | Se entregan los mensajes pendientes. Se puede arrancar todo con Kafka caído |
| WM_W | Alertas de clima | Todo lo demás | Reenvía el estado del clima en el siguiente ciclo |
| Monitor (WM_WS_M) | Su WS queda DESCONECTADA y no admite riegos, ni manuales | Su riego en curso termina; el resto de WS | Se re-autentica sola |
| Engine (WM_WS_E) | Su WS queda AVERIADA y se avisa al operario | El resto de WS | Envía el resultado parcial del riego interrumpido |
| Operario (WM_FO) | Su panel | El riego sigue | Ve el resultado de su servicio |
| Front | La página | Todo lo demás | - |

Cómo está hecho:
- `ResilientProducer` (`common/kafka_config.py`): cola de salida con reintentos y caducidad por mensaje. Se cifra al enviar, con la clave vigente.
- Los mensajes que Kafka repite tras una caída se descartan por su identificador. Las peticiones de riego de más de 60 s (`REQUEST_MAX_AGE_S`) se rechazan en vez de ejecutarse tarde.
- El Monitor envía un latido (`PING`) cada 5 s; la Central da la WS por desconectada tras 20 s sin recibirlo.
- El Engine guarda el riego en curso en `ws_state/` cada segundo para no perder lo ya regado.
- La Central vigila Kafka, Registry, WM_W y OpenWeather, y muestra sus caídas y restauraciones en su panel, en el Front y en la auditoría.

**API_Central independiente.** `python API_Central.py --port 3100 --central https://wm_central:3000` la ejecuta como proceso propio que reenvía las peticiones a WM_Central. En local ya funciona así. En Railway sigue integrada en WM_Central (parar ese servicio para las dos). Para separarla allí hay que crear un servicio más con este repositorio, start command `python -u API_Central.py` y `CENTRAL_URL=https://<central>.up.railway.app`, y poner su dominio en `API_CENTRAL_URL` del Front y de WM_W.

## 2. Seguridad implementada (requisitos del PDF)

### Canal seguro WM_WS_M ↔ WM_Registry (HTTPS)
- API REST: `PUT/POST /api/registry/stations/<ws_id>` (alta o renovación), `DELETE` (baja), `GET` (consulta), `POST /api/registry/verify` (lo usa la Central).
- El Monitor **verifica el certificado** del Registry (`common/registry_tls.py`): en local/Docker confía solo en `certs/registry.crt` (autofirmado); en Railway usa las CAs del sistema. Sin certificado válido la conexión se rechaza (protección MITM). `REGISTRY_INSECURE=1` desactiva la verificación solo para depurar.
- El token que devuelve el Registry tiene 192 bits aleatorios (`secrets.token_urlsafe`) y en la BD **solo se guarda su hash SHA-256**; se compara en tiempo constante (`hmac.compare_digest`).
- Renovar o dar de baja una WS ya registrada exige presentar su token vigente (`Authorization: Bearer <token>`), así nadie puede suplantar ni borrar otra estación (409/403 en caso contrario).
- El Monitor guarda su token en `ws_creds/<WS>.json` (permisos 600) para sobrevivir a reinicios; la clave simétrica nunca se guarda en disco.

### Autenticación WS ↔ Central y claves únicas
- Sin alta en el Registry la Central deniega la autenticación (`AUTH_FAIL`).
- Handshake híbrido: la Central envía su clave pública **RSA-2048**; el Monitor cifra con **RSA-OAEP (SHA-256)** una clave de sesión y, con ella, sus credenciales, de modo que el token nunca viaja en claro.
- Si la autenticación es correcta, la Central genera una clave simétrica **única por WS** y se la devuelve al Monitor (cifrada con la clave de sesión), que la pasa al Engine.

### Cifrado simétrico del canal Central ↔ WS (sockets y Kafka)
- Algoritmo: **AES-256-GCM** (cifrador de bloque AES del temario, en modo autenticado GCM: confidencialidad + integridad en una sola operación).
- Formato: base64url de versión | timestamp | nonce de 12 bytes | texto cifrado + tag de 16 bytes; la cabecera va como dato autenticado (AAD).
- Anti-replay: se rechazan los mensajes con más de 120 s (TTL). Los mensajes en claro o que no se pueden descifrar se descartan y se auditan.

### Revocación / restauración de claves
- Botón en el panel de la Central (o `DELETE /api/central/stations/<ws_id>/keys`).
- La Central manda `BLOCK` cifrado al Engine, borra las claves, deja la WS **FUERA DE SERVICIO**, avisa al Monitor con la trama `KEYS_REVOKED` y cierra el socket.
- El Monitor **no se re-autentica solo**: hay que pulsar la opción **[3]** de su menú, que hace una nueva autenticación y recibe una clave nueva (distinta de la anterior).

### Auditoría estructurada
Cada evento se guarda en la tabla `audit_logs` y en `logs/audit.jsonl` (un JSON por línea) con:
`timestamp`, `actor` (quién), `source_ip` (desde dónde: IP de la WS o del operario), `action` (qué), `category` (SECURITY / OPERATION / WEATHER), `severity` (INFO / WARNING / CRITICAL) y `details` (parámetros).
Se registran: autenticaciones correctas y fallidas, altas/bajas/renovaciones en el Registry, revocaciones, tramas sin cifrar o que no se pueden descifrar (posible MITM), fugas, cambios de estado de cada WS, bloqueos, alertas de clima y errores. Se consulta en `GET /api/central/audit`. Con la Central y el Registry separados (Railway), las altas, bajas y renovaciones se guardan en la BD del Registry y no salen en esa consulta ni en el Front.

### API_Central protegida
Las consultas GET son públicas (el Front es una página pública). Las rutas que modifican el sistema (acciones sobre una WS, revocar claves, cambiar ciudad y alertas de WM_W) exigen la cabecera `X-API-Key` con el valor de `CENTRAL_API_KEY`; si falta o es incorrecta se responde 401 y se audita `API_AUTH_FAILED` con la IP. Las entradas no numéricas (`duration`, `limit`) devuelven 400.

### Kafka (opcional, valorado)
`common/kafka_config.py` admite SSL/TLS y SASL por variables de entorno (`KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`, `KAFKA_SSL_CAFILE`). Con el broker actual de Railway (sin SASL) no hace falta tocar nada. Si se activa, hay que añadir esas variables a cada servicio en `docker-compose.yml` y en Railway; las ACL se definen en el broker por usuario.

## 3. Prueba de seguridad automática

```bash
python tests/test_seguridad_e2e.py
```

Arranca Registry (HTTPS) y Central sin Kafka y comprueba 20 puntos: HTTPS verificado, rechazo sin certificado, hash del token, protección de re-registro/baja, autenticación, denegación sin registro, revocación con `KEYS_REVOKED`, que no hay re-autenticación automática, nueva clave tras la opción [3], baja efectiva y formato de la auditoría.
