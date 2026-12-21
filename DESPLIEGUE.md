# Guía de despliegue y seguridad (Release 2)

## 1. Dónde corre cada módulo

| Módulo | Dónde | Cómo |
|---|---|---|
| Kafka | Railway | Servicio Kafka con TCP Proxy (`KAFKA_BROKER`) |
| WM_Central + API_Central + BD SQLite | Railway | `Dockerfile` (CMD `WM_Central.py 9000 <broker>`) |
| WM_Registry | Railway | Mismo repo, start command `python -u WM_Registry.py` |
| Front (Node.js) | Railway | Carpeta `front/` (su propio `Dockerfile`) |
| WM_W y operarios WM_FO | PC 1 (Docker Desktop) | `docker compose up wm_w wm_fo_01 ...` |
| Estaciones WM_WS_M + WM_WS_E | PC 2 (Docker Desktop) | `docker compose up wm_ws_m_01 wm_ws_e_01 ...` |

### Variables en Railway

**WM_Central**
- `REGISTRY_URL=https://<registry>.up.railway.app` → la Central valida **siempre** las credenciales de cada WS contra la API REST del Registry (así una baja en el Registry se aplica al momento, aunque cada servicio tenga su propia BD).
- TCP Proxy en el puerto 9000 (sockets de los Monitores) → ese host:puerto es `CENTRAL_WS_ADDR` en el `.env` local.

**WM_Registry**
- Start command: `python -u WM_Registry.py`. Railway pone el TLS en su dominio público, así que el contenedor sirve HTTP por dentro y el cliente ve HTTPS con certificado válido.
- `REGISTRY_ADMIN_TOKEN` (opcional): permite al profesor/administrador forzar altas o bajas con la cabecera `X-Admin-Token`.

**Front**
- `API_CENTRAL_URL=https://<central>.up.railway.app`

### En los PCs del laboratorio (Docker Desktop)

```bash
cp .env.example .env      # y rellenar los valores
docker compose build
docker compose up -d wm_w wm_fo_01 wm_fo_02            # PC 1
docker compose up -d wm_ws_m_01 wm_ws_e_01 wm_ws_m_02 wm_ws_e_02   # PC 2
```

Menú de un Monitor (registrarse, darse de baja, re-autenticarse): `docker attach wm_ws_m_01` (salir sin pararlo: `Ctrl+P`, `Ctrl+Q`).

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
Se registran: autenticaciones correctas y fallidas, altas/bajas/renovaciones en el Registry, revocaciones, tramas sin cifrar o que no se pueden descifrar (posible MITM), fugas, cambios de estado de cada WS, bloqueos, alertas de clima y errores. Se consulta en `GET /api/central/audit`.

### API_Central protegida
Las consultas GET son públicas (el Front es una página pública). Las rutas que modifican el sistema (acciones sobre una WS, revocar claves, cambiar ciudad y alertas de WM_W) exigen la cabecera `X-API-Key` con el valor de `CENTRAL_API_KEY`; si falta o es incorrecta se responde 401 y se audita `API_AUTH_FAILED` con la IP. Las entradas no numéricas (`duration`, `limit`) devuelven 400.

### Kafka (opcional, valorado)
`common/kafka_config.py` admite SSL/TLS y SASL por variables de entorno (`KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`, `KAFKA_SSL_CAFILE`). Con el broker actual de Railway (sin SASL) no hace falta tocar nada. Si se activa, hay que añadir esas variables a cada servicio en `docker-compose.yml` y en Railway; las ACL se definen en el broker por usuario.

## 3. Prueba de seguridad automática

```bash
python tests/test_seguridad_e2e.py
```

Arranca Registry (HTTPS) y Central sin Kafka y comprueba 20 puntos: HTTPS verificado, rechazo sin certificado, hash del token, protección de re-registro/baja, autenticación, denegación sin registro, revocación con `KEYS_REVOKED`, que no hay re-autenticación automática, nueva clave tras la opción [3], baja efectiva y formato de la auditoría.
