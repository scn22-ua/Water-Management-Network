# Despliegue en Railway + 3 ordenadores (corrección)

Esquema del PDF:

| Dónde | Qué |
|---|---|
| **Railway** | Kafka, WM_Central + API_Central + SQLite, WM_Registry, Front |
| **PC 1** | WM_W (clima) y varios WM_FO (operarios) |
| **PC 2** | Varias estaciones (WM_WS_M + WM_WS_E) |
| **PC 3** | Navegador con el Front y el panel de la Central (y más WS/FO si quieres) |

Ningún módulo usa `localhost` para hablar con otro ordenador: todo pasa por los dominios y TCP Proxy de Railway.

> **Antes de nada:** Railway despliega desde GitHub, así que primero hay que subir esta versión al repositorio (rama `main` o la que use Railway). Mientras no se suba, Railway seguirá con la versión antigua (por eso ahora ves las 15 WS como DESCONECTADA).

---

## Paso 0 – Generar la clave RSA de la Central (en tu PC)

```bash
python tools/generar_clave_central.py
```

Te da dos líneas: `CENTRAL_RSA_PRIVATE_KEY=...` (para Railway) y `CENTRAL_PUBKEY_SHA256=...` (para el `.env` de los PCs). Sin la variable, la Central crearía una clave nueva en cada redeploy y la huella de los PCs dejaría de coincidir.

---

## Prompts para el agente de IA de Railway

Pégalos uno a uno. Donde pone `<...>` sustituye por tu valor.

### Prompt 1 – Servicio WM_Central (ya existe: wmcentral)

```
En el servicio wmcentral (repo scn22-ua/Water-Management-Network, Dockerfile de la raíz):
1. Redeploy desde la última versión de la rama main.
2. Variables de entorno:
   REGISTRY_URL=https://<dominio-publico-del-registry>.up.railway.app
   CENTRAL_RSA_PRIVATE_KEY=<pega aquí el valor completo que da tools/generar_clave_central.py, en una sola línea>
   WM_DB_PATH=/app/data/water_management.db
   WM_AUDIT_FILE=/app/data/audit.jsonl
   CENTRAL_SSL=0
   CENTRAL_API_KEY=<inventa una cadena larga aleatoria: protege las acciones de API_Central>
3. Añade un volumen persistente montado en /app/data.
4. El dominio público HTTP debe apuntar al puerto de la variable PORT (la Central sirve el panel y API_Central en PORT).
5. Asegúrate de que hay un TCP Proxy apuntando al puerto interno 9000 (sockets de los Monitores) y dime el host:puerto público que te asigna.
No cambies el start command (el CMD del Dockerfile ya es python -u WM_Central.py 9000 caboose.proxy.rlwy.net:37367).
```

### Prompt 2 – Servicio WM_Registry (nuevo)

```
Crea un servicio nuevo llamado wmregistry en el mismo proyecto, desde el repo scn22-ua/Water-Management-Network, rama main, usando el Dockerfile de la raíz.
1. Custom start command: python -u WM_Registry.py --port 9200
2. Variables de entorno:
   REGISTRY_PORT=9200
   WM_DB_PATH=/app/data/registry.db
   WM_AUDIT_FILE=/app/data/registry_audit.jsonl
   REGISTRY_SSL=0
   REGISTRY_ADMIN_TOKEN=<inventa una cadena larga aleatoria>
3. Volumen persistente montado en /app/data.
4. Genera un dominio público HTTPS que apunte al puerto 9200 y dime la URL.
Railway pone el TLS en el dominio público, así que el contenedor sirve HTTP por dentro.
```

### Prompt 3 – Front (ya existe o nuevo)

```
En el servicio del Front (repo scn22-ua/Water-Management-Network, root directory /front, Dockerfile de esa carpeta):
1. Redeploy desde la última versión de main.
2. Variable de entorno: API_CENTRAL_URL=https://wmcentral-production.up.railway.app
3. El dominio público debe apuntar al puerto de la variable PORT (por defecto 8080).
```

### Prompt 4 – Kafka

```
Comprueba el servicio de Kafka: debe tener el TCP Proxy caboose.proxy.rlwy.net:37367 apuntando a su puerto 9092,
y los advertised listeners deben anunciar ese mismo host:puerto público para que los clientes de fuera de Railway puedan producir y consumir.
No cambies nada si ya está así; solo confírmamelo.
```

### Prompt 5 – Comprobación final

```
Comprueba que los servicios wmcentral, wmregistry, el front y Kafka están en estado Active, y dame:
- la URL pública de wmcentral, wmregistry y del front,
- el host:puerto del TCP Proxy de wmcentral (puerto 9000),
- las últimas 30 líneas de log de wmcentral y de wmregistry.
```

Comprobación rápida desde cualquier navegador:
- `https://<registry>.up.railway.app/api/registry/health` → `{"status":"ok"}`
- `https://wmcentral-production.up.railway.app/api/central/health` → `"status":"ok"`

---

## `.env` de los 3 ordenadores

Copia `.env.example` como `.env` (mismo fichero en los 3 PCs):

```
KAFKA_BROKER=caboose.proxy.rlwy.net:37367
CENTRAL_WS_ADDR=<host-tcp-proxy-central>:<puerto>
API_CENTRAL_URL=https://wmcentral-production.up.railway.app
REGISTRY_URL=https://<registry>.up.railway.app
CENTRAL_PUBKEY_SHA256=<la huella del paso 0>
OPENWEATHER_API_KEY=<tu api key>
CENTRAL_API_KEY=<la misma que pusiste en wmcentral>
AUTO_REGISTER=1
```

Arranque:

```bash
docker compose build
# PC 1 – clima y operarios
docker compose up -d wm_w wm_fo_01 wm_fo_02 wm_fo_03
# PC 2 – estaciones
docker compose up -d wm_ws_m_01 wm_ws_e_01 wm_ws_m_02 wm_ws_e_02 wm_ws_m_03 wm_ws_e_03
# PC 3 – abrir en el navegador el Front y https://wmcentral-production.up.railway.app
```

Menú de un Monitor (alta, baja, re-autenticación tras revocar claves): `docker attach wm_ws_m_01` y salir con `Ctrl+P`, `Ctrl+Q`.
Menú de WM_W (cambiar ciudades en caliente): `docker attach wm_w`.

Las consultas (GET) de API_Central son públicas. Las acciones (bloquear, activar, regar, revocar claves, cambiar ciudad, alertas de clima) piden la cabecera `X-API-Key`: WM_W la envía sola, y el Front y el panel de la Central la piden la primera vez que pulsas una acción y la guardan en el navegador.

## Qué enseñar en la corrección

1. Front y panel de Railway con las WS DISPONIBLE (registradas en el Registry, autenticadas, con clave).
2. Parar un Monitor → la WS pasa a DESCONECTADA.
3. Revocar claves desde el panel → FUERA DE SERVICIO; en el Monitor, opción [3] → vuelve con clave nueva.
4. Cambiar la ciudad de una WS a una con lluvia o helada en WM_W → alerta: si la WS está libre pasa a FUERA DE SERVICIO al momento; si está regando, el riego termina con normalidad (no se corta) y después pasa a FUERA DE SERVICIO, como pide el PDF. Se restaura al volver el buen tiempo.
5. Riego desde un operario del PC 1 a una WS del PC 2.
6. Auditoría en el panel o en `/api/central/audit`, con la IP de cada PC.
