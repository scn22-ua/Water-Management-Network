# Water Management Network

> **Release 2:** guía de despliegue (Railway + Docker Desktop), seguridad (Registry HTTPS, claves únicas por WS, revocación, auditoría, Kafka SASL/SSL opcional) y prueba automática en [DESPLIEGUE.md](DESPLIEGUE.md). Variables de entorno de ejemplo en `.env.example`.

Práctica de Sistemas Distribuidos (26/27).

## Arranque rápido (descargando el ZIP de GitHub)

Solo hace falta **Docker Desktop** abierto. Todo corre en local: Kafka, WM_Central + API_Central,
WM_Registry, Front, WM_W (clima), 3 estaciones (WS-01 a WS-03, cada una con su Engine y su Monitor)
y 3 operarios (FO-01 a FO-03).

1. Descomprime el ZIP y entra en la carpeta.
2. Ejecuta `iniciar_local.bat` (Windows, doble clic) o `./iniciar_local.sh` (Linux/Mac).
   La primera vez crea `.env.local` a partir de `.env.local.example`.
3. (Opcional) Pon tu `OPENWEATHER_API_KEY` en `.env.local` y vuelve a ejecutar el script
   para tener clima real. Sin ella todo funciona salvo los datos de OpenWeather.

| Servicio | URL |
|---|---|
| Front (monitorización pública) | https://localhost:8080 |
| Central (panel) | https://localhost:3000 |
| API_Central (contenedor `wm_api_central`) | https://localhost:3100/api/central/health |
| WM_Registry | https://localhost:9200/api/registry/stations |
| Clima (WM_W) | http://localhost:5000 |
| Estaciones WS-01 / WS-02 / WS-03 | http://localhost:3001 / http://localhost:3002 / http://localhost:3003 |
| Operarios FO-01 / FO-02 / FO-03 | http://localhost:4001 / http://localhost:4002 / http://localhost:4003 |

Los certificados HTTPS (a nombre de Sergio Cortes Netlennii), las claves RSA de la Central y las
credenciales de cada estación (`ws_creds/`) **se generan solos al arrancar**; no se suben a GitHub.
El navegador avisará del certificado autofirmado la primera vez: "Avanzado → Continuar".

Menús interactivos: `docker attach wm_ws_m_01`, `docker attach wm_fo_01`, `docker attach wm_w`
(salir sin pararlo: `Ctrl+P` y `Ctrl+Q`). Más estaciones: añade sus servicios al final del comando
del script (p. ej. `iniciar_local.bat wm_ws_m_04 wm_ws_e_04`).
Parar todo: `docker compose --env-file .env.local -f docker-compose.yml -f docker-compose.local.yml down`.

Para el despliegue distribuido con Railway (Kafka, Central, Registry y Front en la nube) copia
`.env.example` a `.env`, rellénalo y sigue [DESPLIEGUE.md](DESPLIEGUE.md) y [RAILWAY.md](RAILWAY.md).
Con el `.env` relleno, `iniciar_railway.bat` arranca en el PC 3 estaciones, 3 operarios y WM_W conectados a Railway.
`iniciar_local.bat`, en cambio, conecta todo a la Central del propio PC y no aparece nada en Railway.

Es un sistema para controlar y simular el riego de diferentes estaciones.

## ¿Qué tiene?

El proyecto está dividido en varias partes:

* `WM_Central.py` → servidor central y panel web.
* `WM_WS_M.py` → monitor de las estaciones.
* `WM_WS_E.py` → motor de las estaciones.
* `WM_FO.py` → programa del operario.
* `common/` → protocolos y configuración de Kafka.
* `database/` → base de datos SQLite.
* `web/` → página web.

Para comunicarse se usan **Sockets TCP** y **Apache Kafka**. Los datos se guardan en **SQLite**.

## Instalar

Necesitas Python y las dependencias del proyecto:

```bash
pip install -r requirements.txt
```

## Ejecutar

Para probarlo todo en el mismo PC, abre varias terminales.

### 1. Central

```bash
python WM_Central.py 9000 caboose.proxy.rlwy.net:37367 --web-port 3000
```

Panel web:

```text
https://localhost:3000   (HTTPS, certificado autofirmado a nombre de Sergio Cortes Netlennii)
```

### 2. Estación WS-01

Monitor:

```bash
python WM_WS_M.py 9101 127.0.0.1:9000 WS-01
```

Motor:

```bash
python WM_WS_E.py caboose.proxy.rlwy.net:37367 127.0.0.1:9101 --ws-id WS-01 --web-port 3001
```

Panel de la estación:

```text
http://localhost:3001
```

### 3. Operario

```bash
python WM_FO.py caboose.proxy.rlwy.net:37367 FO-01
```

Desde aquí se puede solicitar un riego.

También se pueden ejecutar servicios desde un archivo:

```bash
python WM_FO.py caboose.proxy.rlwy.net:37367 FO-01 --file servicios.txt
```

## Estados de una estación

Una estación puede estar en estos estados:

* **DISPONIBLE** → está conectada y preparada.
* **REGANDO** → está realizando un riego.
* **FUGA** → se ha detectado una fuga.
* **FUERA DE SERVICIO** → está bloqueada.
* **DESCONECTADA** → no tiene conexión con la Central.

## Probar una fuga

Desde `WM_WS_E.py`:

```text
k
```

Esto simula una fuga.

Para volver al estado normal:

```text
r
```

También se puede hacer desde el panel web de la estación.

## Ejecutarlo en varios PCs

La Central debe estar en un ordenador y las estaciones y operarios pueden estar en otros.

Por ejemplo, si la Central tiene la IP `192.168.1.50`:

```bash
python WM_WS_M.py 9101 192.168.1.50:9000 WS-01
```

El resto de programas se configuran usando la IP de la Central y el broker de Kafka.

## Railway

El proyecto incluye un `Dockerfile`, por lo que se puede desplegar en Railway.

En Railway hay que configurar el servicio y el acceso a los puertos necesarios.

## Estructura

```text
WM_Central.py
WM_WS_M.py
WM_WS_E.py
WM_FO.py

common/
    protocol.py
    kafka_config.py

database/
    db.py

web/
    templates/
        index.html
```

## HTTPS y certificados autofirmados

WM_Registry, WM_Central (web + API_Central) y el front (Node.js) se sirven por **HTTPS**
con certificados X.509 autofirmados (RSA 2048 + SHA256) generados automáticamente al
arrancar en la carpeta `certs/` (`registry.crt`, `central.crt`, `front.crt`).

Los certificados llevan los datos del autor en el Subject/Issuer:

```text
CN = Sergio Cortes Netlennii
O  = Universidad de Alicante
OU = Sistemas Distribuidos 26/27 - WaterManagement / <servicio>
C  = ES, ST = Alicante, L = Alicante
```

y en el SubjectAltName: `localhost`, `127.0.0.1`, `host.docker.internal`, `wm_registry`,
`wm_central`, `wm_front`, `wm_w` y lo que se añada en `CERT_EXTRA_HOSTS` (separado por comas).
Si un certificado no lleva el nombre, le falta un host o está a punto de caducar, se regenera solo.

Ver el certificado: `openssl x509 -in certs/registry.crt -noout -subject -issuer -ext subjectAltName`
o, en el navegador, el candado de `https://localhost:8080` (front), `https://localhost:3000`
(central) o `https://localhost:9200/api/registry/stations` (registry). Al ser autofirmado,
el navegador avisa la primera vez: "Avanzado → Continuar".

Variables útiles:

| Variable | Efecto |
|---|---|
| `CERT_OWNER_NAME` | Nombre que aparece en el certificado (por defecto `Sergio Cortes Netlennii`) |
| `CERT_EXTRA_HOSTS` | Hosts/IPs extra para el SAN (p. ej. el dominio TCP de Railway) |
| `REGISTRY_SSL`, `CENTRAL_SSL`, `FRONT_SSL` | `1` fuerza HTTPS, `0` fuerza HTTP |
| `REGISTRY_NO_SSL`, `CENTRAL_NO_SSL`, `FRONT_NO_SSL` / `--no-ssl` | Desactivan HTTPS |
| `CENTRAL_CA_CERT` | Ruta a `certs/central.crt` para que WM_W valide el certificado de API_Central |

**Railway:** el proxy HTTP de Railway pone su propio TLS (certificado de Let's Encrypt) y habla
HTTP con el contenedor, así que dentro de Railway los servicios arrancan en HTTP de forma
automática (detectan `RAILWAY_ENVIRONMENT`). Para que se vea el certificado con el nombre del
autor desde Railway, expón el servicio con un **TCP Proxy** de Railway, pon `REGISTRY_SSL=1`
(o `CENTRAL_SSL=1` / `FRONT_SSL=1`) y añade el host del proxy a `CERT_EXTRA_HOSTS`.

Las claves privadas (`certs/*.key`) no se suben al repositorio.

## Clima (WM_W)

```bash
python WM_W.py https://127.0.0.1:3000 --api-key <OPENWEATHER_KEY> --cities-file config/cities.txt --web-port 5000
```

* Cada 4 s consulta OpenWeather (Current Weather Data, `units=metric`) una vez por ciudad distinta.
  Si hay muchas ciudades espacia las consultas para no pasar de las 60 llamadas/min del plan FREE.
* Alerta si la temperatura es < 0 °C o hay precipitación (Rain, Drizzle, Thunderstorm, Snow...).
* Si OpenWeather falla (sin red, key inválida, ciudad inexistente, 429) **no se cancela ninguna alerta**:
  se mantiene el último dato bueno y el error se ve en el panel `http://localhost:5000`.
* Cambiar la ciudad de una WS sin reiniciar: menú `[1]`, panel web, o editar `config/cities.txt`
  (se recarga sola al guardar; en Docker: `docker attach wm_w` para usar el menú).
* Simular clima para probar: menú `[2]` o el panel web.
