# Colección de Postman: APIs REST

Peticiones para WM_Registry, API_Central, WM_W (clima), el Front y los paneles de las WS, con tests en cada una.

## Importar en Postman

Opción rápida (sin entorno): importa `WaterManagement_LOCAL_con_clave.postman_collection.json`, que se genera en local con tu `CENTRAL_API_KEY` y no se sube a GitHub. Las URLs de localhost ya van dentro de la colección, así que basta con dejar el entorno en "No Environment" y pulsar **Run**.

Opción con entorno: importa `WaterManagement.postman_collection.json` y `WM_Local.postman_environment.json`, elige **WM Local (Docker)** arriba a la derecha y pon tu clave en `api_key`.

Los certificados son autofirmados: en *Settings > General* desactiva **SSL certificate verification**.

## Variables

| Variable | Por defecto | Uso |
|---|---|---|
| `central_url` | https://localhost:3000 | WM_Central + API_Central |
| `registry_url` | https://localhost:9200 | WM_Registry |
| `weather_url` | http://localhost:5000 | WM_W |
| `front_url` | https://localhost:8080 | Front (proxy a API_Central) |
| `ws_e_url` | http://localhost:3001 | Panel de WM_WS_E 01 |
| `test_ws` | WS-99 | Estación de prueba que se da de alta y de baja |
| `revoke_ws` | WS-02 | WS a la que se revocan las claves |
| `run_destructive` | 0 | Ponlo a 1 para ejecutar "Revocar claves" |

`ws_token` lo rellena sola la petición de alta y lo usan verificar y baja.

## Desde la terminal (Newman)

```powershell
npx newman run postman\WaterManagement.postman_collection.json -e postman\WM_Local.postman_environment.json --env-var "api_key=TU_CENTRAL_API_KEY" --insecure
```
