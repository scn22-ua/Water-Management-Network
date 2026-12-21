# -*- coding: utf-8 -*-
"""
WM_W - Weather Control Office (Release 2)
Asignatura: Sistemas Distribuidos (SD 26/27) - Water Management Network

Cada 4 segundos consulta OpenWeather (Current Weather Data) para las ciudades
donde se ubican las estaciones de riego (WS) y notifica a WM_Central, vía
API_Central, las alertas (temperatura < 0 C o precipitación) y su cancelación.

Fiabilidad (mejoras respecto a la versión anterior):
  * Si OpenWeather falla (red, 401, 404, 429, 5xx) NO se inventa "20 C Clear":
    se conserva el último dato bueno de esa ciudad y no se cancela ninguna alerta.
  * Se respeta el límite del plan FREE (60 llamadas/min): una sola llamada por
    ciudad distinta y, si hay muchas ciudades, se espacia la consulta de cada una.
  * Las ciudades se consultan en paralelo y el ciclo es de ritmo fijo (4 s).
  * El estado se sincroniza con el que tiene la Central (si la Central se
    reinicia o pierde una notificación, WM_W la reenvía en el siguiente ciclo).
  * El fichero de ciudades se recarga en caliente al modificarse.

Uso:
    python WM_W.py <api_central_url> [--api-key <OPENWEATHER_KEY>] [--cities-file <ruta>] [--web-port 5000]

Formato del fichero de ciudades (una estación por línea):
    WS-01 Alicante
    WS-04 Madrid,ES
"""

import os
import sys
import math
import time
import threading
import datetime
import logging
from collections import deque
from concurrent.futures import ThreadPoolExecutor

import requests
import urllib3

# API_Central sirve HTTPS con un certificado autofirmado (CN = autor de la práctica).
# CENTRAL_CA_CERT = ruta a certs/central.crt para validarlo; si no se indica, no se valida la cadena.
CENTRAL_VERIFY = os.environ.get("CENTRAL_CA_CERT") or False
if CENTRAL_VERIFY is False:
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
from flask import Flask, render_template_string, jsonify, request as flask_request

if sys.platform.startswith('win'):
    try:
        sys.stdout.reconfigure(encoding='utf-8')
        sys.stderr.reconfigure(encoding='utf-8')
    except Exception:
        pass

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] [WM_W] %(message)s',
    datefmt='%H:%M:%S'
)
logger = logging.getLogger("WM_W")
logging.getLogger('werkzeug').setLevel(logging.WARNING)

OPENWEATHER_URL = "https://api.openweathermap.org/data/2.5/weather"
ADVERSE_CONDITIONS = {"Rain", "Drizzle", "Thunderstorm", "Snow", "Squall", "Tornado"}
FREEZING_C = 0.0

POLL_INTERVAL_S = float(os.environ.get("WM_W_POLL_SECONDS", 4.0))
# Plan FREE de OpenWeather: 60 llamadas/min. Dejamos margen.
OW_MAX_CALLS_PER_MIN = int(os.environ.get("OW_MAX_CALLS_PER_MIN", 50))
# Tiempo máximo que se considera válido el último dato bueno si OpenWeather falla.
STALE_MAX_S = float(os.environ.get("WM_W_STALE_SECONDS", 600))
HTTP_TIMEOUT_S = 4.0

w_app = Flask(__name__)
w_office_global = None


def _norm_city(city: str) -> str:
    return " ".join((city or "").split()).lower()


W_HTML = """<!DOCTYPE html>
<html lang="es">
<head>
    <meta charset="UTF-8">
    <link rel="icon" href="data:,">
    <title>WM_W - Weather Control Office</title>
    <style>
        body { font-family: Arial, sans-serif; margin: 20px; background: #fff; color: #000; }
        h1 { font-size: 18px; border-bottom: 1px solid #000; padding-bottom: 4px; margin-bottom: 6px; }
        .info { background: #f0f0f0; border: 1px solid #bbb; padding: 6px 10px; font-size: 12px; margin-bottom: 14px; }
        .grid { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; margin-bottom: 16px; }
        .bloque { border: 1px solid #ccc; padding: 12px; background: #fafafa; }
        .titulo { font-size: 12px; font-weight: bold; text-transform: uppercase; border-bottom: 1px solid #ddd; padding-bottom: 4px; margin-bottom: 10px; }
        label { display: block; font-size: 12px; margin: 6px 0 2px; }
        input, select { width: 96%; padding: 5px; border: 1px solid #bbb; font-size: 13px; }
        button { background: #336699; color: #fff; border: 1px solid #224488; padding: 6px 12px; font-size: 13px; cursor: pointer; margin-top: 8px; }
        button:hover { background: #224488; }
        table { width: 100%; border-collapse: collapse; font-size: 12px; margin-bottom: 14px; }
        th, td { border: 1px solid #bbb; padding: 5px 8px; text-align: left; }
        th { background: #e8e8e8; }
        .alerta { background: #f8d7da; color: #721c24; font-weight: bold; padding: 2px 6px; border: 1px solid #aaa; }
        .ok { background: #d4edda; color: #155724; font-weight: bold; padding: 2px 6px; border: 1px solid #aaa; }
        .warn { background: #fff3cd; color: #856404; font-weight: bold; padding: 2px 6px; border: 1px solid #aaa; }
        .msg { font-size: 12px; margin-top: 6px; min-height: 14px; }
        .logs { border: 1px solid #bbb; background: #fafafa; height: 160px; overflow-y: auto; font-family: "Courier New", monospace; font-size: 11.5px; padding: 6px 8px; }
    </style>
</head>
<body>
    <h1>Weather Control Office - WM_W</h1>
    <div class="info">
        API_Central: <strong>{{ api_url }}</strong> &nbsp;|&nbsp;
        Ciclo consulta: <strong>{{ poll }}s</strong> &nbsp;|&nbsp;
        OpenWeather Key: <strong>{{ has_key }}</strong> &nbsp;|&nbsp;
        Central: <strong id="txtCentral">-</strong> &nbsp;|&nbsp;
        Ultimo ciclo: <strong id="txtCiclo">-</strong>
    </div>
    <div class="grid">
        <div class="bloque">
            <div class="titulo">Cambiar Ciudad de una Estacion (Tiempo Real)</div>
            <label>Estacion:</label>
            <select id="wsId"></select>
            <label>Nueva Ciudad (ej: Oslo, Madrid, Alicante,ES, London):</label>
            <input type="text" id="city" placeholder="Madrid">
            <button onclick="cambiarCiudad()">Actualizar Ciudad</button>
            <div class="msg" id="msgCiudad"></div>
        </div>
        <div class="bloque">
            <div class="titulo">Simulacion Manual de Clima (Pruebas)</div>
            <label>Ciudad:</label>
            <input type="text" id="simCity" placeholder="Alicante">
            <label>Temperatura (C) / Condicion:</label>
            <div style="display:flex;gap:6px;">
                <input type="number" id="simTemp" value="-2" step="0.5" style="width:45%;">
                <select id="simCond" style="width:50%;">
                    <option value="Clear">Clear (Despejado)</option>
                    <option value="Clouds">Clouds (Nublado)</option>
                    <option value="Rain">Rain (Lluvia)</option>
                    <option value="Drizzle">Drizzle (Llovizna)</option>
                    <option value="Snow">Snow (Nieve)</option>
                    <option value="Thunderstorm">Thunderstorm (Tormenta)</option>
                </select>
            </div>
            <button onclick="simularClima()">Aplicar Simulacion</button>
            <button onclick="limpiarSimulacion()" style="background:#e8e8e8;color:#000;border-color:#999;">Usar OpenWeather Real</button>
            <div class="msg" id="msgSim"></div>
        </div>
    </div>
    <table>
        <thead>
            <tr><th>WS</th><th>Ciudad</th><th>Temp (C)</th><th>Condicion</th><th>Fuente</th><th>Dato de</th><th>Estado Clima</th></tr>
        </thead>
        <tbody id="tbody"></tbody>
    </table>
    <div class="titulo">Mensajes de WM_W</div>
    <div class="logs" id="logs"></div>
    <script>
        function esc(v){return String(v===null||v===undefined?'':v).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));}
        let wsCargadas = '';
        async function cargar() {
            try {
                const d = await (await fetch('/api/weather/status', {cache:'no-store'})).json();
                document.getElementById('txtCentral').innerHTML = d.central_ok ? '<span class="ok">CONECTADA</span>' : '<span class="alerta">SIN CONEXION</span>';
                document.getElementById('txtCiclo').innerText = d.last_cycle || '-';
                const st = d.stations || [];
                const ids = st.map(s => s.ws_id).join(',');
                if (ids !== wsCargadas) {
                    const sel = document.getElementById('wsId'); const prev = sel.value;
                    sel.innerHTML = st.map(s => `<option value="${esc(s.ws_id)}">${esc(s.ws_id)} (${esc(s.city)})</option>`).join('');
                    if (prev) sel.value = prev;
                    wsCargadas = ids;
                }
                document.getElementById('tbody').innerHTML = st.map(s => {
                    let estado;
                    if (s.error && s.temp_c === null) estado = `<span class="warn">SIN DATOS: ${esc(s.error)}</span>`;
                    else if (s.alert) estado = `<span class="alerta">ALERTA (PARADA)</span> ${esc(s.reason || '')}`;
                    else estado = '<span class="ok">FAVORABLE</span>';
                    if (s.error && s.temp_c !== null) estado += ` <span class="warn">(${esc(s.error)})</span>`;
                    return `<tr>
                        <td><strong>${esc(s.ws_id)}</strong></td>
                        <td>${esc(s.city)}</td>
                        <td>${s.temp_c !== null && s.temp_c !== undefined ? Number(s.temp_c).toFixed(1) : '-'}</td>
                        <td>${esc(s.condition || '-')}</td>
                        <td>${esc(s.source || '-')}</td>
                        <td>${esc(s.updated || '-')}</td>
                        <td>${estado}</td>
                    </tr>`;
                }).join('') || '<tr><td colspan="7">Esperando datos de API_Central...</td></tr>';
                document.getElementById('logs').innerHTML = (d.messages || []).map(m => `<div>[${esc(m.t)}] ${esc(m.msg)}</div>`).join('');
            } catch(e) {
                document.getElementById('txtCentral').innerHTML = '<span class="alerta">WM_W NO RESPONDE</span>';
            }
        }
        async function enviar(url, method, body, msgId) {
            try {
                const r = await fetch(url, {method, headers:{'Content-Type':'application/json'}, body: JSON.stringify(body)});
                const d = await r.json().catch(() => ({}));
                document.getElementById(msgId).innerText = r.ok ? (d.message || 'OK') : ('Error: ' + (d.error || r.status));
            } catch (e) { document.getElementById(msgId).innerText = 'Error: ' + e.message; }
            cargar();
        }
        function cambiarCiudad() {
            const ws_id = document.getElementById('wsId').value.trim().toUpperCase();
            const city = document.getElementById('city').value.trim();
            if(!ws_id || !city) return;
            enviar('/api/weather/city', 'PUT', {ws_id, city}, 'msgCiudad');
        }
        function simularClima() {
            const city = document.getElementById('simCity').value.trim();
            const temp_c = parseFloat(document.getElementById('simTemp').value);
            const condition = document.getElementById('simCond').value;
            if(!city || Number.isNaN(temp_c)) return;
            enviar('/api/weather/simulate', 'POST', {city, temp_c, condition}, 'msgSim');
        }
        function limpiarSimulacion() {
            const city = document.getElementById('simCity').value.trim();
            enviar('/api/weather/simulate', 'DELETE', {city}, 'msgSim');
        }
        setInterval(cargar, 2000);
        cargar();
    </script>
</body>
</html>
"""


@w_app.route('/')
def w_index():
    o = w_office_global
    if o and o.api_key:
        has_key = "CONFIGURADA"
    else:
        has_key = "NO CONFIGURADA (solo simulacion)"
    return render_template_string(
        W_HTML,
        api_url=o.api_central_url if o else "-",
        has_key=has_key,
        poll=POLL_INTERVAL_S,
    )


@w_app.route('/api/weather/status', methods=['GET'])
def w_status():
    o = w_office_global
    if not o:
        return jsonify({"stations": []}), 200
    with o.lock:
        stations = [dict(v) for _, v in sorted(o.last_report.items())]
        messages = list(o.messages)
    return jsonify({
        "stations": stations,
        "central_ok": o.central_ok,
        "last_cycle": o.last_cycle,
        "messages": messages,
        "simulated": o.simulated_cities,
    }), 200


@w_app.route('/api/weather/city', methods=['PUT'])
def w_set_city():
    data = flask_request.get_json(silent=True) or {}
    ws_id = (data.get("ws_id") or "").strip().upper()
    city = (data.get("city") or "").strip()
    if not ws_id or not city:
        return jsonify({"error": "Faltan ws_id o city"}), 400
    ok = w_office_global.set_station_city(ws_id, city)
    if ok:
        return jsonify({"success": True, "message": f"{ws_id} -> {city}"}), 200
    return jsonify({"success": False, "error": "API_Central no disponible; se reintentará automáticamente"}), 202


@w_app.route('/api/weather/simulate', methods=['POST', 'DELETE'])
def w_simulate():
    data = flask_request.get_json(silent=True) or {}
    city = (data.get("city") or "").strip()
    o = w_office_global
    if flask_request.method == 'DELETE':
        if city:
            o.clear_simulation(city)
            return jsonify({"success": True, "message": f"Simulación eliminada en {city}"}), 200
        o.clear_simulation(None)
        return jsonify({"success": True, "message": "Todas las simulaciones eliminadas"}), 200
    if not city:
        return jsonify({"error": "Falta city"}), 400
    try:
        temp_c = float(data.get("temp_c", 20.0))
    except (TypeError, ValueError):
        return jsonify({"error": "temp_c no es un número"}), 400
    condition = (data.get("condition") or "Clear").strip() or "Clear"
    o.simulate(city, temp_c, condition)
    return jsonify({"success": True, "message": f"Simulación en {city}: {temp_c} C, {condition}"}), 200


class WeatherControlOffice:
    def __init__(self, api_central_url: str, api_key: str = "", cities_file: str = None, web_port: int = 5000):
        url = (api_central_url or "").strip().rstrip("/")
        if url and not url.startswith(("http://", "https://")):
            url = "http://" + url
        self.api_central_url = url
        self.api_key = (api_key or "").strip()
        self.cities_file = cities_file
        self.cities_file_mtime = None
        self.web_port = web_port
        self.running = True
        self.lock = threading.RLock()

        self.http = requests.Session()      # reutiliza conexiones TCP/TLS
        self.pool = ThreadPoolExecutor(max_workers=8)

        self.pending_city_changes = {}      # {ws_id: city} pendientes de confirmar por la Central
        self.simulated_cities = {}          # {ciudad_normalizada: {"temp_c", "condition"}}
        self.city_cache = {}                # {ciudad_normalizada: {"temp_c","condition","source","ts","error"}}
        self.last_report = {}               # {ws_id: dict} para el panel
        self.messages = deque(maxlen=60)
        self.central_ok = False
        self.last_cycle = None
        self._key_error_logged = False

        if self.cities_file:
            self.reload_cities_file_if_changed(force=True)

    # ------------------------------------------------------------------ util
    def log_msg(self, msg: str, level=logging.INFO):
        logger.log(level, msg)
        with self.lock:
            self.messages.appendleft({"t": datetime.datetime.now().strftime("%H:%M:%S"), "msg": msg})

    def _central(self, method: str, path: str, **kwargs):
        api_key = os.environ.get("CENTRAL_API_KEY", "").strip()
        if api_key:
            headers = dict(kwargs.pop("headers", None) or {})
            headers["X-API-Key"] = api_key
            kwargs["headers"] = headers
        return self.http.request(
            method, f"{self.api_central_url}{path}",
            timeout=HTTP_TIMEOUT_S, verify=CENTRAL_VERIFY, **kwargs
        )

    # --------------------------------------------------------- ciudades
    def reload_cities_file_if_changed(self, force: bool = False):
        path = self.cities_file
        if not path:
            return
        try:
            mtime = os.path.getmtime(path)
        except OSError:
            if force:
                logger.warning(f"Archivo de ciudades '{path}' no encontrado.")
            return
        if not force and mtime == self.cities_file_mtime:
            return
        self.cities_file_mtime = mtime
        try:
            with open(path, "r", encoding="utf-8-sig") as f:
                for line in f:
                    line = line.strip()
                    if not line or line.startswith("#"):
                        continue
                    parts = line.replace(";", " ").replace("=", " ").split(None, 1)
                    if len(parts) == 2:
                        self.set_station_city(parts[0].upper(), parts[1].strip(), from_file=True)
            self.log_msg(f"Archivo de ciudades '{path}' cargado.")
        except Exception as e:
            logger.error(f"Error leyendo archivo de ciudades '{path}': {e}")

    def set_station_city(self, ws_id: str, city: str, from_file: bool = False) -> bool:
        ws_id = ws_id.strip().upper()
        city = " ".join(city.split())
        with self.lock:
            prev = self.last_report.get(ws_id, {}).get("city")
        if from_file and prev and _norm_city(prev) == _norm_city(city):
            return True
        with self.lock:
            self.pending_city_changes[ws_id] = city
        return self._push_city(ws_id, city)

    def _push_city(self, ws_id: str, city: str) -> bool:
        try:
            resp = self._central("PUT", f"/api/central/stations/{ws_id}/city", json={"city": city})
            if resp.status_code == 200:
                with self.lock:
                    if self.pending_city_changes.get(ws_id) == city:
                        self.pending_city_changes.pop(ws_id, None)
                    if ws_id in self.last_report:
                        self.last_report[ws_id]["city"] = city
                self.log_msg(f"Ciudad de {ws_id} actualizada a '{city}'.")
                return True
            if resp.status_code == 404:
                with self.lock:
                    self.pending_city_changes.pop(ws_id, None)
                self.log_msg(f"{ws_id} no existe en la Central; ciudad ignorada.", logging.WARNING)
                return False
            logger.warning(f"API_Central respondió {resp.status_code} al cambiar ciudad de {ws_id}")
        except Exception as e:
            logger.warning(f"No se pudo actualizar ciudad en API_Central (se reintentará): {e}")
        return False

    # --------------------------------------------------------- simulación
    def simulate(self, city: str, temp_c: float, condition: str):
        with self.lock:
            self.simulated_cities[_norm_city(city)] = {"temp_c": float(temp_c), "condition": condition}
        self.log_msg(f"Simulación aplicada en {city}: {temp_c} C, {condition}")

    def clear_simulation(self, city):
        with self.lock:
            if city:
                self.simulated_cities.pop(_norm_city(city), None)
                self.city_cache.pop(_norm_city(city), None)
            else:
                for c in list(self.simulated_cities):
                    self.city_cache.pop(c, None)
                self.simulated_cities.clear()
        self.log_msg(f"Simulación eliminada en {city}." if city else "Simulaciones eliminadas. Usando OpenWeather real.")

    # --------------------------------------------------------- OpenWeather
    def _city_ttl(self, n_cities: int) -> float:
        """Separación mínima entre consultas a la misma ciudad para no pasar del límite FREE."""
        if n_cities <= 0:
            return POLL_INTERVAL_S
        return max(POLL_INTERVAL_S, math.ceil(60.0 * n_cities / max(1, OW_MAX_CALLS_PER_MIN)))

    def _query_openweather(self, city: str) -> dict:
        """Devuelve {"temp_c","condition"} o {"error": "..."}."""
        try:
            resp = self.http.get(
                OPENWEATHER_URL,
                params={"q": city, "appid": self.api_key, "units": "metric"},
                timeout=HTTP_TIMEOUT_S,
            )
        except requests.RequestException as e:
            return {"error": f"sin conexión con OpenWeather ({type(e).__name__})"}

        if resp.status_code == 200:
            try:
                data = resp.json()
                temp_c = round(float(data["main"]["temp"]), 2)
                weather_list = data.get("weather") or [{}]
                cond = weather_list[0].get("main") or "Clear"
                return {"temp_c": temp_c, "condition": cond}
            except (ValueError, KeyError, TypeError) as e:
                return {"error": f"respuesta de OpenWeather inválida ({e})"}
        if resp.status_code == 401:
            if not self._key_error_logged:
                self._key_error_logged = True
                self.log_msg("OpenWeather rechaza la API key (401). Revisa OPENWEATHER_API_KEY "
                             "(una key nueva puede tardar hasta 2 h en activarse).", logging.ERROR)
            return {"error": "API key inválida (401)"}
        if resp.status_code == 404:
            return {"error": "ciudad no encontrada en OpenWeather"}
        if resp.status_code == 429:
            return {"error": "límite de llamadas de OpenWeather (429)"}
        return {"error": f"OpenWeather HTTP {resp.status_code}"}

    def fetch_weather_for_city(self, city: str, ttl: float) -> dict:
        """
        Clima de una ciudad: simulado si hay override de prueba; si no, OpenWeather.
        Si la consulta falla se conserva el último dato bueno (marcado con error)
        en vez de devolver un valor inventado que cancelaría alertas reales.
        """
        key = _norm_city(city)
        now = time.time()
        with self.lock:
            sim = self.simulated_cities.get(key)
            cached = self.city_cache.get(key)
        if sim:
            entry = {"temp_c": sim["temp_c"], "condition": sim["condition"], "source": "SIMULACION", "ts": now, "error": None}
            with self.lock:
                self.city_cache[key] = entry
            return entry

        if not self.api_key:
            return {"temp_c": None, "condition": None, "source": "-", "ts": None,
                    "error": "sin API key de OpenWeather (usa la simulación)"}

        if cached and cached.get("source") == "OPENWEATHER" and not cached.get("error") and now - cached["ts"] < ttl - 0.5:
            return cached   # aún fresco; evita superar el límite de llamadas

        result = self._query_openweather(city)
        if "error" not in result:
            entry = {"temp_c": result["temp_c"], "condition": result["condition"], "source": "OPENWEATHER", "ts": now, "error": None}
            with self.lock:
                prev_err = cached.get("error") if cached else None
                self.city_cache[key] = entry
            if prev_err:
                self.log_msg(f"OpenWeather vuelve a responder para '{city}'.")
            return entry

        # Fallo: mantener el último dato bueno si no está demasiado viejo
        if cached and cached.get("ts") and now - cached["ts"] < STALE_MAX_S and cached.get("temp_c") is not None:
            entry = dict(cached, error=result["error"])
        else:
            entry = {"temp_c": None, "condition": None, "source": "-", "ts": None, "error": result["error"]}
        with self.lock:
            prev_err = cached.get("error") if cached else None
            self.city_cache[key] = entry
        if prev_err != result["error"]:
            self.log_msg(f"Clima de '{city}' no disponible: {result['error']}", logging.WARNING)
        return entry

    # --------------------------------------------------------- ciclo
    def evaluate_cycle(self):
        self.reload_cities_file_if_changed()

        try:
            resp = self._central("GET", "/api/central/stations")
            if resp.status_code != 200:
                raise RuntimeError(f"HTTP {resp.status_code}")
            stations = resp.json().get("stations", [])
            if not self.central_ok:
                self.log_msg(f"Conectado con API_Central ({self.api_central_url}).")
            self.central_ok = True
        except Exception as e:
            if self.central_ok or self.last_cycle is None:
                self.log_msg(f"Sin conexión con API_Central ({self.api_central_url}): {e}", logging.WARNING)
            self.central_ok = False
            self.last_cycle = datetime.datetime.now().strftime("%H:%M:%S")
            return

        # Reintentar cambios de ciudad que la Central no confirmó
        with self.lock:
            pending = dict(self.pending_city_changes)
        for ws_id, city in pending.items():
            self._push_city(ws_id, city)

        # 1. Una sola llamada por ciudad distinta (uso óptimo del API)
        ws_city = {}
        for s in stations:
            ws_id = s["id"]
            ws_city[ws_id] = pending.get(ws_id) or s.get("city") or "Alicante"
        cities = {}
        for city in ws_city.values():
            cities.setdefault(_norm_city(city), city)
        ttl = self._city_ttl(len(cities))
        futures = {k: self.pool.submit(self.fetch_weather_for_city, c, ttl) for k, c in cities.items()}
        weather = {}
        for k, f in futures.items():
            try:
                weather[k] = f.result(timeout=HTTP_TIMEOUT_S + 2)
            except Exception as e:
                weather[k] = {"temp_c": None, "condition": None, "source": "-", "ts": None, "error": str(e)}

        # 2. Evaluar cada estación y sincronizar con la Central
        for s in stations:
            ws_id = s["id"]
            city = ws_city[ws_id]
            w = weather[_norm_city(city)]
            temp_c, cond = w.get("temp_c"), w.get("condition")
            report = {
                "ws_id": ws_id, "city": city, "temp_c": temp_c, "condition": cond,
                "source": w.get("source"), "error": w.get("error"),
                "updated": datetime.datetime.fromtimestamp(w["ts"]).strftime("%H:%M:%S") if w.get("ts") else None,
                "alert": bool(s.get("weather_alert")), "reason": None,
            }

            if temp_c is None:
                # Sin datos: no se toca el estado de alerta que tenga la Central
                with self.lock:
                    self.last_report[ws_id] = report
                continue

            is_freezing = temp_c < FREEZING_C
            is_rain = cond in ADVERSE_CONDITIONS
            is_alert = is_freezing or is_rain
            parts = []
            if is_freezing:
                parts.append(f"Helada ({temp_c} C)")
            if is_rain:
                parts.append(f"Precipitación ({cond})")
            reason = ", ".join(parts) if parts else f"Favorable ({temp_c} C, {cond})"
            report.update(alert=is_alert, reason=reason)
            with self.lock:
                self.last_report[ws_id] = report

            central_alert = bool(s.get("weather_alert"))
            central_temp = s.get("weather_temp")
            temp_changed = central_temp is None or abs(float(central_temp) - float(temp_c)) >= 0.05
            changed = temp_changed or s.get("weather_cond") != cond or _norm_city(s.get("city") or "") != _norm_city(city)
            payload = {"ws_id": ws_id, "city": city, "temp_c": temp_c, "condition": cond, "reason": reason}

            try:
                if is_alert:
                    # Se reenvía en cada ciclo: la Central bloquea también a las WS que
                    # se conecten durante la alerta o terminen su riego.
                    r = self._central("POST", "/api/central/weather/alerts", json=dict(payload, alert=True))
                    if r.status_code == 200 and not central_alert:
                        self.log_msg(f"ALERTA CLIMÁTICA {ws_id} ({city}): {reason}", logging.WARNING)
                elif central_alert:
                    r = self._central("DELETE", f"/api/central/weather/alerts/{ws_id}", json=payload)
                    if r.status_code == 200:
                        self.log_msg(f"Alerta cancelada en {ws_id} ({city}): {temp_c} C, {cond}")
                elif changed:
                    self._central("POST", "/api/central/weather/alerts", json=dict(payload, alert=False))
            except Exception as e:
                logger.warning(f"Error notificando clima de {ws_id} a API_Central: {e}")

        # Latido: la Central muestra si WM_W y OpenWeather funcionan
        consulted = [w for w in weather.values() if w.get("source") != "SIMULACION"]
        openweather_ok = any(not w.get("error") for w in consulted) if consulted and self.api_key else None
        try:
            self._central("PUT", "/api/central/weather/status", json={"openweather_ok": openweather_ok})
        except Exception as e:
            logger.warning(f"No se pudo enviar el latido a API_Central: {e}")

        # Quitar del panel estaciones dadas de baja
        ids = {s["id"] for s in stations}
        with self.lock:
            for ws_id in list(self.last_report):
                if ws_id not in ids:
                    self.last_report.pop(ws_id, None)
        self.last_cycle = datetime.datetime.now().strftime("%H:%M:%S")

    def polling_loop(self):
        next_run = time.monotonic()
        while self.running:
            try:
                self.evaluate_cycle()
            except Exception as e:
                logger.exception(f"Error inesperado en el ciclo de WM_W: {e}")
            next_run += POLL_INTERVAL_S
            delay = next_run - time.monotonic()
            if delay < 0:            # el ciclo tardó más de 4 s: no acumular retraso
                next_run = time.monotonic()
                delay = 0
            time.sleep(delay)

    # --------------------------------------------------------- menú
    def print_menu(self):
        print("\n--- MENU WM_W (Weather Control Office) ---")
        print("  [1] Cambiar ciudad de una estacion (tiempo real)")
        print("  [2] Simular alerta / clima en una ciudad")
        print("  [3] Quitar simulaciones y volver a OpenWeather real")
        print("  [4] Ver estado meteorologico actual")
        print("  [5] Recargar archivo de ciudades")
        print("  [h] Mostrar este menu")
        print("------------------------------------------\n")

    def console_menu_loop(self):
        if not sys.stdin or not sys.stdin.isatty():
            while self.running:
                time.sleep(5)
            return

        self.print_menu()
        while self.running:
            try:
                cmd = input().strip().lower()
            except (EOFError, KeyboardInterrupt):
                break
            try:
                if cmd == "1":
                    ws_id = input("ID Estacion (ej: WS-01): ").strip().upper()
                    city = input("Nueva ciudad (ej: Oslo, Madrid, Alicante,ES): ").strip()
                    if ws_id and city:
                        ok = self.set_station_city(ws_id, city)
                        print("Ciudad actualizada." if ok else "Central no disponible: se reintentará automáticamente.")
                elif cmd == "2":
                    city = input("Ciudad a simular: ").strip()
                    temp = float(input("Temperatura en C (ej: -3): ").strip().replace(",", "."))
                    cond = input("Condicion (Clear / Clouds / Rain / Snow / Drizzle / Thunderstorm): ").strip() or "Clear"
                    if city:
                        self.simulate(city, temp, cond.capitalize())
                elif cmd == "3":
                    self.clear_simulation(None)
                elif cmd == "4":
                    with self.lock:
                        rows = sorted(self.last_report.items())
                    for ws_id, r in rows:
                        flag = "ALERTA" if r["alert"] else "OK"
                        t = "-" if r["temp_c"] is None else r["temp_c"]
                        extra = f" | {r['error']}" if r.get("error") else ""
                        print(f"  {ws_id}: {r['city']} | {t} C | {r['condition']} | {r['source']} | {flag}{extra}")
                elif cmd == "5":
                    if self.cities_file:
                        self.reload_cities_file_if_changed(force=True)
                    else:
                        path = input("Ruta del archivo de ciudades: ").strip()
                        if path:
                            self.cities_file = path
                            self.reload_cities_file_if_changed(force=True)
                elif cmd in ("h", "help", "?"):
                    self.print_menu()
            except ValueError:
                print("Valor no válido.")
            except Exception as e:
                print(f"Error: {e}")

    def run(self):
        threading.Thread(target=self.polling_loop, daemon=True).start()
        threading.Thread(
            target=lambda: w_app.run(host="0.0.0.0", port=self.web_port, debug=False, use_reloader=False),
            daemon=True
        ).start()
        self.console_menu_loop()


def _arg(name: str, default=None):
    if name in sys.argv:
        idx = sys.argv.index(name)
        if idx + 1 < len(sys.argv):
            return sys.argv[idx + 1]
    return default


def main():
    global w_office_global

    api_url = os.environ.get("API_CENTRAL_URL", "http://127.0.0.1:3000")
    if len(sys.argv) >= 2 and not sys.argv[1].startswith("--"):
        api_url = sys.argv[1]
    api_key = _arg("--api-key", os.environ.get("OPENWEATHER_API_KEY", ""))
    cities_file = _arg("--cities-file", os.environ.get("WM_W_CITIES_FILE"))
    web_port = int(_arg("--web-port", os.environ.get("WM_W_WEB_PORT", 5000)))

    print("=" * 65)
    print("   WM_W - WEATHER CONTROL OFFICE (Release 2)")
    print(f"   * API_Central URL : {api_url}")
    print(f"   * OpenWeather Key : {'Configurada' if api_key else 'No configurada (solo simulacion)'}")
    print(f"   * Archivo ciudades: {cities_file or '-'}")
    print(f"   * Panel Web WM_W  : http://localhost:{web_port}")
    print("=" * 65)

    w_office_global = WeatherControlOffice(api_url, api_key, cities_file, web_port)
    try:
        w_office_global.run()
    except KeyboardInterrupt:
        pass
    print("\nWM_W detenido.")


if __name__ == "__main__":
    main()
