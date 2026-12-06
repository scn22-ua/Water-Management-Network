# -*- coding: utf-8 -*-
"""
WM_W - Weather Control Office (Release 2)
Asignatura: Sistemas Distribuidos (SD 26/27) - Water Management Network

Consulta cada 4 segundos la API de OpenWeather para las ciudades donde se
ubican las estaciones de riego (WS) y notifica alertas o cancelaciones
a WM_Central a través de API_Central.

Uso:
    python WM_W.py <api_central_url> [--api-key <OPENWEATHER_KEY>] [--cities-file <ruta>] [--web-port 5000]
"""

import os
import sys
import time
import threading
import datetime
import logging
import requests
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

w_app = Flask(__name__)
w_office_global = None

W_HTML = """<!DOCTYPE html>
<html lang="es">
<head>
    <meta charset="UTF-8">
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
        table { width: 100%; border-collapse: collapse; font-size: 12px; }
        th, td { border: 1px solid #bbb; padding: 5px 8px; text-align: left; }
        th { background: #e8e8e8; }
        .alerta { background: #f8d7da; color: #721c24; font-weight: bold; padding: 2px 6px; border: 1px solid #aaa; }
        .ok { background: #d4edda; color: #155724; font-weight: bold; padding: 2px 6px; border: 1px solid #aaa; }
    </style>
</head>
<body>
    <h1>Weather Control Office - WM_W</h1>
    <div class="info">
        API_Central: <strong>{{ api_url }}</strong> &nbsp;|&nbsp;
        Ciclo consulta: <strong>4s</strong> &nbsp;|&nbsp;
        OpenWeather Key: <strong>{{ has_key }}</strong>
    </div>
    <div class="grid">
        <div class="bloque">
            <div class="titulo">Cambiar Ciudad de una Estacion (Tiempo Real)</div>
            <label>Estacion (ej: WS-01):</label>
            <input type="text" id="wsId" placeholder="WS-01">
            <label>Nueva Ciudad (ej: Oslo, Madrid, Alicante, London):</label>
            <input type="text" id="city" placeholder="Madrid">
            <button onclick="cambiarCiudad()">Actualizar Ciudad</button>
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
                    <option value="Rain">Rain (Lluvia)</option>
                    <option value="Snow">Snow (Nieve)</option>
                </select>
            </div>
            <button onclick="simularClima()">Aplicar Simulacion</button>
            <button onclick="limpiarSimulacion()" style="background:#e8e8e8;color:#000;border-color:#999;">Usar OpenWeather Real</button>
        </div>
    </div>
    <table>
        <thead>
            <tr><th>WS</th><th>Ciudad</th><th>Temp (C)</th><th>Condicion</th><th>Estado Clima</th></tr>
        </thead>
        <tbody id="tbody"></tbody>
    </table>
    <script>
        async function cargar() {
            try {
                const d = await (await fetch('/api/weather/status')).json();
                document.getElementById('tbody').innerHTML = (d.stations || []).map(s => `
                    <tr>
                        <td><strong>${s.ws_id}</strong></td>
                        <td>${s.city}</td>
                        <td>${s.temp_c !== null ? s.temp_c.toFixed(1) : '-'}</td>
                        <td>${s.condition}</td>
                        <td>${s.alert ? '<span class="alerta">ALERTA (PARADA)</span>' : '<span class="ok">FAVORABLE</span>'}</td>
                    </tr>
                `).join('');
            } catch(e) {}
        }
        async function cambiarCiudad() {
            const ws_id = document.getElementById('wsId').value.trim().toUpperCase();
            const city = document.getElementById('city').value.trim();
            if(!ws_id || !city) return;
            await fetch('/api/weather/city', {method:'PUT', headers:{'Content-Type':'application/json'}, body:JSON.stringify({ws_id, city})});
            cargar();
        }
        async function simularClima() {
            const city = document.getElementById('simCity').value.trim();
            const temp_c = parseFloat(document.getElementById('simTemp').value);
            const condition = document.getElementById('simCond').value;
            if(!city) return;
            await fetch('/api/weather/simulate', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({city, temp_c, condition})});
            cargar();
        }
        async function limpiarSimulacion() {
            const city = document.getElementById('simCity').value.trim();
            await fetch('/api/weather/simulate', {method:'DELETE', headers:{'Content-Type':'application/json'}, body:JSON.stringify({city})});
            cargar();
        }
        setInterval(cargar, 2000);
        cargar();
    </script>
</body>
</html>
"""


@w_app.route('/')
def w_index():
    return render_template_string(
        W_HTML,
        api_url=w_office_global.api_central_url if w_office_global else "-",
        has_key="CONFIGURADA" if (w_office_global and w_office_global.api_key) else "NO CONFIGURADA (Modo Simulación)"
    )


@w_app.route('/api/weather/status', methods=['GET'])
def w_status():
    if not w_office_global:
        return jsonify({"stations": []}), 200
    return jsonify({"stations": list(w_office_global.last_report.values())}), 200


@w_app.route('/api/weather/city', methods=['PUT'])
def w_set_city():
    data = flask_request.get_json(silent=True) or {}
    ws_id = (data.get("ws_id") or "").strip().upper()
    city = (data.get("city") or "").strip()
    if not ws_id or not city:
        return jsonify({"error": "Faltan ws_id o city"}), 400
    ok = w_office_global.set_station_city(ws_id, city)
    return jsonify({"success": ok}), 200 if ok else 500


@w_app.route('/api/weather/simulate', methods=['POST', 'DELETE'])
def w_simulate():
    data = flask_request.get_json(silent=True) or {}
    city = (data.get("city") or "").strip()
    if flask_request.method == 'DELETE':
        if city:
            w_office_global.simulated_cities.pop(city.lower(), None)
        else:
            w_office_global.simulated_cities.clear()
        return jsonify({"success": True}), 200
    if not city:
        return jsonify({"error": "Falta city"}), 400
    temp_c = float(data.get("temp_c", 20.0))
    condition = data.get("condition", "Clear")
    w_office_global.simulated_cities[city.lower()] = {"temp_c": temp_c, "condition": condition}
    return jsonify({"success": True}), 200


class WeatherControlOffice:
    def __init__(self, api_central_url: str, api_key: str = "", cities_file: str = None, web_port: int = 5000):
        self.api_central_url = api_central_url.rstrip("/")
        self.api_key = api_key.strip()
        self.cities_file = cities_file
        self.web_port = web_port
        self.running = True

        # Mapa local de sobrescritura de ciudades y simulaciones
        self.city_overrides = {}
        self.simulated_cities = {}
        self.last_alert_state = {}  # {ws_id: bool}
        self.last_report = {}       # {ws_id: dict}

        if self.cities_file and os.path.exists(self.cities_file):
            self.load_cities_file(self.cities_file)

    def load_cities_file(self, path: str):
        try:
            with open(path, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line or line.startswith("#"):
                        continue
                    parts = line.split(None, 1)
                    if len(parts) == 2:
                        self.set_station_city(parts[0].upper(), parts[1].strip())
        except Exception as e:
            logger.error(f"Error leyendo archivo de ciudades '{path}': {e}")

    def set_station_city(self, ws_id: str, city: str) -> bool:
        ws_id = ws_id.strip().upper()
        city = city.strip()
        self.city_overrides[ws_id] = city
        try:
            resp = requests.put(
                f"{self.api_central_url}/api/central/stations/{ws_id}/city",
                json={"city": city},
                timeout=5
            )
            if resp.status_code == 200:
                logger.info(f"Ciudad de {ws_id} actualizada a '{city}' en API_Central.")
                return True
        except Exception as e:
            logger.warning(f"No se pudo actualizar ciudad en API_Central: {e}")
        return False

    def fetch_weather_for_city(self, city: str) -> dict:
        """
        Obtiene clima para una ciudad (simulado si existe override de prueba,
        o consultando OpenWeather Current Weather Data).
        """
        sim = self.simulated_cities.get(city.lower())
        if sim:
            return {"temp_c": sim["temp_c"], "condition": sim["condition"], "source": "SIM"}

        if not self.api_key:
            return {"temp_c": 21.0, "condition": "Clear", "source": "DEFAULT"}

        try:
            resp = requests.get(
                OPENWEATHER_URL,
                params={"q": city, "appid": self.api_key},
                timeout=5
            )
            if resp.status_code == 200:
                data = resp.json()
                temp_k = data.get("main", {}).get("temp")
                temp_c = round(float(temp_k) - 273.15, 2) if temp_k is not None else 20.0
                weather_list = data.get("weather") or [{}]
                cond = weather_list[0].get("main", "Clear")
                return {"temp_c": temp_c, "condition": cond, "source": "OPENWEATHER"}
            else:
                logger.warning(f"OpenWeather devolvió {resp.status_code} para '{city}'")
        except Exception as e:
            logger.warning(f"Error consultando OpenWeather para '{city}': {e}")

        return {"temp_c": 20.0, "condition": "Clear", "source": "FALLBACK"}

    def evaluate_cycle(self):
        try:
            resp = requests.get(f"{self.api_central_url}/api/central/stations", timeout=5)
            if resp.status_code != 200:
                logger.warning(f"API_Central respondió {resp.status_code}")
                return
            stations = resp.json().get("stations", [])
        except Exception as e:
            logger.warning(f"Error conectando a API_Central ({self.api_central_url}): {e}")
            return

        # 1. Agrupar ciudades únicas para hacer 1 sola llamada REST por ciudad (uso óptimo)
        cities_needed = set()
        ws_city_map = {}
        for s in stations:
            ws_id = s["id"]
            city = self.city_overrides.get(ws_id) or s.get("city") or "Alicante"
            ws_city_map[ws_id] = city
            cities_needed.add(city)

        city_weather_cache = {}
        for city in cities_needed:
            city_weather_cache[city] = self.fetch_weather_for_city(city)

        # 2. Evaluar condiciones adversas por estación y notificar a API_Central
        for s in stations:
            ws_id = s["id"]
            city = ws_city_map[ws_id]
            w = city_weather_cache[city]
            temp_c = w["temp_c"]
            cond = w["condition"]

            is_freezing = temp_c < 0.0
            is_rain = cond in ADVERSE_CONDITIONS
            is_alert = is_freezing or is_rain

            reason_parts = []
            if is_freezing:
                reason_parts.append(f"Helada ({temp_c} C)")
            if is_rain:
                reason_parts.append(f"Precipitación ({cond})")
            reason = ", ".join(reason_parts) if reason_parts else f"Favorable ({temp_c} C, {cond})"

            self.last_report[ws_id] = {
                "ws_id": ws_id,
                "city": city,
                "temp_c": temp_c,
                "condition": cond,
                "alert": is_alert,
            }

            prev_alert = self.last_alert_state.get(ws_id)
            # Notificar si cambia el estado de alerta o periódicamente para mantener datos en panel
            try:
                if is_alert:
                    requests.post(
                        f"{self.api_central_url}/api/central/weather/alerts",
                        json={
                            "ws_id": ws_id,
                            "city": city,
                            "temp_c": temp_c,
                            "condition": cond,
                            "alert": True,
                            "reason": reason
                        },
                        timeout=4
                    )
                    if not prev_alert:
                        logger.warning(f"ALERTA CLIMÁTICA {ws_id} ({city}): {reason}")
                else:
                    if prev_alert:
                        requests.delete(
                            f"{self.api_central_url}/api/central/weather/alerts/{ws_id}",
                            json={"city": city, "temp_c": temp_c, "condition": cond},
                            timeout=4
                        )
                        logger.info(f"Clima favorable restaurado en {ws_id} ({city}): {temp_c} C")
                    elif prev_alert is None or s.get("weather_temp") != temp_c or s.get("weather_cond") != cond:
                        # Actualizar temperatura/condición informativa sin alerta
                        requests.post(
                            f"{self.api_central_url}/api/central/weather/alerts",
                            json={
                                "ws_id": ws_id,
                                "city": city,
                                "temp_c": temp_c,
                                "condition": cond,
                                "alert": False,
                                "reason": reason
                            },
                            timeout=4
                        )
                self.last_alert_state[ws_id] = is_alert
            except Exception as e:
                logger.warning(f"Error notificando clima de {ws_id} a API_Central: {e}")

    def polling_loop(self):
        while self.running:
            self.evaluate_cycle()
            time.sleep(4.0)

    def console_menu_loop(self):
        if not sys.stdin or not sys.stdin.isatty():
            while self.running:
                time.sleep(5)
            return

        print("\n--- MENU WM_W (Weather Control Office) ---")
        print("  [1] Cambiar ciudad de una estacion (tiempo real)")
        print("  [2] Simular alerta / clima en una ciudad")
        print("  [3] Quitar simulacion y volver a OpenWeather real")
        print("  [4] Ver estado meteorologico actual")
        print("------------------------------------------\n")

        while self.running:
            try:
                cmd = input().strip()
                if cmd == "1":
                    ws_id = input("ID Estacion (ej: WS-01): ").strip().upper()
                    city = input("Nueva ciudad (ej: Oslo, Madrid, Alicante): ").strip()
                    if ws_id and city:
                        self.set_station_city(ws_id, city)
                elif cmd == "2":
                    city = input("Ciudad a simular: ").strip()
                    temp = float(input("Temperatura en C (ej: -3): ").strip())
                    cond = input("Condicion (Clear / Rain / Snow): ").strip() or "Clear"
                    self.simulated_cities[city.lower()] = {"temp_c": temp, "condition": cond}
                    print(f"Simulacion aplicada en {city}: {temp} C, {cond}")
                elif cmd == "3":
                    self.simulated_cities.clear()
                    print("Simulaciones eliminadas. Usando OpenWeather real.")
                elif cmd == "4":
                    for ws_id, r in sorted(self.last_report.items()):
                        flag = "ALERTA" if r["alert"] else "OK"
                        print(f"  {ws_id}: {r['city']} | {r['temp_c']} C | {r['condition']} | {flag}")
            except Exception:
                break

    def run(self):
        t_poll = threading.Thread(target=self.polling_loop, daemon=True)
        t_poll.start()

        t_web = threading.Thread(
            target=lambda: w_app.run(host="0.0.0.0", port=self.web_port, debug=False, use_reloader=False),
            daemon=True
        )
        t_web.start()

        self.console_menu_loop()


def main():
    global w_office_global

    api_url = os.environ.get("API_CENTRAL_URL", "http://127.0.0.1:3000")
    if len(sys.argv) >= 2 and not sys.argv[1].startswith("--"):
        api_url = sys.argv[1]

    api_key = os.environ.get("OPENWEATHER_API_KEY", "")
    if "--api-key" in sys.argv:
        idx = sys.argv.index("--api-key")
        if idx + 1 < len(sys.argv):
            api_key = sys.argv[idx + 1]

    cities_file = None
    if "--cities-file" in sys.argv:
        idx = sys.argv.index("--cities-file")
        if idx + 1 < len(sys.argv):
            cities_file = sys.argv[idx + 1]

    web_port = int(os.environ.get("WM_W_WEB_PORT", 5000))
    if "--web-port" in sys.argv:
        idx = sys.argv.index("--web-port")
        if idx + 1 < len(sys.argv):
            web_port = int(sys.argv[idx + 1])

    print("=" * 65)
    print("   WM_W - WEATHER CONTROL OFFICE (Release 2)")
    print(f"   * API_Central URL : {api_url}")
    print(f"   * OpenWeather Key : {'Configurada' if api_key else 'No configurada (modo simulacion)'}")
    print(f"   * Panel Web WM_W  : http://localhost:{web_port}")
    print("=" * 65)

    w_office_global = WeatherControlOffice(api_url, api_key, cities_file, web_port)
    try:
        w_office_global.run()
    except KeyboardInterrupt:
        print("\nWM_W detenido.")


if __name__ == "__main__":
    main()
