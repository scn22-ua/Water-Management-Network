# -*- coding: utf-8 -*-
"""
API_Central - Interfaz RESTful de WM_Central (Release 2)
Expone recursos REST (GET, POST, PUT, DELETE) para:
  - Front público (estado de estaciones, registro, tokens, operarios, riegos, auditoría)
  - WM_W (notificación y cancelación de alertas meteorológicas y consulta de ciudades)
  - Gestión de claves simétricas (revocación/restauración ante vulnerabilidades)

Dos formas de ejecutarla:
  1. Integrada en WM_Central (blueprint de Flask), como en Railway.
  2. Como proceso independiente, que se puede parar y arrancar sin afectar al riego:
         python API_Central.py [--port 3100] [--central https://wm_central:3000]
     Reenvía cada petición a WM_Central. Si WM_Central está caída sigue respondiendo:
     devuelve el último estado conocido (central_online = false) o un error 503 claro.
"""

import os
import sys

import datetime
import logging
from flask import Blueprint, jsonify, request
import database.db as db
from common.api_auth import require_api_key, int_arg, client_ip as caller_ip

logger = logging.getLogger("API_Central")

api_central_bp = Blueprint("api_central", __name__, url_prefix="/api/central")

# Referencia inyectada por WM_Central al arrancar
_central_ref = None


def bind_central(central_instance):
    global _central_ref
    _central_ref = central_instance


def _serialize_station(s: dict) -> dict:
    return {
        "id": s["id"],
        "location": s["location"],
        "status": s["status"],
        "flow": round(float(s.get("flow") or 0.0), 2),
        "accumulated_vol": round(float(s.get("accumulated_vol") or 0.0), 2),
        "current_operator": s.get("current_operator"),
        "last_seen": s.get("last_seen"),
        "registered": bool(s.get("registered", 0)),
        "has_token": bool(s.get("auth_token")),
        "has_sym_key": bool(s.get("sym_key")),
        "city": s.get("city") or "Alicante",
        "weather_temp": s.get("weather_temp"),
        "weather_cond": s.get("weather_cond") or "Clear",
        "weather_alert": bool(s.get("weather_alert", 0)),
        "pending_weather_stop": bool(s.get("pending_weather_stop", 0)),
    }


@api_central_bp.route("/health", methods=["GET"])
def api_health():
    return jsonify({
        "status": "ok",
        "service": "API_Central",
        "central_bound": _central_ref is not None,
        "timestamp": datetime.datetime.now().isoformat()
    }), 200


@api_central_bp.route("/status", methods=["GET"])
def api_full_status():
    """Devuelve el cuadro de mando completo consumido por el Front público."""
    stations = [_serialize_station(s) for s in db.get_all_stations()]
    operators = db.get_all_operators()

    connected_fos = set()
    if _central_ref:
        with _central_ref.fo_socket_lock:
            connected_fos = set(_central_ref.authenticated_fo_sockets.keys())

    active_watering_ops = {
        s["current_operator"]: s["id"]
        for s in stations if s["status"] == "WATERING" and s.get("current_operator")
    }

    ops_out = []
    for op in operators:
        op_id = op["id"]
        ops_out.append({
            "id": op_id,
            "name": op["name"],
            "connected_socket": op_id in connected_fos,
            "watering_ws": active_watering_ops.get(op_id),
        })

    recent_events = []
    weather_events = []
    if _central_ref:
        with _central_ref.events_lock:
            recent_events = list(_central_ref.recent_events)
            weather_events = [e for e in recent_events if e.get("status") in ("WEATHER_ALERT", "WEATHER_CLEAR", "CITY_CHANGE")]

    audit_logs = db.get_audit_logs(limit=40)
    watering_logs = db.get_recent_logs(limit=20)

    return jsonify({
        "stations": stations,
        "operators": ops_out,
        "logs": recent_events,
        "weather_logs": weather_events,
        "audit_logs": audit_logs,
        "watering_logs": watering_logs,
        "services": _central_ref.services_status() if _central_ref else {},
        "central_online": True,
        "timestamp": datetime.datetime.now().isoformat()
    }), 200


@api_central_bp.route("/stations", methods=["GET"])
def api_get_stations():
    stations = [_serialize_station(s) for s in db.get_all_stations()]
    return jsonify({"stations": stations}), 200


@api_central_bp.route("/stations/<ws_id>", methods=["GET"])
def api_get_station(ws_id: str):
    ws_id = ws_id.strip().upper()
    s = db.get_station(ws_id)
    if not s:
        return jsonify({"error": f"Estación {ws_id} no encontrada"}), 404
    return jsonify(_serialize_station(s)), 200


@api_central_bp.route("/stations/<ws_id>/city", methods=["PUT"])
@require_api_key
def api_update_station_city(ws_id: str):
    """Permite cambiar la ciudad de una estación en tiempo real sin reiniciar."""
    ws_id = ws_id.strip().upper()
    data = request.get_json(silent=True) or {}
    city = (data.get("city") or "").strip()
    if not city:
        return jsonify({"error": "El campo city es obligatorio"}), 400

    ok = db.update_station_city(ws_id, city)
    if not ok:
        return jsonify({"error": f"Estación {ws_id} no encontrada"}), 404

    db.add_audit_log("WM_W/API", caller_ip(), "CITY_CHANGE", f"Ciudad de {ws_id} actualizada a {city}")
    if _central_ref:
        _central_ref.add_event(ws_id, "WM_W", "CITY_CHANGE", f"Ciudad de {ws_id} cambiada a {city}")
    return jsonify({"success": True, "ws_id": ws_id, "city": city}), 200


@api_central_bp.route("/stations/<ws_id>/actions", methods=["POST"])
@require_api_key
def api_station_action(ws_id: str):
    if not _central_ref:
        return jsonify({"success": False, "error": "WM_Central no enlazado"}), 503

    ws_id = ws_id.strip().upper()
    s = db.get_station(ws_id)
    if not s:
        return jsonify({"success": False, "error": f"Estación {ws_id} no encontrada"}), 404

    data = request.get_json(silent=True) or {}
    action = (data.get("action") or "").strip().upper()
    duration = int_arg(data.get("duration"), 15)
    if duration is None:
        return jsonify({"success": False, "error": "duration debe ser un número entero de segundos"}), 400
    client_ip = caller_ip()

    if action == "START":
        _central_ref.central_start_watering(ws_id, duration)
        db.add_audit_log("CENTRAL_WEB", client_ip, "START_WATERING", f"Inicio manual de riego en {ws_id} ({duration}s)")
    elif action == "BLOCK":
        _central_ref.central_block_ws(ws_id)
        db.add_audit_log("CENTRAL_WEB", client_ip, "BLOCK_WS", f"Estación {ws_id} bloqueada desde API_Central")
    elif action == "ACTIVATE":
        _central_ref.central_activate_ws(ws_id)
        db.add_audit_log("CENTRAL_WEB", client_ip, "ACTIVATE_WS", f"Estación {ws_id} activada desde API_Central")
    elif action == "REVOKE_KEYS":
        _central_ref.revoke_ws_keys(ws_id, source_ip=client_ip)
    else:
        return jsonify({"success": False, "error": f"Acción desconocida: {action}"}), 400

    return jsonify({"success": True, "ws_id": ws_id, "action": action}), 200


@api_central_bp.route("/stations/<ws_id>/keys", methods=["DELETE"])
@require_api_key
def api_revoke_keys(ws_id: str):
    """
    Revoca/restaura las claves de una WS específica ante una supuesta vulnerabilidad.
    Borra las claves, deja la WS fuera de servicio y obliga a WM_WS_M a re-autenticarse.
    """
    if not _central_ref:
        return jsonify({"success": False, "error": "WM_Central no enlazado"}), 503

    ws_id = ws_id.strip().upper()
    ok = _central_ref.revoke_ws_keys(ws_id, source_ip=caller_ip())
    if not ok:
        return jsonify({"success": False, "error": f"Estación {ws_id} no encontrada"}), 404
    return jsonify({
        "success": True,
        "ws_id": ws_id,
        "message": f"Claves de {ws_id} revocadas. Estación en OUT_OF_SERVICE hasta nueva autenticación."
    }), 200


@api_central_bp.route("/operators", methods=["GET"])
def api_get_operators():
    operators = db.get_all_operators()
    stations = db.get_all_stations()
    active_watering = {
        s["current_operator"]: s["id"]
        for s in stations if s["status"] == "WATERING" and s.get("current_operator")
    }
    connected = set()
    if _central_ref:
        with _central_ref.fo_socket_lock:
            connected = set(_central_ref.authenticated_fo_sockets.keys())

    out = [
        {
            "id": op["id"],
            "name": op["name"],
            "connected_socket": op["id"] in connected,
            "watering_ws": active_watering.get(op["id"]),
        }
        for op in operators
    ]
    return jsonify({"operators": out}), 200


@api_central_bp.route("/waterings", methods=["GET"])
def api_get_waterings():
    stations = db.get_all_stations()
    active = [_serialize_station(s) for s in stations if s["status"] == "WATERING"]
    history = db.get_recent_logs(limit=25)
    return jsonify({"active": active, "history": history}), 200


@api_central_bp.route("/weather/alerts", methods=["POST"])
@require_api_key
def api_weather_alert():
    """
    Consumido por WM_W para reportar clima (favorable o alerta).
    Body JSON: {"ws_id": "WS-01", "city": "Madrid", "temp_c": -1.5, "condition": "Rain", "alert": true}
    """
    data = request.get_json(silent=True) or {}
    ws_id = (data.get("ws_id") or "").strip().upper()
    city = (data.get("city") or "Alicante").strip()
    temp_c = data.get("temp_c")
    condition = (data.get("condition") or "Unknown").strip()
    is_alert = bool(data.get("alert", True))
    reason = data.get("reason") or f"{condition} ({temp_c} °C)"

    if not ws_id:
        return jsonify({"error": "ws_id obligatorio"}), 400
    s = db.get_station(ws_id)
    if not s:
        return jsonify({"error": f"Estación {ws_id} no encontrada"}), 404

    client_ip = caller_ip()
    if _central_ref:
        _central_ref.handle_weather_update(ws_id, city, temp_c, condition, is_alert, reason, client_ip)
    else:
        db.update_station_weather(ws_id, city, temp_c, condition, is_alert)

    return jsonify({"success": True, "ws_id": ws_id, "alert": is_alert}), 200


@api_central_bp.route("/weather/status", methods=["PUT"])
@require_api_key
def api_weather_status():
    """Latido de WM_W en cada ciclo. Body JSON: {"openweather_ok": true}"""
    data = request.get_json(silent=True) or {}
    if _central_ref:
        _central_ref.weather_heartbeat(data.get("openweather_ok"))
    return jsonify({"success": True}), 200


@api_central_bp.route("/weather/alerts/<ws_id>", methods=["DELETE"])
@require_api_key
def api_weather_clear(ws_id: str):
    """Consumido por WM_W para cancelar una alerta meteorológica y restaurar la WS."""
    ws_id = ws_id.strip().upper()
    s = db.get_station(ws_id)
    if not s:
        return jsonify({"error": f"Estación {ws_id} no encontrada"}), 404

    data = request.get_json(silent=True) or {}
    city = (data.get("city") or s.get("city") or "Alicante").strip()
    temp_c = data.get("temp_c", s.get("weather_temp"))
    condition = (data.get("condition") or "Clear").strip()
    client_ip = caller_ip()

    if _central_ref:
        _central_ref.handle_weather_update(ws_id, city, temp_c, condition, False, "Clima favorable", client_ip)
    else:
        db.update_station_weather(ws_id, city, temp_c, condition, False, pending_stop=False)

    return jsonify({"success": True, "ws_id": ws_id, "alert": False}), 200


@api_central_bp.route("/audit", methods=["GET"])
def api_audit():
    limit = int_arg(request.args.get("limit"), 50, maximum=1000)
    if limit is None:
        return jsonify({"error": "limit debe ser un número entero"}), 400
    return jsonify({"audit_logs": db.get_audit_logs(limit=limit)}), 200


# =============================================================================
# API_Central COMO PROCESO INDEPENDIENTE
# =============================================================================
def create_gateway(central_url: str):
    import requests
    import urllib3
    from flask import Flask, Response
    from flask_cors import CORS

    central_url = central_url.rstrip("/")
    verify = os.environ.get("CENTRAL_CA_CERT") or False
    if verify is False:
        urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

    app = Flask("API_Central")
    CORS(app)
    state = {"status": None, "central_online": None}

    def set_online(ok: bool, detail: str = ""):
        if state["central_online"] == ok:
            return
        state["central_online"] = ok
        if ok:
            logger.info(f"Conexión con WM_Central ({central_url}) establecida.")
        else:
            logger.warning(f"Imposible conectar con WM_Central ({central_url}): {detail}. Se reintentará en cada petición.")

    def last_known_status():
        """Último estado conocido. Sin Central no se conoce el estado real de las WS: DESCONECTADAS."""
        data = dict(state["status"])
        data["stations"] = [dict(s, status="OFFLINE", flow=0.0) for s in data.get("stations", [])]
        data["operators"] = [dict(o, connected_socket=False, watering_ws=None) for o in data.get("operators", [])]
        data["services"] = {}
        data["central_online"] = False
        return data

    @app.route("/api/central/health", methods=["GET"])
    def gateway_health():
        try:
            ok = requests.get(f"{central_url}/api/central/health", verify=verify, timeout=3).status_code == 200
        except requests.RequestException:
            ok = False
        return jsonify({
            "status": "ok",
            "service": "API_Central",
            "central_bound": ok,
            "timestamp": datetime.datetime.now().isoformat()
        }), 200

    @app.route("/api/central/<path:path>", methods=["GET", "POST", "PUT", "DELETE"])
    def gateway(path: str):
        headers = {"X-Forwarded-For": caller_ip()}
        for name in ("Content-Type", "X-API-Key"):
            if request.headers.get(name):
                headers[name] = request.headers[name]
        try:
            r = requests.request(
                request.method, f"{central_url}/api/central/{path}", params=request.args,
                data=request.get_data(), headers=headers, verify=verify, timeout=(3, 6)
            )
            set_online(True)
        except requests.RequestException as e:
            set_online(False, type(e).__name__)
            if request.method == "GET" and path == "status" and state["status"]:
                return jsonify(last_known_status()), 200
            return jsonify({"success": False, "error": "WM_Central no disponible"}), 503

        if request.method == "GET" and path == "status" and r.status_code == 200:
            try:
                state["status"] = r.json()
            except ValueError:
                pass
        return Response(r.content, status=r.status_code,
                        content_type=r.headers.get("Content-Type", "application/json"))

    return app


def main():
    import common.crypto_utils as crypto_utils

    logging.basicConfig(level=logging.INFO, datefmt="%H:%M:%S",
                        format="%(asctime)s [%(levelname)s] [API_Central] %(message)s")
    logging.getLogger("werkzeug").setLevel(logging.WARNING)

    def arg(name, default):
        if name in sys.argv and sys.argv.index(name) + 1 < len(sys.argv):
            return sys.argv[sys.argv.index(name) + 1]
        return default

    port = int(arg("--port", os.environ.get("PORT", 3100)))
    central_url = arg("--central", os.environ.get("CENTRAL_URL", "https://127.0.0.1:3000"))
    app = create_gateway(central_url)
    ssl_context = None
    if crypto_utils.ssl_enabled("API_CENTRAL"):
        ssl_context = crypto_utils.ensure_self_signed_cert(
            crypto_utils.default_cert_dir(), "api_central", extra_hosts=["wm_api_central"])
    logger.info(f"API_Central independiente en {'https' if ssl_context else 'http'}://0.0.0.0:{port} -> {central_url}")
    app.run(host="0.0.0.0", port=port, ssl_context=ssl_context, debug=False, use_reloader=False)


if __name__ == "__main__":
    main()
