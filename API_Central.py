# -*- coding: utf-8 -*-
"""
API_Central - Interfaz RESTful de WM_Central (Release 2)
Expone recursos REST (GET, POST, PUT, DELETE) para:
  - Front público (estado de estaciones, registro, tokens, operarios, riegos, auditoría)
  - WM_W (notificación y cancelación de alertas meteorológicas y consulta de ciudades)
  - Gestión de claves simétricas (revocación/restauración ante vulnerabilidades)
"""

import datetime
import logging
from flask import Blueprint, jsonify, request
import database.db as db
from common.api_auth import require_api_key, int_arg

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

    db.add_audit_log("WM_W/API", request.remote_addr or "-", "CITY_CHANGE", f"Ciudad de {ws_id} actualizada a {city}")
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
    client_ip = request.remote_addr or "-"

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
    ok = _central_ref.revoke_ws_keys(ws_id, source_ip=request.remote_addr or "-")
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

    client_ip = request.remote_addr or "-"
    if _central_ref:
        _central_ref.handle_weather_update(ws_id, city, temp_c, condition, is_alert, reason, client_ip)
    else:
        db.update_station_weather(ws_id, city, temp_c, condition, is_alert)

    return jsonify({"success": True, "ws_id": ws_id, "alert": is_alert}), 200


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
    client_ip = request.remote_addr or "-"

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
