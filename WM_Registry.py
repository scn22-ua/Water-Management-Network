# -*- coding: utf-8 -*-
"""
WM_Registry - Módulo de Registro Seguro de Estaciones (Release 2)
Asignatura: Sistemas Distribuidos (SD 26/27) - Water Management Network

Expone una API REST sobre canal seguro HTTPS (certificado X.509 autofirmado)
para dar de alta, consultar, verificar y dar de baja estaciones de riego (WM_WS_M).

Uso:
    python WM_Registry.py [--port 9200] [--no-ssl]
"""

import os
import sys
import hmac
import secrets
import logging
from flask import Flask, jsonify, request
from flask_cors import CORS

import database.db as db
import common.crypto_utils as crypto_utils

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] [WM_Registry] %(message)s',
    datefmt='%H:%M:%S'
)
logger = logging.getLogger("WM_Registry")
logging.getLogger('werkzeug').setLevel(logging.WARNING)

registry_app = Flask(__name__)
CORS(registry_app)


@registry_app.route('/api/registry/health', methods=['GET'])
def health():
    return jsonify({"status": "ok", "service": "WM_Registry"}), 200


@registry_app.route('/api/registry/stations', methods=['GET'])
def list_stations():
    stations = db.get_all_stations()
    result = []
    for s in stations:
        result.append({
            "ws_id": s["id"],
            "location": s["location"],
            "city": s.get("city", "Alicante"),
            "registered": bool(s.get("registered", 0)),
            "has_token": bool(s.get("auth_token")),
            "status": s["status"],
        })
    return jsonify({"stations": result}), 200


@registry_app.route('/api/registry/stations/<ws_id>', methods=['GET'])
def get_station(ws_id: str):
    ws_id = ws_id.strip().upper()
    s = db.get_station(ws_id)
    if not s:
        return jsonify({"error": f"Estación {ws_id} no encontrada"}), 404
    return jsonify({
        "ws_id": s["id"],
        "location": s["location"],
        "city": s.get("city", "Alicante"),
        "registered": bool(s.get("registered", 0)),
        "has_token": bool(s.get("auth_token")),
        "status": s["status"],
    }), 200


def _client_ip() -> str:
    """IP real del cliente (detrás del proxy de Railway llega en X-Forwarded-For)."""
    fwd = request.headers.get("X-Forwarded-For", "")
    if fwd:
        return fwd.split(",")[0].strip()
    return request.remote_addr or "-"


def _bearer_token() -> str:
    """Token enviado en la cabecera Authorization: Bearer <token>."""
    auth = request.headers.get("Authorization", "")
    if auth.lower().startswith("bearer "):
        return auth[7:].strip()
    return ""


def _is_admin() -> bool:
    """Permite a un administrador forzar altas/bajas con la cabecera X-Admin-Token (REGISTRY_ADMIN_TOKEN)."""
    admin = os.environ.get("REGISTRY_ADMIN_TOKEN", "").strip()
    sent = request.headers.get("X-Admin-Token", "").strip()
    return bool(admin) and hmac.compare_digest(admin, sent)


def _owns_station(ws_id: str):
    """
    Comprueba que quien pide renovar o dar de baja una WS ya registrada es su dueño
    (presenta el token vigente) o un administrador. Devuelve (ok, motivo).
    """
    s = db.get_station(ws_id)
    if not s or not s.get("registered") or not s.get("auth_token"):
        return True, None  # alta nueva o credencial ya revocada: no hay nada que proteger
    if _is_admin():
        return True, None
    if db.check_station_token(ws_id, _bearer_token()):
        return True, None
    return False, f"{ws_id} ya está registrada: presenta su token vigente (Authorization: Bearer) para renovar o dar de baja"


@registry_app.route('/api/registry/stations', methods=['POST'])
@registry_app.route('/api/registry/stations/<ws_id>', methods=['PUT'])
def register_station(ws_id: str = None):
    data = request.get_json(silent=True) or {}
    target_id = (ws_id or data.get("ws_id") or "").strip().upper()
    location = (data.get("location") or f"Ubicacion_{target_id}").strip()
    city = data.get("city")
    if city:
        city = city.strip()
    client_ip = _client_ip()

    if not target_id:
        return jsonify({"error": "El campo ws_id es obligatorio"}), 400

    existing = db.get_station(target_id)
    renewing = bool(existing and existing.get("registered") and existing.get("auth_token"))
    ok, reason = _owns_station(target_id)
    if not ok:
        db.add_audit_log(target_id, client_ip, "REGISTRY_REGISTER_DENIED", reason)
        logger.warning(f"Alta/renovación denegada para {target_id} desde {client_ip}: {reason}")
        return jsonify({"success": False, "error": reason}), 409

    # Token aleatorio (192 bits). En BD solo se guarda su huella SHA-256.
    auth_token = secrets.token_urlsafe(24)
    db.register_station_registry(target_id, location, auth_token, city=city)

    action = "REGISTRY_RENEW" if renewing else "REGISTRY_REGISTER"
    db.add_audit_log(
        actor=target_id,
        source_ip=client_ip,
        action=action,
        details=f"{'Renovación' if renewing else 'Alta'} segura (HTTPS) en WM_Registry para {target_id} ({location})"
    )
    logger.info(f"Estación {target_id} {'renovada' if renewing else 'registrada'} desde {client_ip}. Token emitido.")

    st = db.get_station(target_id) or {}
    return jsonify({
        "success": True,
        "ws_id": target_id,
        "location": location,
        "city": st.get("city") or city or "Alicante",
        "registered": True,
        "auth_token": auth_token,
        "message": f"Estación {target_id} registrada correctamente en WM_Registry."
    }), 201


@registry_app.route('/api/registry/stations/<ws_id>', methods=['DELETE'])
def unregister_station(ws_id: str):
    ws_id = ws_id.strip().upper()
    client_ip = _client_ip()
    if not db.get_station(ws_id):
        return jsonify({"error": f"Estación {ws_id} no encontrada"}), 404

    ok, reason = _owns_station(ws_id)
    if not ok:
        db.add_audit_log(ws_id, client_ip, "REGISTRY_UNREGISTER_DENIED", reason)
        return jsonify({"success": False, "error": reason}), 403

    db.unregister_station_registry(ws_id)
    db.add_audit_log(
        actor=ws_id,
        source_ip=client_ip,
        action="REGISTRY_UNREGISTER",
        details=f"Baja de estación {ws_id} en WM_Registry (credenciales eliminadas)"
    )
    logger.info(f"Estación {ws_id} dada de baja desde {client_ip}.")
    return jsonify({"success": True, "ws_id": ws_id, "registered": False}), 200


@registry_app.route('/api/registry/verify', methods=['POST'])
def verify_credentials():
    """Usado por WM_Central para validar las credenciales que presenta una WS."""
    data = request.get_json(silent=True) or {}
    ws_id = (data.get("ws_id") or "").strip().upper()
    token = (data.get("auth_token") or "").strip()
    client_ip = _client_ip()

    if not ws_id or not token:
        return jsonify({"valid": False, "error": "Faltan ws_id o auth_token"}), 400

    s = db.get_station(ws_id)
    if not s or not s.get("registered"):
        db.add_audit_log(ws_id, client_ip, "REGISTRY_VERIFY_FAILED", f"{ws_id} no registrada")
        return jsonify({"valid": False, "error": f"Estación {ws_id} no registrada en WM_Registry"}), 401
    if not db.check_station_token(ws_id, token):
        db.add_audit_log(ws_id, client_ip, "REGISTRY_VERIFY_FAILED", "Token inválido o revocado")
        return jsonify({"valid": False, "error": "Token de autenticación inválido o revocado"}), 401

    return jsonify({"valid": True, "ws_id": ws_id, "location": s["location"], "city": s.get("city")}), 200


def main():
    db.init_db()

    port = int(os.environ.get("REGISTRY_PORT", 9200))
    if "--port" in sys.argv:
        idx = sys.argv.index("--port")
        if idx + 1 < len(sys.argv):
            port = int(sys.argv[idx + 1])

    use_ssl = crypto_utils.ssl_enabled("REGISTRY")

    print("=" * 65)
    print("   WM_Registry - Registro Seguro de Estaciones (Release 2)")
    print(f"   * Puerto       : {port}")
    print(f"   * Canal Seguro : {'HTTPS (SSL/TLS autofirmado)' if use_ssl else 'HTTP (proxy externo)'}")
    print("=" * 65)

    if use_ssl:
        cert_dir = crypto_utils.default_cert_dir()
        cert_path, key_path = crypto_utils.ensure_self_signed_cert(cert_dir, "registry")
        logger.info(f"Certificado SSL activo: {cert_path} (CN={crypto_utils.CERT_OWNER_NAME})")
        registry_app.run(host="0.0.0.0", port=port, ssl_context=(cert_path, key_path), debug=False, use_reloader=False)
    else:
        registry_app.run(host="0.0.0.0", port=port, debug=False, use_reloader=False)


if __name__ == "__main__":
    main()
