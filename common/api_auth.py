# -*- coding: utf-8 -*-
"""
Protección de las rutas de API_Central que MODIFICAN el sistema (Release 2).

Las consultas (GET) son públicas, porque el Front es una página pública de monitorización.
Las operaciones que cambian algo (acciones sobre una WS, revocar claves, cambiar ciudad,
alertas de clima de WM_W) exigen la cabecera:

    X-API-Key: <CENTRAL_API_KEY>

Si CENTRAL_API_KEY no está definida (desarrollo en local), las rutas quedan abiertas
y se avisa una vez en el log.
"""

import os
import hmac
import logging
from functools import wraps
from flask import request, jsonify

import database.db as db

logger = logging.getLogger("API_Auth")
_warned = False


def client_ip() -> str:
    """IP real del cliente (detrás de Railway o del proxy del Front llega en X-Forwarded-For)."""
    fwd = request.headers.get("X-Forwarded-For", "")
    if fwd:
        return fwd.split(",")[0].strip()
    return request.remote_addr or "-"


def require_api_key(f):
    @wraps(f)
    def wrapper(*args, **kwargs):
        global _warned
        expected = os.environ.get("CENTRAL_API_KEY", "").strip()
        if not expected:
            if not _warned:
                _warned = True
                logger.warning("CENTRAL_API_KEY no definida: las rutas de escritura de API_Central están abiertas.")
            return f(*args, **kwargs)
        sent = request.headers.get("X-API-Key", "").strip()
        if not sent or not hmac.compare_digest(sent, expected):
            db.add_audit_log("API_CLIENT", client_ip(), "API_AUTH_FAILED",
                             f"{request.method} {request.path} sin clave de API válida")
            return jsonify({"success": False, "error": "Clave de API (X-API-Key) ausente o incorrecta"}), 401
        return f(*args, **kwargs)
    return wrapper


def int_arg(value, default: int, minimum: int = 1, maximum: int = 3600):
    """Convierte a entero acotado. Devuelve None si no es un número (la ruta responde 400)."""
    if value is None or value == "":
        return default
    try:
        n = int(value)
    except (TypeError, ValueError):
        return None
    return max(minimum, min(maximum, n))
