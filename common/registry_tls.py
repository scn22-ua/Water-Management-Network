# -*- coding: utf-8 -*-
"""
Verificación TLS del canal seguro con WM_Registry (Release 2).

El PDF exige que WM_WS_M y WM_Registry se comuniquen por un canal seguro (HTTPS) sin exponer
en claro los datos de identificación. Para que HTTPS proteja de verdad frente a MITM, el cliente
debe VERIFICAR el certificado del servidor (verify=False cifraría pero aceptaría a cualquiera).

Reglas que aplica requests_verify(url):
  1. REGISTRY_INSECURE=1          -> sin verificación (solo para depurar; se avisa en el log).
  2. REGISTRY_CA_CERT=<ruta .crt> -> se confía solo en ese certificado (autofirmado del Registry).
  3. Host local/Docker (localhost, 127.0.0.1, wm_registry, host.docker.internal...) y existe
     certs/registry.crt             -> se confía en ese certificado autofirmado.
  4. Cualquier otro host (p. ej. *.up.railway.app) -> almacén de CAs del sistema (Railway sirve
     un certificado público válido en su dominio).
"""

import os
import logging
from urllib.parse import urlparse

logger = logging.getLogger("RegistryTLS")

_BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_CA_CERT = os.path.join(os.environ.get("CERT_DIR", os.path.join(_BASE_DIR, "certs")), "registry.crt")

LOCAL_HOSTS = {
    "localhost", "127.0.0.1", "::1", "wm_registry", "host.docker.internal",
    "wm_central", "wm_front", "wm_w",
}

_warned = set()


def _warn_once(key: str, msg: str):
    if key not in _warned:
        _warned.add(key)
        logger.warning(msg)


def requests_verify(url: str):
    """Devuelve el valor para el parámetro verify= de requests según la URL del Registry."""
    if os.environ.get("REGISTRY_INSECURE", "0") == "1":
        _warn_once("insecure", "REGISTRY_INSECURE=1: NO se verifica el certificado de WM_Registry (vulnerable a MITM).")
        return False

    if not url or not url.lower().startswith("https://"):
        if url:
            _warn_once("http:" + url, f"WM_Registry configurado sin HTTPS ({url}): las credenciales viajarían en claro.")
        return True

    ca_env = os.environ.get("REGISTRY_CA_CERT", "").strip()
    if ca_env:
        if os.path.exists(ca_env):
            return ca_env
        _warn_once("ca_missing", f"REGISTRY_CA_CERT={ca_env} no existe; se usan las CAs del sistema.")
        return True

    host = (urlparse(url).hostname or "").lower()
    extra = {h.strip().lower() for h in os.environ.get("CERT_EXTRA_HOSTS", "").split(",") if h.strip()}
    if (host in LOCAL_HOSTS or host in extra or host.startswith("192.168.") or host.startswith("10.")) \
            and os.path.exists(DEFAULT_CA_CERT):
        return DEFAULT_CA_CERT

    return True


def explain_ssl_error(url: str, err: Exception) -> str:
    """Mensaje claro para el log cuando falla la verificación del certificado."""
    host = urlparse(url).hostname or url
    return (
        f"Fallo verificando el certificado HTTPS de WM_Registry ({host}): {err}. "
        f"Comprueba que '{host}' está en el SAN del certificado (CERT_EXTRA_HOSTS al generarlo), "
        f"que REGISTRY_CA_CERT apunta al registry.crt actual, o usa REGISTRY_INSECURE=1 solo para depurar."
    )
