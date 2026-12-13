# -*- coding: utf-8 -*-
"""
Genera la clave RSA-2048 de WM_Central para Railway.

Uso (en tu PC, desde la carpeta del proyecto):
    python tools/generar_clave_central.py

Imprime:
  1. CENTRAL_RSA_PRIVATE_KEY  -> pégala como variable del servicio WM_Central en Railway
                                 (una sola línea, con \\n literales).
  2. CENTRAL_PUBKEY_SHA256    -> ponla en el .env de los PCs con estaciones (fija la clave
                                 pública de la Central y evita un MITM en el handshake).
La clave privada NO se guarda en ningún fichero ni se sube a GitHub.
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
import common.crypto_utils as crypto_utils

key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
pem = key.private_bytes(
    serialization.Encoding.PEM,
    serialization.PrivateFormat.PKCS8,
    serialization.NoEncryption(),
).decode("ascii")
pub_b64 = crypto_utils.public_key_to_b64(key)

print("=== Variable para WM_Central en Railway ===")
print("CENTRAL_RSA_PRIVATE_KEY=" + pem.strip().replace("\n", "\\n"))
print()
print("=== Línea para el .env de los PCs con estaciones ===")
print("CENTRAL_PUBKEY_SHA256=" + crypto_utils.public_key_fingerprint(pub_b64))
