# -*- coding: utf-8 -*-
"""
Utilidades de Cifrado Simétrico y Certificados SSL/TLS - WaterManagement Release 2
Justificación del cifrado:
- Canal Sockets/Kafka (Central <-> WS): Fernet (AES-128 en modo CBC + HMAC-SHA256),
  garantizando confidencialidad e integridad autenticada frente a ataques MITM.
- Canal Registry (WM_WS_M <-> WM_Registry): HTTPS con certificado X.509 autofirmado (RSA 2048).
"""

import os
import json
import base64
import datetime
import ipaddress
from typing import Tuple, Optional, Any
from cryptography.fernet import Fernet, InvalidToken
from cryptography import x509
from cryptography.x509.oid import NameOID
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa


def generate_symmetric_key() -> str:
    """Genera una clave simétrica Fernet (AES-128-CBC + HMAC-SHA256) codificada en base64 URL-safe."""
    return Fernet.generate_key().decode('utf-8')


def encrypt_text(plain_text: str, key: str) -> str:
    """Cifra una cadena de texto usando la clave simétrica Fernet."""
    f = Fernet(key.encode('utf-8'))
    return f.encrypt(plain_text.encode('utf-8')).decode('utf-8')


def decrypt_text(cipher_text: str, key: str) -> Optional[str]:
    """Descifra una cadena Fernet. Devuelve None si la clave no es válida o el mensaje fue alterado."""
    try:
        f = Fernet(key.encode('utf-8'))
        return f.decrypt(cipher_text.encode('utf-8')).decode('utf-8')
    except (InvalidToken, Exception):
        return None


def encrypt_json(data: dict, key: str) -> str:
    """Serializa a JSON y cifra el diccionario con la clave simétrica."""
    raw = json.dumps(data, ensure_ascii=False)
    return encrypt_text(raw, key)


def decrypt_json(cipher_text: str, key: str) -> Optional[dict]:
    """Descifra y deserializa un JSON cifrado."""
    plain = decrypt_text(cipher_text, key)
    if plain is None:
        return None
    try:
        return json.loads(plain)
    except Exception:
        return None


def ensure_self_signed_cert(cert_dir: str, cert_name: str = "registry") -> Tuple[str, str]:
    """
    Genera un par certificado/clave privada X.509 autofirmado (RSA 2048 + SHA256)
    para servir WM_Registry sobre HTTPS si no existe ya en disco.
    """
    os.makedirs(cert_dir, exist_ok=True)
    cert_path = os.path.join(cert_dir, f"{cert_name}.crt")
    key_path = os.path.join(cert_dir, f"{cert_name}.key")

    if os.path.exists(cert_path) and os.path.exists(key_path):
        return cert_path, key_path

    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)

    subject = issuer = x509.Name([
        x509.NameAttribute(NameOID.COUNTRY_NAME, "ES"),
        x509.NameAttribute(NameOID.ORGANIZATION_NAME, "UA Sistemas Distribuidos"),
        x509.NameAttribute(NameOID.COMMON_NAME, "wm-registry"),
    ])

    now = datetime.datetime.now(datetime.timezone.utc)
    cert = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(issuer)
        .public_key(private_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=5))
        .not_valid_after(now + datetime.timedelta(days=365))
        .add_extension(
            x509.SubjectAlternativeName([
                x509.DNSName("localhost"),
                x509.DNSName("wm_registry"),
                x509.IPAddress(ipaddress.IPv4Address("127.0.0.1")),
            ]),
            critical=False,
        )
        .sign(private_key, hashes.SHA256())
    )

    with open(key_path, "wb") as f:
        f.write(
            private_key.private_bytes(
                encoding=serialization.Encoding.PEM,
                format=serialization.PrivateFormat.TraditionalOpenSSL,
                encryption_algorithm=serialization.NoEncryption(),
            )
        )

    with open(cert_path, "wb") as f:
        f.write(cert.public_bytes(serialization.Encoding.PEM))

    return cert_path, key_path
