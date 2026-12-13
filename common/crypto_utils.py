# -*- coding: utf-8 -*-
"""
Utilidades de Cifrado Simétrico y Certificados SSL/TLS - WaterManagement Release 2
Justificación del cifrado:
- Canal Sockets/Kafka (Central <-> WS): AES-256 (algoritmo simétrico del temario, clave de
  256 bits) en modo GCM. GCM añade una etiqueta de autenticación (MAC) de 128 bits, así que
  garantiza confidencialidad e integridad frente a ataques MITM: si se altera un byte, el
  mensaje se rechaza. Nonce aleatorio de 96 bits por mensaje.
- Canal Registry (WM_WS_M <-> WM_Registry), API_Central y Front: HTTPS con certificados
  X.509 autofirmados (RSA 2048 + SHA256) a nombre del autor (CN = CERT_OWNER_NAME).
"""

import os
import json
import base64
import struct
import time
import datetime
import ipaddress
from typing import Tuple, Optional, Any
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography import x509
from cryptography.x509.oid import NameOID
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa, padding

# Antigüedad máxima (segundos) de un mensaje cifrado antes de rechazarlo (anti-replay)
MSG_TTL = int(os.environ.get("WM_MSG_TTL", "120"))
_MAX_CLOCK_SKEW = 60          # segundos de desfase de reloj tolerados entre máquinas
_AES_VERSION = b"\x01"       # versión del formato de mensaje cifrado


def generate_symmetric_key() -> str:
    """Genera una clave simétrica AES-256 (32 bytes aleatorios) codificada en base64 URL-safe."""
    return base64.urlsafe_b64encode(AESGCM.generate_key(bit_length=256)).decode('utf-8')


def _aes_key(key: str) -> bytes:
    raw = base64.urlsafe_b64decode(key.encode('utf-8'))
    if len(raw) not in (16, 24, 32):
        raise ValueError("Clave AES inválida")
    return raw


def encrypt_text_at(plain_text: str, key: str, timestamp: int) -> str:
    """
    Cifra con AES-256-GCM. Formato del mensaje (base64 URL-safe):
        version(1) | timestamp(8) | nonce(12) | texto_cifrado + etiqueta GCM(16)
    La cabecera (versión + timestamp) va como dato autenticado (AAD): no se puede
    cambiar la marca de tiempo sin invalidar la etiqueta.
    """
    nonce = os.urandom(12)
    header = _AES_VERSION + struct.pack(">Q", int(timestamp))
    ct = AESGCM(_aes_key(key)).encrypt(nonce, plain_text.encode('utf-8'), header)
    return base64.urlsafe_b64encode(header + nonce + ct).decode('ascii')


def encrypt_text(plain_text: str, key: str) -> str:
    """Cifra una cadena de texto con la clave simétrica AES-256-GCM."""
    return encrypt_text_at(plain_text, key, int(time.time()))


def decrypt_text(cipher_text: str, key: str, ttl: Optional[int] = None) -> Optional[str]:
    """
    Descifra un mensaje AES-256-GCM. Devuelve None si la clave no es válida, el mensaje
    fue alterado (falla la etiqueta GCM) o, si se indica ttl, es más antiguo que ttl
    segundos o viene del futuro (posible repetición / replay).
    """
    try:
        blob = base64.urlsafe_b64decode(cipher_text.encode('ascii'))
        if len(blob) < 1 + 8 + 12 + 16 or blob[:1] != _AES_VERSION:
            return None
        header, nonce, ct = blob[:9], blob[9:21], blob[21:]
        plain = AESGCM(_aes_key(key)).decrypt(nonce, ct, header)
        if ttl is not None:
            ts = struct.unpack(">Q", header[1:9])[0]
            now = int(time.time())
            if ts + ttl < now or ts > now + _MAX_CLOCK_SKEW:
                return None
        return plain.decode('utf-8')
    except Exception:
        return None


def encrypt_json(data: dict, key: str) -> str:
    """Serializa a JSON y cifra el diccionario con la clave simétrica."""
    raw = json.dumps(data, ensure_ascii=False)
    return encrypt_text(raw, key)


def decrypt_json(cipher_text: str, key: str, ttl: Optional[int] = None) -> Optional[dict]:
    """Descifra y deserializa un JSON cifrado (rechaza mensajes más antiguos que ttl si se indica)."""
    plain = decrypt_text(cipher_text, key, ttl=ttl)
    if plain is None:
        return None
    try:
        return json.loads(plain)
    except Exception:
        return None


# Datos identificativos que aparecen en los certificados autofirmados (Subject/Issuer).
CERT_OWNER_NAME = os.environ.get("CERT_OWNER_NAME", "Sergio Cortes Netlennii")
CERT_ORGANIZATION = os.environ.get("CERT_ORGANIZATION", "Universidad de Alicante")
CERT_ORG_UNIT = os.environ.get("CERT_ORG_UNIT", "Sistemas Distribuidos 26/27 - WaterManagement")
CERT_DAYS = int(os.environ.get("CERT_DAYS", "365"))

_DEFAULT_SANS = [
    "localhost", "127.0.0.1", "host.docker.internal",
    "wm_registry", "wm_central", "wm_front", "wm_w",
]


def is_railway() -> bool:
    """True si el proceso corre dentro de Railway (su borde ya termina TLS)."""
    return bool(os.environ.get("RAILWAY_ENVIRONMENT") or os.environ.get("RAILWAY_PROJECT_ID"))


def ssl_enabled(service: str, argv=None) -> bool:
    """
    Decide si un servicio debe servir HTTPS con certificado propio.
      * <SERVICE>_SSL=1 / 0 fuerza el valor.
      * <SERVICE>_NO_SSL=1 o --no-ssl lo desactivan.
      * Por defecto: HTTPS en local/Docker y HTTP dentro de Railway, porque el
        proxy HTTP de Railway solo habla HTTP con el contenedor y pone él el TLS.
    """
    import sys as _sys
    argv = _sys.argv if argv is None else argv
    svc = service.upper()
    if "--no-ssl" in argv or os.environ.get(f"{svc}_NO_SSL", "0") == "1":
        return False
    forced = os.environ.get(f"{svc}_SSL")
    if forced is not None:
        return forced == "1"
    if "--ssl" in argv:
        return True
    return not is_railway()


def _cert_needs_renewal(cert_path: str, cert_name: str, sans) -> bool:
    try:
        with open(cert_path, "rb") as f:
            cert = x509.load_pem_x509_certificate(f.read())
        cn = cert.subject.get_attributes_for_oid(NameOID.COMMON_NAME)
        if not cn or cn[0].value != CERT_OWNER_NAME:
            return True
        ou = cert.subject.get_attributes_for_oid(NameOID.ORGANIZATIONAL_UNIT_NAME)
        if not any(a.value == cert_name for a in ou):
            return True
        not_after = getattr(cert, "not_valid_after_utc", None) or cert.not_valid_after.replace(tzinfo=datetime.timezone.utc)
        if not_after - datetime.datetime.now(datetime.timezone.utc) < datetime.timedelta(days=7):
            return True
        try:
            san = cert.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
            present = {str(v) for v in san.get_values_for_type(x509.DNSName)}
            present |= {str(v) for v in san.get_values_for_type(x509.IPAddress)}
        except x509.ExtensionNotFound:
            return True
        return not set(sans).issubset(present)
    except Exception:
        return True


def _san_entries(names):
    out = []
    for n in names:
        try:
            out.append(x509.IPAddress(ipaddress.ip_address(n)))
        except ValueError:
            out.append(x509.DNSName(n))
    return out


# =============================================================================
# CRIPTOGRAFÍA ASIMÉTRICA (RSA-2048 + OAEP/SHA-256) PARA EL HANDSHAKE HÍBRIDO
# =============================================================================
_OAEP = padding.OAEP(mgf=padding.MGF1(algorithm=hashes.SHA256()), algorithm=hashes.SHA256(), label=None)


def load_or_create_rsa_keypair(key_path: str):
    """
    Carga la clave privada RSA de la Central. Orden de búsqueda:
      1. Variable de entorno CENTRAL_RSA_PRIVATE_KEY (PEM), útil en Railway.
      2. Fichero key_path.
      3. Si no existe, genera un par RSA-2048 nuevo y lo guarda en key_path.
    """
    env_pem = os.environ.get("CENTRAL_RSA_PRIVATE_KEY", "").strip()
    if env_pem:
        return serialization.load_pem_private_key(env_pem.replace("\\n", "\n").encode("utf-8"), password=None)
    if os.path.exists(key_path):
        with open(key_path, "rb") as f:
            return serialization.load_pem_private_key(f.read(), password=None)
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    os.makedirs(os.path.dirname(key_path) or ".", exist_ok=True)
    with open(key_path, "wb") as f:
        f.write(private_key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        ))
    return private_key


def public_key_to_b64(private_or_public_key) -> str:
    """Serializa la clave pública (DER/SubjectPublicKeyInfo) en base64 para enviarla por el socket."""
    pub = private_or_public_key.public_key() if hasattr(private_or_public_key, "public_key") else private_or_public_key
    der = pub.public_bytes(serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo)
    return base64.b64encode(der).decode("ascii")


def public_key_from_b64(b64: str):
    return serialization.load_der_public_key(base64.b64decode(b64))


def public_key_fingerprint(b64: str) -> str:
    """Huella SHA-256 (hex) de la clave pública, para comprobarla fuera de banda (pinning)."""
    digest = hashes.Hash(hashes.SHA256())
    digest.update(base64.b64decode(b64))
    return digest.finalize().hex()


def rsa_encrypt_b64(public_key, data: bytes) -> str:
    """Cifra datos cortos (p. ej. una clave de sesión) con RSA-OAEP y devuelve base64."""
    return base64.b64encode(public_key.encrypt(data, _OAEP)).decode("ascii")


def rsa_decrypt_b64(private_key, b64: str) -> Optional[bytes]:
    """Descifra con la clave privada RSA. Devuelve None si falla."""
    try:
        return private_key.decrypt(base64.b64decode(b64), _OAEP)
    except Exception:
        return None


def ensure_self_signed_cert(cert_dir: str, cert_name: str = "registry", extra_hosts=None) -> Tuple[str, str]:
    """
    Genera (o regenera si no lleva el nombre del autor, le faltan hosts o caduca)
    un certificado X.509 autofirmado RSA 2048 + SHA256 para servir HTTPS.

    Subject = Issuer:
        CN = <CERT_OWNER_NAME>  (nombre del autor de la práctica)
        O  = <CERT_ORGANIZATION>, OU = <cert_name> (servicio), C = ES, L = Alicante
        emailAddress opcional (CERT_OWNER_EMAIL)
    SubjectAltName: localhost, 127.0.0.1, nombres de servicio Docker y los hosts
    extra de CERT_EXTRA_HOSTS (separados por comas) o del parámetro extra_hosts.
    """
    os.makedirs(cert_dir, exist_ok=True)
    cert_path = os.path.join(cert_dir, f"{cert_name}.crt")
    key_path = os.path.join(cert_dir, f"{cert_name}.key")

    sans = list(_DEFAULT_SANS)
    env_hosts = [h.strip() for h in os.environ.get("CERT_EXTRA_HOSTS", "").split(",") if h.strip()]
    for h in env_hosts + list(extra_hosts or []):
        if h not in sans:
            sans.append(h)

    if (os.path.exists(cert_path) and os.path.exists(key_path)
            and not _cert_needs_renewal(cert_path, cert_name, sans)):
        return cert_path, key_path

    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)

    attrs = [
        x509.NameAttribute(NameOID.COUNTRY_NAME, "ES"),
        x509.NameAttribute(NameOID.STATE_OR_PROVINCE_NAME, "Alicante"),
        x509.NameAttribute(NameOID.LOCALITY_NAME, "Alicante"),
        x509.NameAttribute(NameOID.ORGANIZATION_NAME, CERT_ORGANIZATION),
        x509.NameAttribute(NameOID.ORGANIZATIONAL_UNIT_NAME, CERT_ORG_UNIT),
        x509.NameAttribute(NameOID.ORGANIZATIONAL_UNIT_NAME, cert_name),
        x509.NameAttribute(NameOID.COMMON_NAME, CERT_OWNER_NAME),
    ]
    owner_email = os.environ.get("CERT_OWNER_EMAIL")
    if owner_email:
        attrs.append(x509.NameAttribute(NameOID.EMAIL_ADDRESS, owner_email))
    subject = issuer = x509.Name(attrs)

    now = datetime.datetime.now(datetime.timezone.utc)
    cert = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(issuer)
        .public_key(private_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=5))
        .not_valid_after(now + datetime.timedelta(days=CERT_DAYS))
        .add_extension(x509.SubjectAlternativeName(_san_entries(sans)), critical=False)
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .add_extension(
            x509.KeyUsage(digital_signature=True, key_encipherment=True, key_cert_sign=True,
                          content_commitment=False, data_encipherment=False, key_agreement=False,
                          crl_sign=False, encipher_only=False, decipher_only=False),
            critical=True,
        )
        .add_extension(x509.ExtendedKeyUsage([x509.oid.ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(private_key.public_key()), critical=False)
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


def default_cert_dir() -> str:
    """Carpeta certs/ en la raíz del proyecto (o CERT_DIR)."""
    return os.environ.get("CERT_DIR") or os.path.join(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "certs")

