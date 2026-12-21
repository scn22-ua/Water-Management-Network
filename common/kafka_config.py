# -*- coding: utf-8 -*-
"""
Configuración y Helpers para Kafka - Práctica WaterManagement
Define topics estándar y funciones para publicación y consumo simplificados con JSON.
Soporta el proxy TCP de Railway (caboose.proxy.rlwy.net:37367) y escucha local/interna en puerto 9092.
"""

import os
import sys
import json
import time
import socket
import logging
import threading
from collections import deque
from typing import Dict, Any, Callable, Optional, Union, List
from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import KafkaError

# Configuración segura de UTF-8 en consola Windows
if sys.platform.startswith('win'):
    try:
        sys.stdout.reconfigure(encoding='utf-8')
        sys.stderr.reconfigure(encoding='utf-8')
    except Exception:
        pass

logger = logging.getLogger("KafkaConfig")

# Servidor Kafka por defecto (TCP Proxy de Railway) y puerto de escucha estándar
DEFAULT_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "caboose.proxy.rlwy.net:37367")
LOCAL_KAFKA_PORT = 9092

# Topics del sistema
TOPIC_REQUESTS = "wm-requests"      # FO -> Central (solicitud de riego)
TOPIC_RESPONSES = "wm-responses"    # Central -> FO (notificaciones y resúmenes)
TOPIC_COMMANDS = "wm-commands"      # Central -> WS_E (órdenes de apertura/cierre válvula, bloqueo, etc.)
TOPIC_TELEMETRY = "wm-telemetry"    # WS_E -> Central & FO (caudal y volumen segundo a segundo)

ALL_TOPICS = [TOPIC_REQUESTS, TOPIC_RESPONSES, TOPIC_COMMANDS, TOPIC_TELEMETRY]

def normalize_bootstrap_servers(servers: Optional[Union[str, List[str]]] = None) -> List[str]:
    """
    Normaliza el parámetro de bootstrap servers.
    Acepta:
      - 'caboose.proxy.rlwy.net:37367'
      - '9092' o ':9092' -> 'localhost:9092' (para escucha local / interna)
      - 'caboose.proxy.rlwy.net:37367,localhost:9092' (múltiples brokers)
      - Lista de strings
      - Si está vacío o None, usa DEFAULT_BOOTSTRAP (caboose.proxy.rlwy.net:37367)
    """
    if not servers:
        return [DEFAULT_BOOTSTRAP]
    
    if isinstance(servers, str):
        parts = [p.strip() for p in servers.split(",") if p.strip()]
    elif isinstance(servers, (list, tuple)):
        parts = [str(p).strip() for p in servers if str(p).strip()]
    else:
        parts = [str(servers).strip()]

    normalized = []
    for p in parts:
        if p.isdigit():
            # Si solo se pasa '9092', asumimos localhost:9092
            normalized.append(f"127.0.0.1:{p}")
        elif p.startswith(":"):
            normalized.append(f"127.0.0.1{p}")
        elif p.lower() in ("default", "proxy", "railway"):
            normalized.append(DEFAULT_BOOTSTRAP)
        elif p.lower() in ("local", "localhost"):
            normalized.append(f"127.0.0.1:{LOCAL_KAFKA_PORT}")
        else:
            normalized.append(p)

    return normalized or [DEFAULT_BOOTSTRAP]

def safe_json_deserializer(m: bytes) -> Any:
    """
    Deserializa de forma segura JSON recibido de Kafka sin lanzar excepciones
    fatales si se recibe texto plano o bytes no JSON.
    """
    if m is None:
        return None
    try:
        decoded = m.decode('utf-8', errors='replace')
        return json.loads(decoded)
    except Exception:
        try:
            return m.decode('utf-8', errors='replace')
        except Exception:
            return m

def kafka_security_kwargs() -> Dict[str, Any]:
    """
    Seguridad opcional de Kafka (valorada en el PDF): cifrado SSL/TLS y autenticación SASL.
    Se activa por variables de entorno, así el mismo código sirve con o sin broker seguro:
      KAFKA_SECURITY_PROTOCOL = PLAINTEXT | SSL | SASL_PLAINTEXT | SASL_SSL
      KAFKA_SASL_MECHANISM    = PLAIN | SCRAM-SHA-256 | SCRAM-SHA-512
      KAFKA_SASL_USERNAME / KAFKA_SASL_PASSWORD
      KAFKA_SSL_CAFILE        = ruta al certificado de la CA del broker (opcional)
    La autorización (ACL) se configura en el broker para cada usuario SASL.
    """
    protocol = os.environ.get("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT").strip().upper()
    kwargs: Dict[str, Any] = {}
    if protocol == "PLAINTEXT":
        return kwargs
    kwargs["security_protocol"] = protocol
    if protocol in ("SSL", "SASL_SSL"):
        cafile = os.environ.get("KAFKA_SSL_CAFILE", "").strip()
        if cafile:
            kwargs["ssl_cafile"] = cafile
        kwargs["ssl_check_hostname"] = os.environ.get("KAFKA_SSL_CHECK_HOSTNAME", "1") == "1"
    if protocol.startswith("SASL"):
        kwargs["sasl_mechanism"] = os.environ.get("KAFKA_SASL_MECHANISM", "PLAIN").strip().upper()
        kwargs["sasl_plain_username"] = os.environ.get("KAFKA_SASL_USERNAME", "")
        kwargs["sasl_plain_password"] = os.environ.get("KAFKA_SASL_PASSWORD", "")
    return kwargs


def create_producer(bootstrap_servers: Optional[Union[str, List[str]]] = None) -> KafkaProducer:
    """
    Crea un productor de Kafka optimizado para baja latencia en tiempo real.
    """
    servers = normalize_bootstrap_servers(bootstrap_servers)
    return KafkaProducer(
        bootstrap_servers=servers,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode('utf-8') if not isinstance(v, (bytes, bytearray)) else v,
        # Plazos cortos: si el broker cae, el envío falla pronto y ResilientProducer lo reintenta
        request_timeout_ms=4000,
        delivery_timeout_ms=6000,
        max_block_ms=5000,
        reconnect_backoff_max_ms=3000,
        linger_ms=5,
        retries=5,
        acks=1,
        **kafka_security_kwargs(),
    )

def create_consumer(
    topic: str,
    bootstrap_servers: Optional[Union[str, List[str]]] = None,
    group_id: Optional[str] = None,
    auto_offset_reset: str = "latest"
) -> KafkaConsumer:
    """
    Crea un consumidor Kafka suscrito a un topic con deserialización JSON automática y segura.
    """
    servers = normalize_bootstrap_servers(bootstrap_servers)
    consumer_kwargs = {
        "bootstrap_servers": servers,
        "value_deserializer": safe_json_deserializer,
        "auto_offset_reset": auto_offset_reset,
        "enable_auto_commit": True,
        # Si el proceso muere, el broker libera su partición en 8 s (por defecto tardaría 45 s
        # y el módulo recién reiniciado no recibiría nada hasta entonces)
        "session_timeout_ms": 8000,
        "heartbeat_interval_ms": 2500,
        "reconnect_backoff_max_ms": 3000,  # reconecta pronto cuando el broker vuelve
        "consumer_timeout_ms": 1000,  # Permite que poll/iteraciones no bloqueen para siempre
    }
    if group_id:
        consumer_kwargs["group_id"] = group_id
    consumer_kwargs.update(kafka_security_kwargs())

    return KafkaConsumer(topic, **consumer_kwargs)


def broker_reachable(servers: Union[str, List[str]], timeout: float = 3.0) -> bool:
    """True si algún broker acepta conexiones TCP."""
    for srv in normalize_bootstrap_servers(servers):
        host, _, port = srv.rpartition(":")
        try:
            with socket.create_connection((host, int(port)), timeout=timeout):
                return True
        except (OSError, ValueError):
            continue
    return False


class PendingMessage:
    """Mensaje en la cola de salida. wait() permite saber si llegó al broker."""

    def __init__(self, topic, payload, ttl, key, on_drop):
        self.topic = topic
        self.payload = payload
        self.deadline = time.monotonic() + ttl
        self.key = key
        self.on_drop = on_drop
        self.ok = False
        self.done = threading.Event()

    def wait(self, timeout: float) -> bool:
        self.done.wait(timeout)
        return self.ok


class ResilientProducer:
    """
    Productor que sobrevive a la caída de Kafka (también si está caído al arrancar).

    send() nunca bloquea ni lanza: encola el mensaje y un hilo lo entrega en orden. Si el
    broker no está, el mensaje espera y se reintenta hasta que caduca su ttl.
    payload puede ser un dict o una función que lo construye en el momento del envío (así se
    cifra con la clave vigente); si devuelve None, el mensaje se queda esperando.
    """

    def __init__(self, bootstrap_servers, on_state: Optional[Callable[[bool], None]] = None):
        self.servers = bootstrap_servers
        self.on_state = on_state
        self.connected = None       # None = aún no se sabe
        self.running = True
        self._queue = deque()
        self._lock = threading.Lock()
        self._wake = threading.Event()
        self._producer = None
        threading.Thread(target=self._loop, daemon=True).start()

    def send(self, topic: str, payload, ttl: float = 60.0, key: Optional[str] = None,
             on_drop: Optional[Callable[[], None]] = None) -> PendingMessage:
        item = PendingMessage(topic, payload, ttl, key, on_drop)
        with self._lock:
            self._queue.append(item)
        self._wake.set()
        return item

    def _set_state(self, ok: bool):
        if ok == self.connected:
            return
        self.connected = ok
        if ok:
            logger.info(f"Conexión con Kafka ({self.servers}) establecida.")
        else:
            logger.warning(f"Kafka ({self.servers}) no disponible. Se reintentará automáticamente.")
        if self.on_state:
            try:
                self.on_state(ok)
            except Exception as e:
                logger.error(f"Error notificando el estado de Kafka: {e}")

    def _finish(self, item: PendingMessage, ok: bool):
        with self._lock:
            try:
                self._queue.remove(item)
            except ValueError:
                pass
        item.ok = ok
        item.done.set()
        if not ok and item.on_drop:
            try:
                item.on_drop()
            except Exception as e:
                logger.error(f"Error gestionando un mensaje caducado: {e}")

    def _deliver(self, item: PendingMessage, payload: dict):
        if self._producer is None:
            self._producer = create_producer(self.servers)
        self._producer.send(
            item.topic, payload, key=item.key.encode("utf-8") if item.key else None
        ).get(timeout=10)

    def _loop(self):
        last_check = 0.0
        while self.running:
            self._wake.wait(timeout=1.0)
            self._wake.clear()

            if time.monotonic() - last_check > (5.0 if self.connected else 2.0):
                self._set_state(broker_reachable(self.servers))
                last_check = time.monotonic()

            with self._lock:
                items = list(self._queue)
            for item in items:
                if time.monotonic() > item.deadline:
                    logger.warning(f"Mensaje para '{item.topic}' caducado sin poder entregarse.")
                    self._finish(item, False)
                    continue
                if not self.connected:
                    continue
                try:
                    payload = item.payload() if callable(item.payload) else item.payload
                except Exception as e:
                    logger.error(f"Mensaje para '{item.topic}' descartado, no se pudo construir: {e}")
                    self._finish(item, False)
                    continue
                if payload is None:
                    continue
                try:
                    self._deliver(item, payload)
                except Exception as e:
                    logger.warning(f"Envío a Kafka fallido ({item.topic}), se reintentará: {e}")
                    self._set_state(False)
                    last_check = time.monotonic()
                    continue
                self._finish(item, True)


class SeenMessages:
    """Recuerda los últimos identificadores vistos: tras una caída Kafka puede repetir mensajes."""

    def __init__(self, size: int = 500):
        self._ids = deque(maxlen=size)

    def is_repeated(self, message_id) -> bool:
        if not message_id:
            return False
        if message_id in self._ids:
            return True
        self._ids.append(message_id)
        return False


def commit_now(consumer: KafkaConsumer):
    """
    Confirma los mensajes recibidos ANTES de ejecutarlos. Si el módulo cae justo después, una
    petición u orden de riego no se ejecuta dos veces al volver.
    """
    try:
        consumer.commit()
    except Exception as e:
        logger.warning(f"No se pudo confirmar la lectura en Kafka: {type(e).__name__}")
