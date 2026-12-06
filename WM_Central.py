# -*- coding: utf-8 -*-
"""
WM_Central - Módulo Central de Control y Monitorización (Release 2)
Asignatura: Sistemas Distribuidos (SD 26/27) - Water Management Network

Parámetros:
    python WM_Central.py <socket_port> <kafka_broker> [--web-port <port>]

Funcionalidades Release 2:
    * Autenticación de WM_WS_M validando credenciales emitidas por WM_Registry
    * Generación y distribución de clave simétrica ÚNICA por WS (Fernet AES-128-CBC + HMAC)
    * Revocación / Restauración de claves ante vulnerabilidades
    * Cifrado simétrico en canal sockets y colas Kafka entre Central y WS
    * Integración de API_Central (RESTful) y registro de Auditoría estructurado
    * Gestión de alertas meteorológicas recibidas desde WM_W
"""

import sys
import os
import time
import socket
import threading
import datetime
import logging
import requests
import urllib3
from flask import Flask, render_template, jsonify, request
from flask_cors import CORS

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

if sys.platform.startswith('win'):
    try:
        sys.stdout.reconfigure(encoding='utf-8')
        sys.stderr.reconfigure(encoding='utf-8')
    except Exception:
        pass

import common.protocol as protocol
import common.kafka_config as kconfig
import common.crypto_utils as crypto_utils
import database.db as db
from API_Central import api_central_bp, bind_central

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] [WM_Central] %(message)s',
    datefmt='%H:%M:%S'
)
logger = logging.getLogger("WM_Central")

app = Flask(
    __name__,
    template_folder=os.path.join(os.path.dirname(__file__), 'web', 'templates'),
    static_folder=os.path.join(os.path.dirname(__file__), 'web', 'static')
)
CORS(app)
app.register_blueprint(api_central_bp)
logging.getLogger('werkzeug').setLevel(logging.WARNING)


class CentralSystem:
    def __init__(self, socket_port: int, kafka_broker: str, web_port: int = 3000):
        self.socket_port = socket_port
        self.fo_auth_port = socket_port + 1
        self.kafka_broker = kafka_broker
        self.web_port = web_port
        self.running = True

        self.connected_ws_sockets = {}
        self.socket_lock = threading.Lock()

        self.authenticated_fo_sockets = {}
        self.fo_socket_lock = threading.Lock()

        self.producer = None
        self.consumer_thread = None

        self.recent_events = []
        self.events_lock = threading.Lock()

        logger.info("Inicializando Base de Datos SQLite (Release 2)...")
        db.init_db()
        db.reset_stations_to_offline()
        db.add_audit_log("CENTRAL", "127.0.0.1", "SYSTEM_START", "WM_Central iniciado. Estaciones en modo OFFLINE.")
        self.add_event("SYSTEM", "CENTRAL", "AUTH", "Sistema Central iniciado. Estaciones en modo OFFLINE.")

    def add_event(self, ws_id: str, operator_id: str, status: str, details: str):
        with self.events_lock:
            evt = {
                "ws_id": ws_id,
                "operator_id": operator_id,
                "status": status,
                "details": details,
                "start_time": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            }
            self.recent_events.insert(0, evt)
            if len(self.recent_events) > 40:
                self.recent_events.pop()

    # =========================================================================
    # 1. SERVIDOR DE SOCKETS (Comunicación segura con WM_WS_M)
    # =========================================================================
    def start_socket_server(self):
        server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_sock.bind(('0.0.0.0', self.socket_port))
        server_sock.listen(20)
        logger.info(f"Servidor de Sockets WS escuchando en puerto {self.socket_port}")

        while self.running:
            try:
                client_sock, client_addr = server_sock.accept()
                t = threading.Thread(
                    target=self.handle_ws_monitor_connection,
                    args=(client_sock, client_addr),
                    daemon=True
                )
                t.start()
            except Exception as e:
                if self.running:
                    logger.error(f"Error aceptando conexión socket: {e}")
                break

    def handle_ws_monitor_connection(self, sock: socket.socket, addr):
        client_ip = addr[0] if addr else "-"
        logger.info(f"Nueva conexión socket entrante desde {addr}")
        ws_id = None
        sym_key = None
        try:
            msg = protocol.recv_frame(sock, send_ack=True, timeout=15.0)
            if not msg:
                sock.close()
                return

            parts = msg.split(protocol.DELIMITER)
            cmd = parts[0]

            if cmd in ("AUTH", "REGISTER") and len(parts) >= 2:
                ws_id = parts[1].strip().upper()
                location = parts[2].strip() if len(parts) > 2 else "Parque Urbano"
                auth_token = parts[3].strip() if len(parts) > 3 else ""

                logger.info(f"Solicitud de autenticación de estación: {ws_id} desde {client_ip}")

                st = db.get_station(ws_id)
                registry_url = os.environ.get("REGISTRY_URL", "").rstrip("/")

                # Si no está validada localmente y hay REGISTRY_URL configurado, verificar vía API REST
                if (not st or not st.get("registered") or st.get("auth_token") != auth_token) and registry_url and auth_token:
                    try:
                        vr = requests.post(
                            f"{registry_url}/api/registry/verify",
                            json={"ws_id": ws_id, "auth_token": auth_token},
                            verify=False,
                            timeout=5
                        )
                        if vr.status_code == 200 and vr.json().get("valid"):
                            db.register_station_registry(ws_id, location, auth_token)
                            st = db.get_station(ws_id)
                            logger.info(f"Token de {ws_id} verificado vía API REST de WM_Registry.")
                    except Exception as re_err:
                        logger.warning(f"No se pudo verificar contra WM_Registry ({registry_url}): {re_err}")

                if not st or not st.get("registered"):
                    reason = f"Estación {ws_id} no registrada en WM_Registry"
                    logger.warning(f"Autenticación denegada ({ws_id}): {reason}")
                    db.add_audit_log(ws_id, client_ip, "AUTH_FAILED", reason)
                    self.add_event(ws_id, "SYSTEM", "AUTH_FAIL", reason)
                    protocol.send_frame(sock, f"AUTH_FAIL{protocol.DELIMITER}{reason}", wait_ack=False)
                    sock.close()
                    ws_id = None
                    return

                if not auth_token or st.get("auth_token") != auth_token:
                    reason = f"Credencial/token inválido o revocado para {ws_id}"
                    logger.warning(f"Autenticación denegada ({ws_id}): {reason}")
                    db.add_audit_log(ws_id, client_ip, "AUTH_FAILED", reason)
                    self.add_event(ws_id, "SYSTEM", "AUTH_FAIL", reason)
                    protocol.send_frame(sock, f"AUTH_FAIL{protocol.DELIMITER}{reason}", wait_ack=False)
                    sock.close()
                    ws_id = None
                    return

                # Autenticación exitosa: generar clave simétrica ÚNICA para esta WS
                sym_key = crypto_utils.generate_symmetric_key()
                db.set_station_sym_key(ws_id, sym_key)

                # Si tiene alerta climática activa, pasa a OUT_OF_SERVICE; si no, AVAILABLE
                if st.get("weather_alert"):
                    db.update_station_status(ws_id, "OUT_OF_SERVICE")
                    status_msg = "OUT_OF_SERVICE (alerta climática activa)"
                else:
                    db.update_station_status(ws_id, "AVAILABLE")
                    status_msg = "DISPONIBLE"

                # Devolver AUTH_OK#ws_id#sym_key
                protocol.send_frame(
                    sock,
                    f"AUTH_OK{protocol.DELIMITER}{ws_id}{protocol.DELIMITER}{sym_key}",
                    wait_ack=True
                )

                with self.socket_lock:
                    self.connected_ws_sockets[ws_id] = sock

                db.add_audit_log(ws_id, client_ip, "AUTH_SUCCESS", f"Estación {ws_id} autenticada. Clave simétrica asignada.")
                self.add_event(ws_id, "SYSTEM", "AUTH", f"Estación {ws_id} autenticada con clave simétrica ({status_msg})")
                logger.info(f"Estación {ws_id} autenticada con éxito. Estado: {status_msg}")
            else:
                db.add_audit_log("UNKNOWN", client_ip, "PROTOCOL_ERROR", f"Trama inicial inesperada: {msg[:40]}")
                sock.close()
                return

            # 2. Bucle de recepción de eventos del Monitor (cifrados con sym_key)
            while self.running:
                try:
                    frame = protocol.recv_frame(sock, send_ack=True, timeout=30.0)
                    if not frame:
                        break

                    # Verificar si las claves fueron revocadas mientras estaba conectada
                    curr_st = db.get_station(ws_id)
                    if not curr_st or not curr_st.get("sym_key"):
                        logger.warning(f"Claves revocadas para {ws_id}, cerrando sesión.")
                        break
                    current_sym_key = curr_st["sym_key"]

                    # Descifrar trama si viene con prefijo ENC#
                    if frame.startswith(f"ENC{protocol.DELIMITER}"):
                        cipher_payload = frame.split(protocol.DELIMITER, 1)[1]
                        plain = crypto_utils.decrypt_text(cipher_payload, current_sym_key)
                        if plain is None:
                            logger.error(f"Error de descifrado en socket de {ws_id} (posible MITM o clave inválida)")
                            db.add_audit_log(ws_id, client_ip, "MITM_OR_KEY_ERROR", "Fallo al descifrar trama socket del Monitor")
                            continue
                    else:
                        # Rechazar mensajes sin cifrar una vez autenticado
                        logger.warning(f"Trama sin cifrar recibida de {ws_id}, ignorando por seguridad.")
                        db.add_audit_log(ws_id, client_ip, "UNENCRYPTED_REJECTED", "Trama en claro rechazada tras autenticación")
                        continue

                    data = plain.split(protocol.DELIMITER)
                    op = data[0]

                    if op == "FAULT":
                        fault_type = data[2] if len(data) > 2 else "LEAK"
                        logger.warning(f"ALERTA: Fuga o fallo detectado en {ws_id} ({fault_type})")
                        db.update_station_status(ws_id, "LEAK")
                        self.send_kafka_command(ws_id, "STOP_WATERING", reason="LEAK_DETECTED")
                        db.add_audit_log(ws_id, client_ip, "FAULT_LEAK", f"Fuga detectada en {ws_id} ({fault_type})")
                        self.add_event(ws_id, "SYSTEM", "LEAK", f"Fuga detectada en {ws_id}. Riego detenido.")

                    elif op == "RESOLVED":
                        logger.info(f"Avería resuelta en estación {ws_id}.")
                        if curr_st.get("weather_alert"):
                            db.update_station_status(ws_id, "OUT_OF_SERVICE")
                        else:
                            db.update_station_status(ws_id, "AVAILABLE")
                        db.add_audit_log(ws_id, client_ip, "FAULT_RESOLVED", f"Avería solucionada en {ws_id}")
                        self.add_event(ws_id, "SYSTEM", "AUTH", f"Avería solucionada en {ws_id}.")

                    elif op == "PING":
                        enc_pong = crypto_utils.encrypt_text("PONG", current_sym_key)
                        protocol.send_frame(sock, f"ENC{protocol.DELIMITER}{enc_pong}", wait_ack=False)

                except socket.timeout:
                    continue
                except (ConnectionResetError, BrokenPipeError):
                    break

        except Exception as e:
            logger.error(f"Error en comunicación socket con {addr} ({ws_id}): {e}")
        finally:
            if ws_id:
                logger.warning(f"Estación {ws_id} desconectada del servidor de sockets.")
                with self.socket_lock:
                    if self.connected_ws_sockets.get(ws_id) is sock:
                        del self.connected_ws_sockets[ws_id]
                curr = db.get_station(ws_id)
                if curr and curr.get("status") != "OUT_OF_SERVICE":
                    db.update_station_status(ws_id, "OFFLINE")
                db.add_audit_log(ws_id, client_ip, "WS_DISCONNECTED", f"Estación {ws_id} desconectada")
                self.add_event(ws_id, "SYSTEM", "OFFLINE", f"Estación {ws_id} desconectada")
            try:
                sock.close()
            except Exception:
                pass

    def revoke_ws_keys(self, ws_id: str, source_ip: str = "-") -> bool:
        """
        Revoca/restaura las claves de una WS específica: borra sym_key y auth_token,
        pasa la WS a OUT_OF_SERVICE y cierra su socket activo para obligar a re-autenticar.
        """
        ok = db.revoke_station_keys(ws_id)
        if not ok:
            return False

        self.send_kafka_command(ws_id, "BLOCK", reason="KEYS_REVOKED")
        with self.socket_lock:
            sock = self.connected_ws_sockets.pop(ws_id, None)
            if sock:
                try:
                    sock.close()
                except Exception:
                    pass

        db.add_audit_log(ws_id, source_ip, "KEYS_REVOKED", f"Claves de {ws_id} revocadas por Central. Estación fuera de servicio.")
        self.add_event(ws_id, "CENTRAL", "BLOCK", f"Claves de {ws_id} revocadas (OUT_OF_SERVICE). Requiere nueva autenticación.")
        logger.warning(f"Claves revocadas para {ws_id} desde {source_ip}")
        return True

    # =========================================================================
    # 1b. SERVIDOR DE SOCKETS PARA OPERARIOS FO
    # =========================================================================
    def start_fo_auth_server(self):
        server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_sock.bind(('0.0.0.0', self.fo_auth_port))
        server_sock.listen(20)
        logger.info(f"Servidor de Autenticación FO escuchando en puerto {self.fo_auth_port}")

        while self.running:
            try:
                client_sock, client_addr = server_sock.accept()
                t = threading.Thread(
                    target=self.handle_fo_connection,
                    args=(client_sock, client_addr),
                    daemon=True
                )
                t.start()
            except Exception as e:
                if self.running:
                    logger.error(f"Error aceptando conexión FO: {e}")
                break

    def handle_fo_connection(self, sock: socket.socket, addr):
        client_ip = addr[0] if addr else "-"
        fo_id = None
        try:
            msg = protocol.recv_frame(sock, send_ack=True, timeout=15.0)
            if not msg:
                sock.close()
                return

            parts = msg.split(protocol.DELIMITER)
            if parts[0] == "AUTH" and len(parts) >= 2:
                fo_id = parts[1].strip()
                op_info = db.get_operator(fo_id)
                if op_info:
                    protocol.send_frame(sock, f"AUTH_OK{protocol.DELIMITER}{fo_id}", wait_ack=True)
                    with self.fo_socket_lock:
                        self.authenticated_fo_sockets[fo_id] = sock
                    db.add_audit_log(fo_id, client_ip, "FO_AUTH_SUCCESS", f"Operario {fo_id} autenticado")
                    self.add_event(fo_id, "SYSTEM", "AUTH", f"Operario {fo_id} autenticado ({op_info['name']})")
                else:
                    protocol.send_frame(sock, f"AUTH_FAIL{protocol.DELIMITER}Operario {fo_id} no registrado", wait_ack=False)
                    db.add_audit_log(fo_id, client_ip, "FO_AUTH_FAILED", f"Operario {fo_id} no registrado")
                    sock.close()
                    return
            else:
                sock.close()
                return

            while self.running:
                try:
                    frame = protocol.recv_frame(sock, send_ack=True, timeout=60.0)
                    if not frame or frame.startswith("LOGOUT"):
                        break
                except socket.timeout:
                    continue
                except (ConnectionResetError, BrokenPipeError):
                    break
        except Exception as e:
            logger.error(f"Error en sesión FO {addr} ({fo_id}): {e}")
        finally:
            if fo_id:
                with self.fo_socket_lock:
                    if fo_id in self.authenticated_fo_sockets:
                        del self.authenticated_fo_sockets[fo_id]
                db.add_audit_log(fo_id, client_ip, "FO_DISCONNECTED", f"Operario {fo_id} desconectado")
            try:
                sock.close()
            except Exception:
                pass

    # =========================================================================
    # 2. KAFKA (Comandos cifrados con WS y Respuestas con FO)
    # =========================================================================
    def start_kafka(self):
        logger.info(f"Conectando a Kafka broker en {self.kafka_broker}...")
        try:
            self.producer = kconfig.create_producer(self.kafka_broker)
            logger.info("Productor Kafka inicializado con éxito")
        except Exception as e:
            logger.error(f"Error al crear productor Kafka: {e}")
            return

        self.consumer_thread = threading.Thread(target=self.kafka_consumer_loop, daemon=True)
        self.consumer_thread.start()

    def send_kafka_command(self, ws_id: str, command: str, duration: int = 0, operator_id: str = "CENTRAL", reason: str = ""):
        if not self.producer:
            return

        targets = [s["id"] for s in db.get_all_stations()] if ws_id == "ALL" else [ws_id]
        for target_ws in targets:
            payload = {
                "ws_id": target_ws,
                "command": command,
                "duration": duration,
                "operator_id": operator_id,
                "reason": reason,
                "timestamp": datetime.datetime.now().isoformat()
            }
            st = db.get_station(target_ws)
            sym_key = st.get("sym_key") if st else None

            if sym_key:
                wire_msg = {
                    "ws_id": target_ws,
                    "encrypted": True,
                    "payload": crypto_utils.encrypt_json(payload, sym_key)
                }
            else:
                wire_msg = payload

            try:
                self.producer.send(kconfig.TOPIC_COMMANDS, wire_msg)
                self.producer.flush()
                logger.info(f"Orden Kafka enviada [{command}] para {target_ws} (cifrado={bool(sym_key)})")
            except Exception as e:
                logger.error(f"Error enviando orden Kafka a {target_ws}: {e}")

    def notify_operator(self, operator_id: str, ws_id: str, status: str, message: str, data: dict = None):
        if not self.producer:
            return
        payload = {
            "operator_id": operator_id,
            "ws_id": ws_id,
            "status": status,
            "message": message,
            "data": data or {},
            "timestamp": datetime.datetime.now().isoformat()
        }
        try:
            self.producer.send(kconfig.TOPIC_RESPONSES, payload)
            self.producer.flush()
        except Exception as e:
            logger.error(f"Error enviando notificación a operario {operator_id}: {e}")

    def kafka_consumer_loop(self):
        consumer = None
        telemetry_consumer = None
        while self.running:
            try:
                consumer = kconfig.create_consumer(
                    topic=kconfig.TOPIC_REQUESTS,
                    bootstrap_servers=self.kafka_broker,
                    group_id="wm-central-requests-group"
                )
                telemetry_consumer = kconfig.create_consumer(
                    topic=kconfig.TOPIC_TELEMETRY,
                    bootstrap_servers=self.kafka_broker,
                    group_id="wm-central-telemetry-group"
                )
                break
            except Exception as e:
                logger.warning(f"Reintentando conexión con Kafka consumer: {e}")
                time.sleep(3)

        t_telem = threading.Thread(target=self._process_telemetry, args=(telemetry_consumer,), daemon=True)
        t_telem.start()

        while self.running:
            try:
                msg_batch = consumer.poll(timeout_ms=500)
                for tp, messages in msg_batch.items():
                    for record in messages:
                        if isinstance(record.value, dict):
                            self.process_operator_request(record.value)
            except Exception as e:
                logger.error(f"Error en bucle de peticiones Kafka: {e}")
                time.sleep(1)

    def _process_telemetry(self, consumer):
        while self.running:
            try:
                msg_batch = consumer.poll(timeout_ms=500)
                for tp, messages in msg_batch.items():
                    for record in messages:
                        if isinstance(record.value, dict):
                            self.process_ws_telemetry(record.value)
            except Exception as e:
                logger.error(f"Error en procesado de telemetría: {e}")
                time.sleep(1)

    def process_operator_request(self, req: dict):
        operator_id = req.get("operator_id")
        ws_id = req.get("ws_id")
        duration = int(req.get("duration", 15))
        req_id = req.get("request_id")
        extra_base = {"request_id": req_id}

        logger.info(f"Solicitud de riego recibida de {operator_id} para {ws_id} ({duration}s)")

        op_info = db.get_operator(operator_id)
        if not op_info and operator_id != "CENTRAL":
            db.add_audit_log(operator_id or "UNKNOWN", "-", "REQUEST_REJECTED", f"Operario no registrado intentó regar {ws_id}")
            self.notify_operator(operator_id, ws_id, "REJECTED", f"Operario {operator_id} no registrado.", extra_base)
            return

        self.notify_operator(operator_id, ws_id, "PROGRESS", f"Paso 1/3: Verificando estación {ws_id}...", extra_base)

        st = db.get_station(ws_id)
        if not st:
            self.notify_operator(operator_id, ws_id, "REJECTED", f"La estación {ws_id} no existe.", extra_base)
            return

        if not st.get("registered") or not st.get("sym_key"):
            db.add_audit_log(operator_id, "-", "REQUEST_REJECTED", f"Denegado riego en {ws_id}: sin registro/clave válida")
            self.notify_operator(operator_id, ws_id, "REJECTED", f"Denegado: Estación {ws_id} sin registro o claves revocadas.", extra_base)
            return

        if st.get("weather_alert"):
            self.notify_operator(operator_id, ws_id, "REJECTED", f"Denegado: Alerta meteorológica activa en {ws_id} ({st.get('weather_cond')}).", extra_base)
            return

        if st["status"] == "OFFLINE":
            self.notify_operator(operator_id, ws_id, "REJECTED", f"Denegado: Estación {ws_id} DESCONECTADA.", extra_base)
            return
        elif st["status"] == "LEAK":
            self.notify_operator(operator_id, ws_id, "REJECTED", f"Denegado: Estación {ws_id} presenta FUGA.", extra_base)
            return
        elif st["status"] == "OUT_OF_SERVICE":
            self.notify_operator(operator_id, ws_id, "REJECTED", f"Denegado: Estación {ws_id} FUERA DE SERVICIO.", extra_base)
            return
        elif st["status"] == "WATERING":
            self.notify_operator(operator_id, ws_id, "REJECTED", f"Denegado: Estación {ws_id} ya está REGANDO.", extra_base)
            return

        self.notify_operator(operator_id, ws_id, "PROGRESS", f"Paso 2/3: Autorizando {ws_id}...", extra_base)
        time.sleep(0.3)

        db.update_station_status(ws_id, "WATERING")
        db.update_station_telemetry(ws_id, flow=0.0, accumulated_vol=0.0, operator_id=operator_id)
        self.send_kafka_command(ws_id, "START_WATERING", duration=duration, operator_id=operator_id)

        approved_extra = dict(extra_base)
        approved_extra.update({"duration": duration, "ws_id": ws_id})
        self.notify_operator(operator_id, ws_id, "APPROVED", f"Paso 3/3: Riego autorizado en {ws_id}.", approved_extra)
        db.add_audit_log(operator_id, "-", "WATERING_STARTED", f"Riego iniciado en {ws_id} ({duration}s)")
        self.add_event(ws_id, operator_id, "WATERING", f"Riego iniciado en {ws_id} ({duration}s)")

    def process_ws_telemetry(self, telem: dict):
        # Descifrar telemetría si viene cifrada con clave simétrica de la WS
        if telem.get("encrypted"):
            ws_id = telem.get("ws_id")
            st = db.get_station(ws_id) if ws_id else None
            sym_key = st.get("sym_key") if st else None
            if not sym_key:
                logger.warning(f"Telemetría cifrada recibida para {ws_id} sin clave simétrica válida.")
                return
            decrypted = crypto_utils.decrypt_json(telem.get("payload", ""), sym_key)
            if decrypted is None:
                db.add_audit_log(ws_id or "UNKNOWN", "-", "TELEMETRY_DECRYPT_FAIL", "Fallo al descifrar telemetría Kafka (posible MITM)")
                logger.error(f"Error descifrando telemetría de {ws_id}")
                return
            telem = decrypted

        ws_id = telem.get("ws_id")
        event_type = telem.get("event")
        flow = float(telem.get("flow", 0.0))
        vol = float(telem.get("accumulated_vol", 0.0))
        operator_id = telem.get("operator_id", "CENTRAL")
        duration = int(telem.get("duration", 0))
        remaining = int(telem.get("remaining", 0))

        if event_type == "UPDATE":
            db.update_station_telemetry(ws_id, flow, vol, operator_id)
            # Reenviar telemetría en claro al operario por wm-responses (FO no usa cifrado simétrico)
            if operator_id and operator_id != "CENTRAL":
                self.notify_operator(operator_id, ws_id, "TELEMETRY", "", {
                    "flow": round(flow, 2),
                    "accumulated_vol": round(vol, 2),
                    "remaining": remaining
                })

        elif event_type in ("FINISHED", "ABORTED"):
            status_text = "COMPLETED" if event_type == "FINISHED" else "ABORTED"
            logger.info(f"Riego finalizado en {ws_id}. Vol: {vol:.2f} L, Dur: {duration}s ({status_text})")

            start_time = telem.get("start_time", datetime.datetime.now().isoformat())
            end_time = datetime.datetime.now().isoformat()
            db.log_watering_event(ws_id, operator_id, start_time, end_time, duration, vol, status_text)

            curr = db.get_station(ws_id)
            if curr and curr["status"] == "WATERING":
                # Si había alerta climática pendiente mientras regaba, pasa ahora a OUT_OF_SERVICE
                if curr.get("pending_weather_stop") or curr.get("weather_alert"):
                    db.update_station_status(ws_id, "OUT_OF_SERVICE")
                    db.set_pending_weather_stop(ws_id, False)
                    self.send_kafka_command(ws_id, "BLOCK", reason="WEATHER_ALERT_POST_WATERING")
                    self.add_event(ws_id, "WM_W", "WEATHER_ALERT", f"Riego finalizado en {ws_id}; pasa a FUERA DE SERVICIO por alerta climática.")
                else:
                    db.update_station_status(ws_id, "AVAILABLE")

            self.notify_operator(operator_id, ws_id, "FINISHED", f"Riego concluido en {ws_id}.", {
                "total_volume_liters": round(vol, 2),
                "duration_sec": duration,
                "status": status_text
            })
            db.add_audit_log(operator_id, "-", "WATERING_FINISHED", f"Fin de riego en {ws_id}: {vol:.2f} L en {duration}s ({status_text})")
            self.add_event(ws_id, operator_id, status_text, f"Fin de riego en {ws_id}: {vol:.1f} L en {duration}s")

    # =========================================================================
    # 3. ALERTAS METEOROLÓGICAS (Recibidas desde WM_W vía API_Central)
    # =========================================================================
    def handle_weather_update(self, ws_id: str, city: str, temp_c, condition: str, is_alert: bool, reason: str, source_ip: str = "-"):
        st = db.get_station(ws_id)
        if not st:
            return

        prev_alert = bool(st.get("weather_alert", 0))
        if is_alert:
            if st["status"] == "WATERING":
                # Finalizar riego con normalidad y luego pasar a OUT_OF_SERVICE
                db.update_station_weather(ws_id, city, temp_c, condition, True, pending_stop=True)
                if not prev_alert:
                    db.add_audit_log("WM_W", source_ip, "WEATHER_ALERT", f"Alerta en {ws_id} ({city}: {reason}). Riego en curso finalizará antes de bloquear.")
                    self.add_event(ws_id, "WM_W", "WEATHER_ALERT", f"Alerta clima en {city} ({reason}). {ws_id} se bloqueará al terminar riego.")
            else:
                db.update_station_weather(ws_id, city, temp_c, condition, True, pending_stop=False)
                if st["status"] not in ("OUT_OF_SERVICE", "LEAK", "OFFLINE"):
                    db.update_station_status(ws_id, "OUT_OF_SERVICE")
                    self.send_kafka_command(ws_id, "BLOCK", reason="WEATHER_ALERT")
                if not prev_alert:
                    db.add_audit_log("WM_W", source_ip, "WEATHER_ALERT", f"Alerta en {ws_id} ({city}: {reason}) -> OUT_OF_SERVICE")
                    self.add_event(ws_id, "WM_W", "WEATHER_ALERT", f"Alerta clima en {city} ({reason}). {ws_id} FUERA DE SERVICIO.")
        else:
            db.update_station_weather(ws_id, city, temp_c, condition, False, pending_stop=False)
            if prev_alert:
                if st["status"] == "OUT_OF_SERVICE" and st.get("sym_key") and ws_id in self.connected_ws_sockets:
                    db.update_station_status(ws_id, "AVAILABLE")
                    self.send_kafka_command(ws_id, "ACTIVATE", reason="WEATHER_CLEAR")
                db.add_audit_log("WM_W", source_ip, "WEATHER_CLEAR", f"Clima favorable en {ws_id} ({city}: {temp_c}°C). Alerta cancelada.")
                self.add_event(ws_id, "WM_W", "WEATHER_CLEAR", f"Clima favorable en {city}. {ws_id} restaurada.")

    # =========================================================================
    # 4. ÓRDENES ARBITRARIAS DE CENTRAL
    # =========================================================================
    def central_start_watering(self, ws_id: str, duration: int = 15):
        req = {"operator_id": "CENTRAL", "ws_id": ws_id, "duration": duration}
        self.process_operator_request(req)

    def central_block_ws(self, ws_id: str):
        logger.info(f"CENTRAL: Bloqueando estación {ws_id}")
        self.send_kafka_command(ws_id, "BLOCK", reason="CENTRAL_ORDER")
        db.update_station_status(ws_id, "OUT_OF_SERVICE")
        self.add_event(ws_id, "CENTRAL", "BLOCK", f"Estación {ws_id} bloqueada (FUERA DE SERVICIO)")

    def central_activate_ws(self, ws_id: str):
        st = db.get_station(ws_id)
        if st and not st.get("sym_key"):
            self.add_event(ws_id, "CENTRAL", "BLOCK", f"No se puede activar {ws_id}: sin claves activas.")
            return
        logger.info(f"CENTRAL: Activando estación {ws_id}")
        self.send_kafka_command(ws_id, "ACTIVATE", reason="CENTRAL_ORDER")
        db.update_station_status(ws_id, "AVAILABLE")
        self.add_event(ws_id, "CENTRAL", "AUTH", f"Estación {ws_id} activada por Central (DISPONIBLE)")


central_instance: CentralSystem = None


@app.route('/')
def index():
    return render_template('index.html')


@app.route('/api/status')
def api_status():
    if not central_instance:
        return jsonify({"error": "Central no lista"}), 500
    stations = db.get_all_stations()
    with central_instance.events_lock:
        logs = list(central_instance.recent_events)
    audit_logs = db.get_audit_logs(limit=25)
    return jsonify({
        "stations": stations,
        "logs": logs,
        "audit_logs": audit_logs,
        "timestamp": datetime.datetime.now().isoformat()
    })


@app.route('/api/action', methods=['POST'])
def api_action():
    if not central_instance:
        return jsonify({"success": False, "error": "Central no lista"}), 500
    data = request.json or {}
    action = data.get("action")
    ws_id = data.get("ws_id")
    duration = int(data.get("duration", 15))
    client_ip = request.remote_addr or "-"

    if not ws_id:
        return jsonify({"success": False, "error": "Falta ws_id"}), 400

    if action == "START":
        central_instance.central_start_watering(ws_id, duration)
    elif action == "BLOCK":
        central_instance.central_block_ws(ws_id)
        db.add_audit_log("CENTRAL_WEB", client_ip, "BLOCK_WS", f"Estación {ws_id} bloqueada")
    elif action == "ACTIVATE":
        central_instance.central_activate_ws(ws_id)
        db.add_audit_log("CENTRAL_WEB", client_ip, "ACTIVATE_WS", f"Estación {ws_id} activada")
    elif action == "REVOKE_KEYS":
        central_instance.revoke_ws_keys(ws_id, source_ip=client_ip)
    else:
        return jsonify({"success": False, "error": f"Acción desconocida: {action}"}), 400

    return jsonify({"success": True})


def main():
    global central_instance

    if len(sys.argv) < 3:
        print("Uso obligatorio: python WM_Central.py <socket_port> <kafka_broker> [--web-port <port>]")
        sys.exit(1)

    socket_port = int(sys.argv[1])
    kafka_broker_raw = sys.argv[2]
    kafka_broker = kconfig.normalize_bootstrap_servers(kafka_broker_raw)[0]

    web_port = int(os.environ.get("PORT", 3000))
    if "--web-port" in sys.argv:
        idx = sys.argv.index("--web-port")
        if idx + 1 < len(sys.argv):
            web_port = int(sys.argv[idx + 1])

    print("=" * 65)
    print("   WATER MANAGEMENT NETWORK - CENTRAL (Release 2)")
    print(f"   * Puerto Sockets WM_WS_M    : {socket_port}")
    print(f"   * Puerto Auth. Operarios FO : {socket_port + 1}")
    print(f"   * Broker Kafka              : {kafka_broker}")
    print(f"   * Servidor Web + API_Central: http://0.0.0.0:{web_port}")
    print("=" * 65)

    central_instance = CentralSystem(socket_port, kafka_broker, web_port)
    bind_central(central_instance)

    t_socket = threading.Thread(target=central_instance.start_socket_server, daemon=True)
    t_socket.start()

    t_fo_auth = threading.Thread(target=central_instance.start_fo_auth_server, daemon=True)
    t_fo_auth.start()

    central_instance.start_kafka()

    app.run(host='0.0.0.0', port=web_port, debug=False, use_reloader=False)


if __name__ == '__main__':
    main()
