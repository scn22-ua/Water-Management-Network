# -*- coding: utf-8 -*-
"""
WM_WS_M - Monitor de la Estación de Riego (Release 2)
Asignatura: Sistemas Distribuidos (SD 26/27) - Water Management Network

Parámetros:
    python WM_WS_M.py <socket_port_engine> <central_ip:port> <ws_id> [--registry <https://host:port>]

Funcionalidades Release 2:
    * Menú interactivo para conectarse a WM_Registry por HTTPS (alta, baja, re-autenticación)
    * Autenticación en WM_Central usando el token obtenido de WM_Registry
    * Recepción de clave de cifrado simétrico ÚNICA por WS y reenvío al Engine
    * Cifrado simétrico de mensajes enviados a WM_Central (FAULT, RESOLVED, PING)
"""

import os
import sys
import time
import socket
import select
import threading
import logging
import requests
import urllib3

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

if sys.platform.startswith('win'):
    try:
        sys.stdout.reconfigure(encoding='utf-8')
        sys.stderr.reconfigure(encoding='utf-8')
    except Exception:
        pass

import common.protocol as protocol
import common.crypto_utils as crypto_utils

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] [WM_WS_M] %(message)s',
    datefmt='%H:%M:%S'
)
logger = logging.getLogger("WM_WS_M")


class WateringStationMonitor:
    def __init__(self, engine_port: int, central_addr: tuple, ws_id: str, registry_url: str):
        self.engine_port = engine_port
        self.central_host, self.central_port = central_addr
        self.ws_id = ws_id.upper()
        self.registry_url = registry_url.rstrip("/")
        self.location = f"Estacion_{self.ws_id}"

        self.running = True
        self.central_sock = None
        self.central_lock = threading.Lock()

        self.engine_sock = None
        self.engine_lock = threading.Lock()
        self.is_fault = False

        # Credenciales Release 2
        self.auth_token = None
        self.sym_key = None
        self.auto_register = os.environ.get("AUTO_REGISTER", "1") == "1"

    # =========================================================================
    # REGISTRO SEGURO POR HTTPS EN WM_Registry
    # =========================================================================
    def register_in_registry(self, location: str = None, city: str = None) -> bool:
        if location:
            self.location = location
        url = f"{self.registry_url}/api/registry/stations/{self.ws_id}"
        payload = {"ws_id": self.ws_id, "location": self.location}
        if city:
            payload["city"] = city
        try:
            logger.info(f"Conectando por HTTPS a WM_Registry ({url})...")
            resp = requests.put(url, json=payload, verify=False, timeout=8)
            if resp.status_code in (200, 201):
                data = resp.json()
                self.auth_token = data.get("auth_token")
                logger.info(f"Registro exitoso en WM_Registry. Token recibido para {self.ws_id}.")
                return True
            else:
                logger.error(f"Error en WM_Registry ({resp.status_code}): {resp.text}")
                return False
        except Exception as e:
            logger.error(f"No se pudo conectar a WM_Registry ({url}): {e}")
            return False

    def unregister_from_registry(self) -> bool:
        url = f"{self.registry_url}/api/registry/stations/{self.ws_id}"
        try:
            resp = requests.delete(url, verify=False, timeout=8)
            if resp.status_code == 200:
                self.auth_token = None
                self.sym_key = None
                self._close_central_socket()
                self.send_key_to_engine(None)
                logger.info(f"Estación {self.ws_id} dada de baja en WM_Registry.")
                return True
            logger.warning(f"Baja fallida ({resp.status_code}): {resp.text}")
            return False
        except Exception as e:
            logger.error(f"Error al dar de baja en WM_Registry: {e}")
            return False

    def _close_central_socket(self):
        with self.central_lock:
            if self.central_sock:
                try:
                    self.central_sock.close()
                except Exception:
                    pass
                self.central_sock = None

    # =========================================================================
    # AUTENTICACIÓN CON WM_Central (Recibe sym_key única por WS)
    # =========================================================================
    def connect_and_auth_central(self) -> bool:
        if not self.auth_token:
            if self.auto_register:
                if not self.register_in_registry():
                    return False
            else:
                logger.warning("Sin auth_token de WM_Registry. Usa el menú [1] para registrarte primero.")
                return False

        try:
            logger.info(f"Autenticando en WM_Central ({self.central_host}:{self.central_port})...")
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.connect((self.central_host, self.central_port))

            auth_payload = f"AUTH{protocol.DELIMITER}{self.ws_id}{protocol.DELIMITER}{self.location}{protocol.DELIMITER}{self.auth_token}"
            protocol.send_frame(s, auth_payload, wait_ack=True)

            resp = protocol.recv_frame(s, send_ack=True, timeout=10.0)
            if resp.startswith("AUTH_OK"):
                parts = resp.split(protocol.DELIMITER)
                if len(parts) >= 3:
                    self.sym_key = parts[2].strip()
                with self.central_lock:
                    self.central_sock = s
                logger.info(f"Autenticación exitosa en WM_Central. Clave simétrica asignada para {self.ws_id}.")
                self.send_key_to_engine(self.sym_key)
                return True
            else:
                logger.error(f"Autenticación denegada por Central: {resp}")
                s.close()
                # Si el token fue revocado/inválido, limpiar token local
                self.auth_token = None
                self.sym_key = None
                return False
        except Exception as e:
            logger.warning(f"No se pudo conectar a Central: {e}")
            return False

    def send_to_central(self, msg: str):
        with self.central_lock:
            if self.central_sock and self.sym_key:
                try:
                    enc = crypto_utils.encrypt_text(msg, self.sym_key)
                    protocol.send_frame(self.central_sock, f"ENC{protocol.DELIMITER}{enc}", wait_ack=True, timeout=5.0)
                except Exception as e:
                    logger.error(f"Error enviando mensaje cifrado a Central (posible revocación): {e}")
                    try:
                        self.central_sock.close()
                    except Exception:
                        pass
                    self.central_sock = None
                    self.sym_key = None
                    self.send_key_to_engine(None)

    # =========================================================================
    # COMUNICACIÓN LOCAL CON ENGINE (WM_WS_E)
    # =========================================================================
    def send_key_to_engine(self, sym_key: str):
        with self.engine_lock:
            if self.engine_sock:
                try:
                    if sym_key:
                        protocol.send_frame(self.engine_sock, f"KEY{protocol.DELIMITER}{sym_key}", wait_ack=False, timeout=2.0)
                    else:
                        protocol.send_frame(self.engine_sock, "KEY_REVOKED", wait_ack=False, timeout=2.0)
                except Exception:
                    pass

    def start_engine_server(self):
        server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_sock.bind(('0.0.0.0', self.engine_port))
        server_sock.listen(2)
        logger.info(f"Esperando conexión de WM_WS_E en puerto local {self.engine_port}...")

        while self.running:
            try:
                sock, addr = server_sock.accept()
                logger.info(f"Conectado Engine WM_WS_E desde {addr}")
                with self.engine_lock:
                    self.engine_sock = sock
                if self.sym_key:
                    self.send_key_to_engine(self.sym_key)
                self.monitor_engine_loop(sock)
            except Exception as e:
                if self.running:
                    logger.error(f"Error en servidor para Engine: {e}")
                time.sleep(1)

    def monitor_engine_loop(self, sock: socket.socket):
        consecutive_timeouts = 0
        MAX_TIMEOUTS = 3

        while self.running and sock:
            try:
                protocol.send_frame(sock, "PING", wait_ack=False, timeout=2.0)

                r, _, _ = select.select([sock], [], [], 2.0)
                if not r:
                    consecutive_timeouts += 1
                    logger.warning(f"Sin respuesta del Engine ({consecutive_timeouts}/{MAX_TIMEOUTS})...")
                    if consecutive_timeouts >= MAX_TIMEOUTS:
                        self.handle_fault("TIMEOUT_NO_RESP")
                else:
                    reply = protocol.recv_frame(sock, send_ack=False, timeout=2.0)
                    if not reply:
                        logger.info("Engine desconectado. Esperando reconexión...")
                        break

                    if "KO" in reply:
                        self.handle_fault("KO_LEAK_SIMULATED")
                    else:
                        consecutive_timeouts = 0
                        if self.is_fault:
                            logger.info("Salud del Engine restablecida (OK). Informando a Central...")
                            self.send_to_central(f"RESOLVED{protocol.DELIMITER}{self.ws_id}")
                            self.is_fault = False

                time.sleep(1.0)
            except OSError as e:
                logger.info(f"Engine desconectado ({e}). Esperando reconexión...")
                break
            except Exception as e:
                logger.warning(f"Error inesperado en ciclo de salud con Engine: {e}")
                break

        with self.engine_lock:
            if self.engine_sock is sock:
                self.engine_sock = None
        try:
            sock.close()
        except Exception:
            pass

    def handle_fault(self, reason: str):
        if not self.is_fault:
            self.is_fault = True
            logger.error(f"ALERTA CRÍTICA: Avería/Fuga detectada en {self.ws_id} ({reason})")
            self.send_to_central(f"FAULT{protocol.DELIMITER}{self.ws_id}{protocol.DELIMITER}LEAK")

    def central_keepalive_loop(self):
        while self.running:
            if not self.central_sock:
                self.connect_and_auth_central()
            else:
                # Comprobar periódicamente si Central cerró el socket (p. ej. revocación de claves)
                try:
                    r, _, _ = select.select([self.central_sock], [], [], 0.2)
                    if r:
                        peek = self.central_sock.recv(1, socket.MSG_PEEK)
                        if not peek:
                            logger.warning("Conexión cerrada por WM_Central (posible revocación de claves).")
                            self._close_central_socket()
                            self.sym_key = None
                            self.auth_token = None
                            self.send_key_to_engine(None)
                except Exception:
                    self._close_central_socket()
                    self.sym_key = None
                    self.send_key_to_engine(None)
            time.sleep(3)

    def console_menu_loop(self):
        if not sys.stdin or not sys.stdin.isatty():
            # En contenedores sin TTY interactiva solo mantenemos vivo el hilo principal
            while self.running:
                time.sleep(5)
            return

        print("\n--- MENU MONITOR WM_WS_M (Release 2) ---")
        print("  [1] Registrar / Renovar en WM_Registry (HTTPS)")
        print("  [2] Dar de baja en WM_Registry (DELETE)")
        print("  [3] Autenticar / Re-autenticar con WM_Central (obtener clave simetrica)")
        print("  [4] Ver estado actual y credenciales")
        print("----------------------------------------\n")

        while self.running:
            try:
                line = sys.stdin.readline()
                if not line:
                    time.sleep(2)
                    continue
                choice = line.strip()
                if choice == "1":
                    self.register_in_registry()
                elif choice == "2":
                    self.unregister_from_registry()
                elif choice == "3":
                    self._close_central_socket()
                    self.connect_and_auth_central()
                elif choice == "4":
                    print(f"\n[ESTADO {self.ws_id}]")
                    print(f"  * Registry URL : {self.registry_url}")
                    print(f"  * Token activo : {'SI' if self.auth_token else 'NO'}")
                    print(f"  * Clave sim.   : {'SI' if self.sym_key else 'NO'}")
                    print(f"  * Central conn : {'SI' if self.central_sock else 'NO'}")
                    print(f"  * Engine conn  : {'SI' if self.engine_sock else 'NO'}\n")
            except Exception:
                break

    def run(self):
        # 1. Conectar/autenticar inicialmente (si AUTO_REGISTER=1)
        if self.auto_register:
            self.register_in_registry()
            self.connect_and_auth_central()

        # 2. Hilo keepalive / reconexión con Central
        t_ka = threading.Thread(target=self.central_keepalive_loop, daemon=True)
        t_ka.start()

        # 3. Hilo servidor de sockets para el Engine
        t_eng = threading.Thread(target=self.start_engine_server, daemon=True)
        t_eng.start()

        # 4. Menú interactivo de consola
        self.console_menu_loop()


def main():
    if len(sys.argv) < 4:
        print("Uso: python WM_WS_M.py <socket_port_engine> <central_ip:port> <ws_id> [--registry <https://host:port>]")
        sys.exit(1)

    engine_port = int(sys.argv[1])
    central_arg = sys.argv[2]
    ws_id = sys.argv[3]

    registry_url = os.environ.get("REGISTRY_URL", "https://127.0.0.1:9200")
    if "--registry" in sys.argv:
        idx = sys.argv.index("--registry")
        if idx + 1 < len(sys.argv):
            registry_url = sys.argv[idx + 1]

    if ":" not in central_arg:
        print("Error: central_ip:port debe tener formato host:puerto")
        sys.exit(1)

    c_host, c_port = central_arg.split(":")
    c_port = int(c_port)

    print("=" * 65)
    print(f"   WATERING STATION MONITOR - {ws_id} (Release 2)")
    print(f"   * Puerto para WM_WS_E : {engine_port}")
    print(f"   * Conexión a Central  : {c_host}:{c_port}")
    print(f"   * WM_Registry (HTTPS) : {registry_url}")
    print("=" * 65)

    monitor = WateringStationMonitor(engine_port, (c_host, c_port), ws_id, registry_url)
    try:
        monitor.run()
    except KeyboardInterrupt:
        print("\nMonitor detenido.")


if __name__ == '__main__':
    main()
