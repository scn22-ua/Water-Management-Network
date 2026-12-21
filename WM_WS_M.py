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
import common.registry_tls as registry_tls
import json

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] [WM_WS_M] %(message)s',
    datefmt='%H:%M:%S'
)
logger = logging.getLogger("WM_WS_M")

PING_INTERVAL_S = 5.0        # latido hacia la Central
ENGINE_GRACE_S = 5.0         # margen para que el Engine reconecte antes de reportar avería
AUTH_RETRY_DENIED_S = 10.0   # espera tras una autenticación denegada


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
        self.fault_type = "LEAK"
        self.resolved_pending = False
        self.fault_sent = False                       # la Central ya conoce la avería actual
        self.engine_lost_at = time.monotonic() + 10   # al arrancar se da más margen al Engine
        self.last_ping = 0.0
        self.retry_at = 0.0
        self.problem = "Imposible conectar con WM_Central"  # motivo que se muestra en el panel de la WS

        # Credenciales Release 2
        self.auth_token = None
        self.token_denied = False   # la Central rechazó el token: intentar renovarlo en el Registry
        self.sym_key = None
        self.auto_register = os.environ.get("AUTO_REGISTER", "1") == "1"
        # True tras una revocación de claves por la Central: no se re-autentica solo,
        # hay que usar la opción [3] del menú (requisito del PDF).
        self.keys_revoked = False
        creds_dir = os.environ.get("WS_CREDS_DIR", os.path.join(os.path.dirname(os.path.abspath(__file__)), "ws_creds"))
        self.creds_file = os.path.join(creds_dir, f"{self.ws_id}.json")
        self._load_credentials()

    # =========================================================================
    # CREDENCIALES PERSISTIDAS (token del Registry; la clave simétrica NO se guarda)
    # =========================================================================
    def _load_credentials(self):
        try:
            with open(self.creds_file, "r", encoding="utf-8") as f:
                data = json.load(f)
            if data.get("ws_id") == self.ws_id and data.get("auth_token"):
                self.auth_token = data["auth_token"]
                self.location = data.get("location") or self.location
                logger.info(f"Credenciales de {self.ws_id} cargadas de {self.creds_file}.")
        except FileNotFoundError:
            pass
        except Exception as e:
            logger.warning(f"No se pudieron leer las credenciales guardadas: {e}")

    def _save_credentials(self):
        try:
            os.makedirs(os.path.dirname(self.creds_file), exist_ok=True)
            if self.auth_token:
                with open(self.creds_file, "w", encoding="utf-8") as f:
                    json.dump({"ws_id": self.ws_id, "location": self.location, "auth_token": self.auth_token}, f)
                try:
                    os.chmod(self.creds_file, 0o600)
                except Exception:
                    pass
            elif os.path.exists(self.creds_file):
                os.remove(self.creds_file)
        except Exception as e:
            logger.warning(f"No se pudieron guardar las credenciales: {e}")

    def _registry_headers(self) -> dict:
        return {"Authorization": f"Bearer {self.auth_token}"} if self.auth_token else {}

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
            resp = requests.put(url, json=payload, headers=self._registry_headers(),
                                verify=registry_tls.requests_verify(url), timeout=8)
            if resp.status_code in (200, 201):
                data = resp.json()
                self.auth_token = data.get("auth_token")
                self._save_credentials()
                logger.info(f"Registro exitoso en WM_Registry (HTTPS verificado). Token recibido para {self.ws_id}.")
                return True
            else:
                logger.error(f"Error en WM_Registry ({resp.status_code}): {resp.text}")
                return False
        except Exception as e:
            if isinstance(e, requests.exceptions.SSLError):
                logger.error(registry_tls.explain_ssl_error(url, e))
            else:
                logger.error(f"WM_Registry no responde ({url}): {type(e).__name__}. Se reintentará.")
            self._set_problem("WM_Registry no responde")
            return False

    def unregister_from_registry(self) -> bool:
        url = f"{self.registry_url}/api/registry/stations/{self.ws_id}"
        try:
            resp = requests.delete(url, headers=self._registry_headers(),
                                   verify=registry_tls.requests_verify(url), timeout=8)
            if resp.status_code == 200:
                self.auth_token = None
                self._save_credentials()
                self.sym_key = None
                self._close_central_socket()
                self.problem = "Estación dada de baja en WM_Registry"
                self.send_state_to_engine()
                logger.info(f"Estación {self.ws_id} dada de baja en WM_Registry.")
                return True
            logger.warning(f"Baja fallida ({resp.status_code}): {resp.text}")
            return False
        except Exception as e:
            if isinstance(e, requests.exceptions.SSLError):
                logger.error(registry_tls.explain_ssl_error(url, e))
            else:
                logger.error(f"Error al dar de baja en WM_Registry: {e}")
            return False

    def _set_problem(self, problem: str):
        if self.problem != problem:
            self.problem = problem
            self.send_state_to_engine()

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
        elif self.token_denied and self.auto_register:
            self.register_in_registry()   # si falla se prueba de nuevo con el token actual

        try:
            logger.info(f"Autenticando en WM_Central ({self.central_host}:{self.central_port})...")
            s = socket.create_connection((self.central_host, self.central_port), timeout=8)

            # 1. HELLO: recibir la clave pública RSA de la Central
            hello = protocol.recv_frame(s, send_ack=True, timeout=10.0)
            if not hello.startswith(f"HELLO{protocol.DELIMITER}"):
                logger.error(f"Handshake inesperado de Central (se esperaba HELLO): {hello[:40]}")
                s.close()
                return False
            central_pub_b64 = hello.split(protocol.DELIMITER, 1)[1].strip()
            fingerprint = crypto_utils.public_key_fingerprint(central_pub_b64)
            pinned = os.environ.get("CENTRAL_PUBKEY_SHA256", "").strip().lower().replace(":", "")
            if pinned and pinned != fingerprint:
                logger.error(f"Huella RSA de la Central NO coincide (posible MITM). Recibida {fingerprint}, esperada {pinned}.")
                s.close()
                return False
            if not pinned:
                logger.warning(f"Clave pública de la Central sin fijar (CENTRAL_PUBKEY_SHA256). Huella recibida: {fingerprint}")
            central_pub = crypto_utils.public_key_from_b64(central_pub_b64)

            # 2. Clave de sesión temporal cifrada con RSA-OAEP + credenciales cifradas con ella
            session_key = crypto_utils.generate_symmetric_key()
            enc_session = crypto_utils.rsa_encrypt_b64(central_pub, session_key.encode("utf-8"))
            enc_creds = crypto_utils.encrypt_json({"location": self.location, "auth_token": self.auth_token}, session_key)
            auth_payload = f"AUTH{protocol.DELIMITER}{self.ws_id}{protocol.DELIMITER}{enc_session}{protocol.DELIMITER}{enc_creds}"
            protocol.send_frame(s, auth_payload, wait_ack=True)

            # 3. AUTH_OK#ws_id#AES_sesion(sym_key)
            resp = protocol.recv_frame(s, send_ack=True, timeout=25.0)  # la Central consulta antes al Registry
            if resp.startswith("AUTH_OK"):
                parts = resp.split(protocol.DELIMITER)
                sym = crypto_utils.decrypt_text(parts[2].strip(), session_key, ttl=crypto_utils.MSG_TTL) if len(parts) >= 3 else None
                if not sym:
                    logger.error("No se pudo descifrar la clave simétrica recibida de la Central.")
                    s.close()
                    return False
                with self.central_lock:
                    self.sym_key = sym
                    self.central_sock = s
                    self.last_ping = time.monotonic()
                self.problem = None
                self.token_denied = False
                self.fault_sent = False
                logger.info(f"Autenticación exitosa en WM_Central. Clave simétrica asignada para {self.ws_id}.")
                self.send_state_to_engine()
                self._report_fault()   # la Central debe saber si la estación ya estaba averiada
                return True
            else:
                logger.error(f"Autenticación denegada por Central: {resp}")
                s.close()
                # El token se conserva: hace falta para renovarlo en el Registry, y puede seguir
                # siendo válido si la Central no pudo comprobarlo (Registry caído).
                self.token_denied = True
                self.sym_key = None
                self.retry_at = time.monotonic() + AUTH_RETRY_DENIED_S
                self._set_problem("Autenticación denegada por WM_Central")
                return False
        except Exception as e:
            logger.warning(f"Imposible conectar con WM_Central ({type(e).__name__}: {e}). Se reintentará.")
            self._set_problem("Imposible conectar con WM_Central")
            return False

    def _drop_central(self, why):
        """Descarta la conexión con la Central (con central_lock tomado). El keepalive reconecta."""
        logger.warning(f"Conexión con WM_Central perdida ({why}). Se reintentará automáticamente.")
        if self.central_sock:
            try:
                self.central_sock.close()
            except Exception:
                pass
        self.central_sock = None
        self.sym_key = None
        self.problem = "Imposible conectar con WM_Central"

    def _wait_ack(self, sock):
        """Espera el ACK de una trama. Devuelve False si lo que llega es el aviso KEYS_REVOKED."""
        b = protocol.recv_exact(sock, 1, timeout=5.0)
        if b == protocol.ACK:
            return True
        if b == protocol.STX and protocol.recv_frame(sock, send_ack=False, timeout=2.0, stx_read=True) == "KEYS_REVOKED":
            return False
        raise ConnectionError("respuesta inesperada de la Central")

    def send_to_central(self, msg: str) -> bool:
        """Envía una trama cifrada. True si la Central confirma su recepción."""
        revoked = False
        with self.central_lock:
            sock = self.central_sock
            if not sock or not self.sym_key:
                return False
            try:
                enc = crypto_utils.encrypt_text(msg, self.sym_key)
                protocol.send_frame(sock, f"ENC{protocol.DELIMITER}{enc}", wait_ack=False, timeout=5.0)
                revoked = not self._wait_ack(sock)
                if not revoked and msg == "PING":
                    revoked = protocol.recv_frame(sock, send_ack=False, timeout=5.0) == "KEYS_REVOKED"
                if not revoked:
                    return True
            except Exception as e:
                self._drop_central(e)
        if revoked:
            self._on_keys_revoked()
        else:
            self.send_state_to_engine()
        return False

    # =========================================================================
    # COMUNICACIÓN LOCAL CON ENGINE (WM_WS_E)
    # =========================================================================
    def send_state_to_engine(self):
        """
        Informa al Engine: KEY#clave si hay sesión con la Central, KEY_REVOKED si se revocaron las
        claves, o NO_CENTRAL#motivo si no hay conexión (el riego en curso continúa hasta terminar).
        """
        if self.sym_key:
            msg = f"KEY{protocol.DELIMITER}{self.sym_key}"
        elif self.keys_revoked:
            msg = "KEY_REVOKED"
        else:
            msg = f"NO_CENTRAL{protocol.DELIMITER}{self.problem or 'Imposible conectar con WM_Central'}"
        with self.engine_lock:
            if self.engine_sock:
                try:
                    protocol.send_frame(self.engine_sock, msg, wait_ack=False, timeout=2.0)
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
                self.engine_lost_at = None
                self.send_state_to_engine()
                try:
                    self.monitor_engine_loop(sock)
                finally:
                    self.engine_lost_at = time.monotonic()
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
                        self.handle_fault("TIMEOUT_NO_RESP", "ENGINE_DOWN")
                        break   # soltar la conexión muerta para aceptar la del Engine recuperado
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
                            self.is_fault = False
                            if self.fault_sent:
                                self.resolved_pending = True
                        if self.resolved_pending and self.send_to_central(f"RESOLVED{protocol.DELIMITER}{self.ws_id}"):
                            self.resolved_pending = False
                            self.fault_sent = False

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

    def handle_fault(self, reason: str, fault_type: str = "LEAK"):
        if not self.is_fault:
            self.is_fault = True
            self.fault_type = fault_type
            self.fault_sent = False
            self.resolved_pending = False
            logger.error(f"ALERTA CRÍTICA: Avería/Fuga detectada en {self.ws_id} ({reason})")
            self._report_fault()

    def _report_fault(self):
        """Comunica la avería. Si no hay Central, el keepalive lo repite al reconectar."""
        if self.is_fault and not self.fault_sent:
            self.fault_sent = self.send_to_central(
                f"FAULT{protocol.DELIMITER}{self.ws_id}{protocol.DELIMITER}{self.fault_type}")

    def _on_keys_revoked(self):
        logger.warning(f"WM_Central ha REVOCADO las claves de {self.ws_id}. Estación fuera de servicio. "
                       f"Usa la opción [3] del menú para re-autenticarte y obtener claves nuevas.")
        self.keys_revoked = True
        self._close_central_socket()
        self.sym_key = None
        self.send_state_to_engine()

    def central_keepalive_loop(self):
        while self.running:
            try:
                self._keepalive_step()
            except Exception as e:
                logger.error(f"Error inesperado en el keepalive: {e}")
            time.sleep(2)

    def _keepalive_step(self):
        # Engine caído (o que nunca llegó a conectar): la estación está averiada
        lost = self.engine_lost_at
        if lost is not None and time.monotonic() - lost > ENGINE_GRACE_S:
            self.handle_fault("ENGINE_DESCONECTADO", "ENGINE_DOWN")

        if not self.central_sock:
            if not self.keys_revoked and time.monotonic() >= self.retry_at:
                self.connect_and_auth_central()
        else:
            # Comprobar si la Central ha enviado algo (KEYS_REVOKED) o ha cerrado el socket
            revoked = False
            closed = False
            with self.central_lock:
                sock = self.central_sock
                if sock:
                    try:
                        r, _, _ = select.select([sock], [], [], 0.2)
                        if r:
                            frame = protocol.recv_frame(sock, send_ack=False, timeout=1.0)
                            if frame == "KEYS_REVOKED":
                                revoked = True
                            elif frame == "":
                                closed = True
                    except socket.timeout:
                        pass
                    except Exception:
                        closed = True
            if revoked:
                self._on_keys_revoked()
            elif closed:
                logger.warning("Conexión cerrada por WM_Central. Se reintentará la autenticación.")
                self._close_central_socket()
                self.sym_key = None
                self.problem = "Imposible conectar con WM_Central"
                self.send_state_to_engine()
            else:
                self._report_fault()
                if time.monotonic() - self.last_ping >= PING_INTERVAL_S:
                    self.last_ping = time.monotonic()
                    self.send_to_central("PING")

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
                    self.keys_revoked = False
                    self.retry_at = 0.0
                    if self.connect_and_auth_central():
                        print(f"  -> {self.ws_id} autenticada. Nueva clave simétrica recibida.")
                    else:
                        print("  -> Autenticación fallida (si el token fue revocado, usa [1] para registrarte de nuevo).")
                elif choice == "4":
                    print(f"\n[ESTADO {self.ws_id}]")
                    print(f"  * Registry URL : {self.registry_url}")
                    print(f"  * Token activo : {'SI' if self.auth_token else 'NO'}")
                    print(f"  * Clave sim.   : {'SI' if self.sym_key else 'NO'}")
                    print(f"  * Revocada     : {'SI (usa [3])' if self.keys_revoked else 'NO'}")
                    print(f"  * Central conn : {'SI' if self.central_sock else 'NO'}")
                    print(f"  * Engine conn  : {'SI' if self.engine_sock else 'NO'}\n")
            except Exception:
                break

    def run(self):
        # 1. Conectar/autenticar inicialmente (si AUTO_REGISTER=1)
        if self.auto_register:
            if not self.auth_token:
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
