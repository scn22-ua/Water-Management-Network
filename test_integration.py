# -*- coding: utf-8 -*-
"""
Script de Pruebas de Integración y Sockets (Release 2)
Verifica: handshake híbrido RSA-OAEP + AES-256-GCM, que ni el token ni la clave
simétrica viajan en claro, rechazo de AUTH en claro y de tokens falsos, tramas
cifradas FAULT/RESOLVED, anti-repetición (TTL) y paso a OFFLINE al desconectar.

Usa una base de datos y un log de auditoría temporales: no toca los datos reales.
    python test_integration.py
"""

import os
import sys
import time
import socket
import tempfile
import threading

_tmp = tempfile.mkdtemp(prefix="wm_test_")
os.environ["WM_DB_PATH"] = os.path.join(_tmp, "test.db")
os.environ["WM_AUDIT_FILE"] = os.path.join(_tmp, "audit.jsonl")
os.environ["CERT_DIR"] = _tmp
os.environ.pop("REGISTRY_URL", None)

import database.db as db
import common.protocol as protocol
import common.crypto_utils as crypto_utils
from WM_Central import CentralSystem

if sys.platform.startswith('win'):
    try:
        sys.stdout.reconfigure(encoding='utf-8')
        sys.stderr.reconfigure(encoding='utf-8')
    except Exception:
        pass

WS_ID = "WS-01"
TOKEN = "token-de-prueba-123"


def handshake(port: int, token: str, captured: list):
    """Handshake híbrido como lo hace WM_WS_M. Devuelve (socket, respuesta, session_key)."""
    s = socket.create_connection(("127.0.0.1", port))
    hello = protocol.recv_frame(s, send_ack=True)
    assert hello.startswith("HELLO#"), f"Se esperaba HELLO, recibido {hello[:30]}"
    pub = crypto_utils.public_key_from_b64(hello.split("#", 1)[1])
    session_key = crypto_utils.generate_symmetric_key()
    frame = "AUTH#{}#{}#{}".format(
        WS_ID,
        crypto_utils.rsa_encrypt_b64(pub, session_key.encode()),
        crypto_utils.encrypt_json({"location": "Parque_Test", "auth_token": token}, session_key),
    )
    captured.append(frame)
    protocol.send_frame(s, frame, wait_ack=True)
    resp = protocol.recv_frame(s, send_ack=True)
    captured.append(resp)
    return s, resp, session_key


def send_enc(sock, key: str, msg: str):
    protocol.send_frame(sock, "ENC#" + crypto_utils.encrypt_text(msg, key), wait_ack=True)


def run_test():
    print("Iniciando prueba de integración de Sockets, cifrado y Central...")
    db.init_db()
    db.register_station_registry(WS_ID, "Parque_Test", TOKEN)
    db.reset_stations_to_offline()

    test_port = 9911
    central = CentralSystem(test_port, "dummy:9092", 3001)
    threading.Thread(target=central.start_socket_server, daemon=True).start()
    time.sleep(0.5)

    st = db.get_station(WS_ID)
    assert st["status"] == "OFFLINE", f"Esperado OFFLINE, obtenido {st['status']}"
    print("✅ Estaciones inician como OFFLINE.")

    # 1. AUTH antiguo en claro -> rechazado
    s = socket.create_connection(("127.0.0.1", test_port))
    protocol.recv_frame(s, send_ack=True)  # HELLO
    protocol.send_frame(s, f"AUTH#{WS_ID}#Parque_Test#{TOKEN}", wait_ack=True)
    resp = protocol.recv_frame(s, send_ack=True)
    assert resp.startswith("AUTH_FAIL"), resp
    s.close()
    print("✅ AUTH en claro rechazado.")

    # 2. Token falso -> rechazado
    s, resp, _ = handshake(test_port, "token-falso", [])
    assert resp.startswith("AUTH_FAIL"), resp
    s.close()
    print("✅ Token falso rechazado.")

    # 3. Handshake correcto
    captured = []
    client, resp, session_key = handshake(test_port, TOKEN, captured)
    assert resp.startswith("AUTH_OK#"), resp
    sym_key = crypto_utils.decrypt_text(resp.split("#")[2], session_key)
    time.sleep(0.2)
    st = db.get_station(WS_ID)
    assert sym_key and sym_key == st["sym_key"], "La clave simétrica recibida no coincide con la de la Central"
    wire = "\n".join(captured)
    assert TOKEN not in wire and sym_key not in wire, "Token o clave simétrica visibles en el socket"
    assert st["status"] == "AVAILABLE", f"Esperado AVAILABLE, obtenido {st['status']}"
    print("✅ Handshake RSA + AES correcto. Token y clave AES no viajan en claro. Estación AVAILABLE.")

    # 4. FAULT en claro -> ignorado
    protocol.send_frame(client, f"FAULT#{WS_ID}#LEAK", wait_ack=True)
    time.sleep(0.2)
    assert db.get_station(WS_ID)["status"] == "AVAILABLE"
    print("✅ Trama en claro tras autenticar ignorada.")

    # 5. FAULT cifrado -> LEAK
    send_enc(client, sym_key, f"FAULT#{WS_ID}#LEAK")
    time.sleep(0.2)
    assert db.get_station(WS_ID)["status"] == "LEAK"
    print("✅ FAULT cifrado procesado: estado LEAK.")

    # 6. Repetición de un RESOLVED antiguo (fuera del TTL) -> ignorado
    old = crypto_utils.encrypt_text_at(f"RESOLVED#{WS_ID}", sym_key, int(time.time()) - 3600)
    protocol.send_frame(client, "ENC#" + old, wait_ack=True)
    time.sleep(0.2)
    assert db.get_station(WS_ID)["status"] == "LEAK"
    print("✅ Mensaje repetido/antiguo rechazado (anti-replay).")

    # 7. RESOLVED cifrado -> AVAILABLE
    send_enc(client, sym_key, f"RESOLVED#{WS_ID}")
    time.sleep(0.2)
    assert db.get_station(WS_ID)["status"] == "AVAILABLE"
    print("✅ RESOLVED cifrado procesado: estado AVAILABLE.")

    # 8. Desconexión -> OFFLINE
    client.close()
    time.sleep(0.3)
    assert db.get_station(WS_ID)["status"] == "OFFLINE"
    print("✅ Desconexión: estación pasa a OFFLINE.")

    central.running = False
    print("\n🎉 TODAS LAS PRUEBAS DE SOCKETS Y CIFRADO HAN PASADO.\n")


if __name__ == '__main__':
    run_test()
