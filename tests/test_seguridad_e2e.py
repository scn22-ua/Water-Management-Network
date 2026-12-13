# -*- coding: utf-8 -*-
"""
Prueba E2E de seguridad de la Release 2 (no necesita Kafka).
Arranca WM_Registry (HTTPS) y WM_Central con BD separadas (como en Railway),
y comprueba registro, autenticacion, revocacion de claves y auditoria.

Uso (desde una COPIA del proyecto, porque crea reg.db/cen.db/logs/ws_creds):
    python tests/test_seguridad_e2e.py
"""
import os, sys, time, json, subprocess, socket, requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
os.chdir(ROOT)
sys.path.insert(0, ROOT)
PY = sys.executable
env_base = dict(os.environ, PYTHONUNBUFFERED="1")

reg_env = dict(env_base, WM_DB_PATH=os.path.join(ROOT, "reg.db"), WM_AUDIT_FILE=os.path.join(ROOT, "logs/reg_audit.jsonl"))
cen_env = dict(env_base, WM_DB_PATH=os.path.join(ROOT, "cen.db"), WM_AUDIT_FILE=os.path.join(ROOT, "logs/cen_audit.jsonl"),
               REGISTRY_URL="https://localhost:9200", CENTRAL_SSL="0", CENTRAL_API_KEY="")
procs = []
def start(args, env, log):
    p = subprocess.Popen([PY, "-u"] + args, env=env, stdout=open(log, "w"), stderr=subprocess.STDOUT, cwd=ROOT)
    procs.append(p); return p

def check(cond, msg):
    print(("PASS " if cond else "FAIL ") + msg)
    if not cond:
        global failures; failures += 1
failures = 0

try:
    start(["WM_Registry.py", "--port", "9200"], reg_env, "reg.log")
    start(["WM_Central.py", "9000", "127.0.0.1:1", "--web-port", "3000"], cen_env, "cen.log")
    time.sleep(4)
    CA = os.path.join(ROOT, "certs", "registry.crt")

    # 1. HTTPS verificado contra el cert autofirmado
    r = requests.get("https://localhost:9200/api/registry/health", verify=CA, timeout=5)
    check(r.status_code == 200, "Registry responde por HTTPS con certificado verificado")
    try:
        requests.get("https://localhost:9200/api/registry/health", timeout=5)  # CAs del sistema
        check(False, "Un cliente sin el cert autofirmado debe rechazar la conexión")
    except requests.exceptions.SSLError:
        check(True, "Sin el certificado del Registry la conexión TLS se rechaza (anti-MITM)")

    # 2. Monitor: registro + autenticación
    os.environ.update(cen_env); os.environ["WS_CREDS_DIR"] = os.path.join(ROOT, "ws_creds")
    os.environ.pop("WM_DB_PATH")
    from WM_WS_M import WateringStationMonitor
    import threading
    m = WateringStationMonitor(9101, ("127.0.0.1", 9000), "WS-01", "https://localhost:9200")
    check(m.register_in_registry(), "WS-01 se registra en WM_Registry")
    tok = m.auth_token
    check(os.path.exists(m.creds_file), "Token persistido en ws_creds/WS-01.json")

    # token en BD del Registry hasheado
    import sqlite3
    row = sqlite3.connect("reg.db").execute("SELECT auth_token FROM watering_stations WHERE id='WS-01'").fetchone()
    check(row and row[0] != tok and len(row[0]) == 64, "El token se guarda en BD como hash SHA-256, no en claro")

    # 3. Otro cliente no puede robar la identidad
    r = requests.put("https://localhost:9200/api/registry/stations/WS-01", json={"location": "x"}, verify=CA, timeout=5)
    check(r.status_code == 409, f"Re-registro de WS-01 sin token -> 409 ({r.status_code})")
    r = requests.delete("https://localhost:9200/api/registry/stations/WS-01", verify=CA, timeout=5)
    check(r.status_code == 403, f"Baja de WS-01 sin token -> 403 ({r.status_code})")

    # 4. Autenticación en Central (valida contra Registry, BD separadas)
    check(m.connect_and_auth_central(), "WS-01 se autentica en Central y recibe clave simétrica")
    k1 = m.sym_key
    t = threading.Thread(target=m.central_keepalive_loop, daemon=True); t.start()
    time.sleep(1)
    st = requests.get("http://localhost:3000/api/central/stations/WS-01", timeout=5).json()
    check(st.get("status") == "AVAILABLE" and st.get("has_sym_key"), f"Central muestra WS-01 DISPONIBLE con clave ({st.get('status')})")

    # 5. Estación no registrada -> denegada
    m2 = WateringStationMonitor(9102, ("127.0.0.1", 9000), "WS-02", "https://localhost:9200")
    m2.auto_register = False; m2.auth_token = "inventado"
    check(not m2.connect_and_auth_central(), "WS-02 sin registro es denegada por Central")

    # 6. Revocación de claves
    r = requests.delete("http://localhost:3000/api/central/stations/WS-01/keys", timeout=5)
    check(r.status_code == 200, "Central revoca las claves de WS-01")
    time.sleep(5)
    check(m.keys_revoked and m.sym_key is None and m.central_sock is None, "Monitor recibe KEYS_REVOKED y queda sin clave")
    st = requests.get("http://localhost:3000/api/central/stations/WS-01", timeout=5).json()
    check(st.get("status") == "OUT_OF_SERVICE", f"WS-01 FUERA DE SERVICIO tras revocar ({st.get('status')})")
    time.sleep(4)
    check(m.central_sock is None, "El Monitor NO se re-autentica solo tras la revocación")

    # 7. Re-autenticación manual (opción [3] del menú)
    m.keys_revoked = False
    check(m.connect_and_auth_central() and m.sym_key and m.sym_key != k1, "Opción [3]: nueva autenticación con clave simétrica NUEVA")

    # 8. Baja en Registry -> Central deniega
    m._close_central_socket()
    check(m.unregister_from_registry(), "WS-01 se da de baja con su token")
    m.auth_token = tok
    m.auto_register = False
    check(not m.connect_and_auth_central(), "Tras la baja, Central deniega el token antiguo")

    # 9. Auditoría estructurada
    lines = [json.loads(l) for l in open("logs/cen_audit.jsonl", encoding="utf-8")]
    acts = {l["action"] for l in lines}
    need = {"AUTH_SUCCESS", "AUTH_FAILED", "KEYS_REVOKED", "WS_STATUS_CHANGE"}
    check(need <= acts, f"Auditoría JSON con {sorted(need)} (hay {sorted(acts)})")
    check(all({"timestamp", "actor", "source_ip", "action", "details", "category", "severity"} <= set(l) for l in lines),
          "Cada evento tiene fecha, quién, IP, acción, categoría, severidad y detalle")
    audit = requests.get("http://localhost:3000/api/central/audit?limit=5", timeout=5).json()["audit_logs"]
    check(audit and "category" in audit[0], "API_Central /audit devuelve los campos nuevos")
finally:
    for p in procs:
        p.terminate()
print("FAILURES:", failures)
