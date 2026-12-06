# -*- coding: utf-8 -*-
"""
Módulo de Base de Datos SQLite - Práctica WaterManagement (Release 1 + Release 2)
Gestiona estaciones de riego (WS), credenciales de registro, claves simétricas,
datos meteorológicos, operarios (FO), historial de riegos y auditoría de seguridad.
"""

import sqlite3
import datetime
import os
import threading
from typing import List, Dict, Any, Optional

DB_FILE = os.environ.get(
    "WM_DB_PATH",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "water_management.db")
)
_lock = threading.Lock()


def get_connection(db_path: str = DB_FILE) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def _ensure_column(cursor: sqlite3.Cursor, table: str, column: str, definition: str):
    cursor.execute(f"PRAGMA table_info({table})")
    existing = {row[1] for row in cursor.fetchall()}
    if column not in existing:
        cursor.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")


def init_db(db_path: str = DB_FILE):
    """
    Inicializa las tablas SQLite, realiza migraciones seguras para Release 2
    y carga datos iniciales de parques y operarios.
    """
    with _lock:
        os.makedirs(os.path.dirname(os.path.abspath(db_path)), exist_ok=True)
        conn = get_connection(db_path)
        cursor = conn.cursor()

        # Tabla de Estaciones de Riego (WS)
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS watering_stations (
                id TEXT PRIMARY KEY,
                location TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'OFFLINE',
                flow REAL NOT NULL DEFAULT 0.0,
                accumulated_vol REAL NOT NULL DEFAULT 0.0,
                current_operator TEXT,
                last_seen TEXT,
                registered INTEGER NOT NULL DEFAULT 0,
                auth_token TEXT,
                sym_key TEXT,
                city TEXT NOT NULL DEFAULT 'Alicante',
                weather_temp REAL,
                weather_cond TEXT DEFAULT 'Clear',
                weather_alert INTEGER NOT NULL DEFAULT 0,
                pending_weather_stop INTEGER NOT NULL DEFAULT 0
            )
        ''')

        # Migraciones seguras si la BD ya existía de la Release 1
        _ensure_column(cursor, "watering_stations", "registered", "INTEGER NOT NULL DEFAULT 0")
        _ensure_column(cursor, "watering_stations", "auth_token", "TEXT")
        _ensure_column(cursor, "watering_stations", "sym_key", "TEXT")
        _ensure_column(cursor, "watering_stations", "city", "TEXT NOT NULL DEFAULT 'Alicante'")
        _ensure_column(cursor, "watering_stations", "weather_temp", "REAL")
        _ensure_column(cursor, "watering_stations", "weather_cond", "TEXT DEFAULT 'Clear'")
        _ensure_column(cursor, "watering_stations", "weather_alert", "INTEGER NOT NULL DEFAULT 0")
        _ensure_column(cursor, "watering_stations", "pending_weather_stop", "INTEGER NOT NULL DEFAULT 0")

        # Tabla de Operarios de Campo (FO)
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS operators (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL
            )
        ''')

        # Tabla de Historial y Logs de Riegos
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS watering_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ws_id TEXT NOT NULL,
                operator_id TEXT NOT NULL,
                start_time TEXT NOT NULL,
                end_time TEXT,
                duration_sec INTEGER DEFAULT 0,
                volume_liters REAL DEFAULT 0.0,
                status TEXT NOT NULL
            )
        ''')

        # Tabla de Auditoría de Seguridad y Operaciones (Release 2)
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS audit_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT NOT NULL,
                actor TEXT NOT NULL,
                source_ip TEXT NOT NULL DEFAULT '-',
                action TEXT NOT NULL,
                details TEXT NOT NULL
            )
        ''')

        # Cargar datos iniciales si no existen
        cursor.execute("SELECT COUNT(*) FROM watering_stations")
        if cursor.fetchone()[0] == 0:
            initial_stations = [
                ("WS-01", "Parque de Canalejas",          "OFFLINE", "Alicante"),
                ("WS-02", "Jardines del Palmeral",         "OFFLINE", "Alicante"),
                ("WS-03", "Parque La Marjal",              "OFFLINE", "Alicante"),
                ("WS-04", "Parque Central",                "OFFLINE", "Madrid"),
                ("WS-05", "Explanada de España",           "OFFLINE", "Alicante"),
                ("WS-06", "Parque El Cabo de las Huertas", "OFFLINE", "Valencia"),
                ("WS-07", "Jardines de la Diputación",     "OFFLINE", "Valencia"),
                ("WS-08", "Parque Lo Morant",              "OFFLINE", "Elche"),
                ("WS-09", "Parque Vistahermosa",           "OFFLINE", "Alicante"),
                ("WS-10", "Jardines de Benacantil",        "OFFLINE", "Alicante"),
                ("WS-11", "Parque de las Naciones",        "OFFLINE", "Torrevieja"),
                ("WS-12", "Jardines del Mercado Central",  "OFFLINE", "Valencia"),
                ("WS-13", "Parque de Séneca",              "OFFLINE", "Alicante"),
                ("WS-14", "Jardines de la Albufereta",     "OFFLINE", "Alicante"),
                ("WS-15", "Parque Municipal de Babel",     "OFFLINE", "Alicante"),
            ]
            cursor.executemany(
                "INSERT INTO watering_stations (id, location, status, city) VALUES (?, ?, ?, ?)",
                initial_stations
            )

        cursor.execute("SELECT COUNT(*) FROM operators")
        if cursor.fetchone()[0] == 0:
            initial_operators = [
                ("FO-01", "Carlos Gómez - Jardinería Zona Centro"),
                ("FO-02", "Ana Martínez - Mantenimiento Parques Sur"),
                ("FO-03", "Luis Navarro - Supervisor Playas y Jardines"),
                ("FO-04", "María Ruiz - Mantenimiento Parques Norte"),
                ("FO-05", "Pedro Sánchez - Zona Litoral y Playas"),
                ("FO-06", "Elena Torres - Supervisora Zona Este"),
                ("FO-07", "Javier López - Técnico de Riegos Zona Oeste"),
            ]
            cursor.executemany(
                "INSERT INTO operators (id, name) VALUES (?, ?)",
                initial_operators
            )

        conn.commit()
        conn.close()


def reset_stations_to_offline(db_path: str = DB_FILE):
    with _lock:
        conn = get_connection(db_path)
        cursor = conn.cursor()
        cursor.execute('''
            UPDATE watering_stations
            SET status = 'OFFLINE', flow = 0.0, accumulated_vol = 0.0,
                current_operator = NULL, pending_weather_stop = 0
        ''')
        conn.commit()
        conn.close()


def get_all_stations(db_path: str = DB_FILE) -> List[Dict[str, Any]]:
    with _lock:
        conn = get_connection(db_path)
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM watering_stations ORDER BY id")
        rows = [dict(r) for r in cursor.fetchall()]
        conn.close()
        return rows


def get_station(ws_id: str, db_path: str = DB_FILE) -> Optional[Dict[str, Any]]:
    with _lock:
        conn = get_connection(db_path)
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM watering_stations WHERE id = ?", (ws_id,))
        row = cursor.fetchone()
        conn.close()
        return dict(row) if row else None


def register_station_registry(ws_id: str, location: str, auth_token: str, city: Optional[str] = None, db_path: str = DB_FILE):
    """Registra o actualiza una estación en WM_Registry asignándole un token de autenticación."""
    with _lock:
        conn = get_connection(db_path)
        cursor = conn.cursor()
        target_city = city or "Alicante"
        cursor.execute('''
            INSERT INTO watering_stations (id, location, status, registered, auth_token, city)
            VALUES (?, ?, 'OFFLINE', 1, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
                location = excluded.location,
                registered = 1,
                auth_token = excluded.auth_token,
                city = COALESCE(?, watering_stations.city)
        ''', (ws_id, location, auth_token, target_city, city))
        conn.commit()
        conn.close()


def unregister_station_registry(ws_id: str, db_path: str = DB_FILE) -> bool:
    """Da de baja una estación en WM_Registry eliminando sus credenciales y clave simétrica."""
    with _lock:
        conn = get_connection(db_path)
        cursor = conn.cursor()
        cursor.execute("SELECT id FROM watering_stations WHERE id = ?", (ws_id,))
        if not cursor.fetchone():
            conn.close()
            return False
        cursor.execute('''
            UPDATE watering_stations
            SET registered = 0, auth_token = NULL, sym_key = NULL, status = 'OFFLINE',
                flow = 0.0, current_operator = NULL
            WHERE id = ?
        ''', (ws_id,))
        conn.commit()
        conn.close()
        return True


def set_station_sym_key(ws_id: str, sym_key: Optional[str], db_path: str = DB_FILE):
    """Guarda o revoca la clave simétrica única de una estación."""
    with _lock:
        conn = get_connection(db_path)
        cursor = conn.cursor()
        cursor.execute("UPDATE watering_stations SET sym_key = ? WHERE id = ?", (sym_key, ws_id))
        conn.commit()
        conn.close()


def revoke_station_keys(ws_id: str, db_path: str = DB_FILE) -> bool:
    """
    Revoca/restaura las claves de una WS ante una vulnerabilidad:
    borra sym_key y auth_token y la pasa a OUT_OF_SERVICE.
    """
    with _lock:
        conn = get_connection(db_path)
        cursor = conn.cursor()
        cursor.execute("SELECT id FROM watering_stations WHERE id = ?", (ws_id,))
        if not cursor.fetchone():
            conn.close()
            return False
        cursor.execute('''
            UPDATE watering_stations
            SET sym_key = NULL, auth_token = NULL, status = 'OUT_OF_SERVICE',
                flow = 0.0, current_operator = NULL
            WHERE id = ?
        ''', (ws_id,))
        conn.commit()
        conn.close()
        return True


def update_station_status(ws_id: str, status: str, db_path: str = DB_FILE):
    with _lock:
        conn = get_connection(db_path)
        cursor = conn.cursor()
        now = datetime.datetime.now().isoformat()
        if status in ('AVAILABLE', 'OFFLINE', 'LEAK', 'OUT_OF_SERVICE'):
            cursor.execute('''
                UPDATE watering_stations
                SET status = ?, flow = 0.0, current_operator = NULL, last_seen = ?
                WHERE id = ?
            ''', (status, now, ws_id))
        else:
            cursor.execute('''
                UPDATE watering_stations
                SET status = ?, last_seen = ?
                WHERE id = ?
            ''', (status, now, ws_id))
        conn.commit()
        conn.close()


def update_station_telemetry(ws_id: str, flow: float, accumulated_vol: float, operator_id: Optional[str] = None, db_path: str = DB_FILE):
    with _lock:
        conn = get_connection(db_path)
        cursor = conn.cursor()
        now = datetime.datetime.now().isoformat()
        if operator_id:
            cursor.execute('''
                UPDATE watering_stations
                SET flow = ?, accumulated_vol = ?, current_operator = ?, last_seen = ?
                WHERE id = ?
            ''', (flow, accumulated_vol, operator_id, now, ws_id))
        else:
            cursor.execute('''
                UPDATE watering_stations
                SET flow = ?, accumulated_vol = ?, last_seen = ?
                WHERE id = ?
            ''', (flow, accumulated_vol, now, ws_id))
        conn.commit()
        conn.close()


def update_station_weather(ws_id: str, city: str, temp_c: Optional[float], condition: str, alert: bool, pending_stop: Optional[bool] = None, db_path: str = DB_FILE):
    with _lock:
        conn = get_connection(db_path)
        cursor = conn.cursor()
        if pending_stop is not None:
            cursor.execute('''
                UPDATE watering_stations
                SET city = ?, weather_temp = ?, weather_cond = ?, weather_alert = ?, pending_weather_stop = ?
                WHERE id = ?
            ''', (city, temp_c, condition, 1 if alert else 0, 1 if pending_stop else 0, ws_id))
        else:
            cursor.execute('''
                UPDATE watering_stations
                SET city = ?, weather_temp = ?, weather_cond = ?, weather_alert = ?
                WHERE id = ?
            ''', (city, temp_c, condition, 1 if alert else 0, ws_id))
        conn.commit()
        conn.close()


def set_pending_weather_stop(ws_id: str, pending: bool, db_path: str = DB_FILE):
    with _lock:
        conn = get_connection(db_path)
        cursor = conn.cursor()
        cursor.execute(
            "UPDATE watering_stations SET pending_weather_stop = ? WHERE id = ?",
            (1 if pending else 0, ws_id)
        )
        conn.commit()
        conn.close()


def update_station_city(ws_id: str, city: str, db_path: str = DB_FILE) -> bool:
    with _lock:
        conn = get_connection(db_path)
        cursor = conn.cursor()
        cursor.execute("UPDATE watering_stations SET city = ? WHERE id = ?", (city, ws_id))
        changed = cursor.rowcount > 0
        conn.commit()
        conn.close()
        return changed


def get_all_operators(db_path: str = DB_FILE) -> List[Dict[str, Any]]:
    with _lock:
        conn = get_connection(db_path)
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM operators ORDER BY id")
        rows = [dict(r) for r in cursor.fetchall()]
        conn.close()
        return rows


def get_operator(operator_id: str, db_path: str = DB_FILE) -> Optional[Dict[str, Any]]:
    with _lock:
        conn = get_connection(db_path)
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM operators WHERE id = ?", (operator_id,))
        row = cursor.fetchone()
        conn.close()
        return dict(row) if row else None


def log_watering_event(ws_id: str, operator_id: str, start_time: str, end_time: str, duration_sec: int, volume_liters: float, status: str, db_path: str = DB_FILE):
    with _lock:
        conn = get_connection(db_path)
        cursor = conn.cursor()
        cursor.execute('''
            INSERT INTO watering_logs (ws_id, operator_id, start_time, end_time, duration_sec, volume_liters, status)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        ''', (ws_id, operator_id, start_time, end_time, duration_sec, volume_liters, status))
        conn.commit()
        conn.close()


def get_recent_logs(limit: int = 20, db_path: str = DB_FILE) -> List[Dict[str, Any]]:
    with _lock:
        conn = get_connection(db_path)
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM watering_logs ORDER BY id DESC LIMIT ?", (limit,))
        rows = [dict(r) for r in cursor.fetchall()]
        conn.close()
        return rows


def add_audit_log(actor: str, source_ip: str, action: str, details: str, db_path: str = DB_FILE):
    """Registra un evento estructurado de seguridad u operación en la tabla audit_logs."""
    with _lock:
        conn = get_connection(db_path)
        cursor = conn.cursor()
        ts = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        cursor.execute('''
            INSERT INTO audit_logs (timestamp, actor, source_ip, action, details)
            VALUES (?, ?, ?, ?, ?)
        ''', (ts, actor, source_ip or "-", action, details))
        conn.commit()
        conn.close()


def get_audit_logs(limit: int = 50, db_path: str = DB_FILE) -> List[Dict[str, Any]]:
    with _lock:
        conn = get_connection(db_path)
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM audit_logs ORDER BY id DESC LIMIT ?", (limit,))
        rows = [dict(r) for r in cursor.fetchall()]
        conn.close()
        return rows
