#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
SolarDash v2 — BMS JK + Invertor SUMRY pe Raspberry Pi 3B+
FIX-URI:
  - USB1 = JK BMS (RS485), USB0 = SUMRY Invertor (RS232)  ← confirmat citire_BMS.txt
  - Protocol JK BMS dual: JK v19 READALL + Modbus 01 10 16 20 00 01 02 00 00 d6 f1
    Tensiuni celule Modbus: Little-Endian uint16 /1000 = V (offset 6, 16 celule)
  - Protocol SUMRY/Voltronic: CRC-CCITT corectat + timeout mai lung la citire
  - Header simplificat: fără statusuri dispozitive (mutate în pagina Setări)
  - Adăugat API connect/disconnect pentru ambele dispozitive
  - Adăugat conexiune Bluetooth LE pentru JK BMS (alternativă la RS485,
    aceleași date/comenzi — necesită: pip install bleak --break-system-packages)
"""

import os
import json
import time
import logging
import threading
import asyncio
import queue as _queue_mod

# Coadă pentru comenzi trimise la invertor din API (evită conflictul de port cu poll thread)
_inv_cmd_queue  = _queue_mod.Queue()   # item: {"cmd": str, "event": Event, "result": dict}
import struct
import serial
import sqlite3
from datetime import datetime, timedelta
from collections import deque
from flask import Flask, jsonify, request, Response

# ─────────────────────────────────────────────────────────────
# Logging
# ─────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("SolarDash")

app = Flask(__name__)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(BASE_DIR, "data", "solardash.db")
os.makedirs(os.path.join(BASE_DIR, "data"), exist_ok=True)

# ─────────────────────────────────────────────────────────────
# Configurare porturi seriale
# IMPORTANT: USB0 = JK BMS, USB1 = SUMRY Invertor
# ─────────────────────────────────────────────────────────────
BMS_PORT      = "/dev/ttyUSB0"   # RS485 → JK BMS (confirmat prin test fizic)
INVERTER_PORT = "/dev/ttyUSB1"   # RS232 → SUMRY Invertor (confirmat prin test fizic)

BMS_BAUDRATE      = 115200
INVERTER_BAUDRATE = 2400

POLL_INTERVAL_BMS      = 2   # secunde
POLL_INTERVAL_INVERTER = 3   # secunde

# ─────────────────────────────────────────────────────────────
# Configurare WiFi provisioning (AP "solardash" ↔ client acasă)
# Necesită NetworkManager (nmcli) — implicit pe Raspberry Pi OS Bookworm+
# ─────────────────────────────────────────────────────────────
WIFI_IFACE       = "wlan0"
WIFI_AP_SSID     = "solardash"
WIFI_AP_CON_NAME = "SolarDash-AP"
WIFI_AP_IP       = "192.168.1.1"
WIFI_AP_CIDR     = "192.168.1.1/24"
_wifi_lock = threading.Lock()

# ─────────────────────────────────────────────────────────────
# State global
# ─────────────────────────────────────────────────────────────
_lock = threading.Lock()
_bms_serial_lock = threading.Lock()  # FIX: Lock pentru port serial BMS

bms_data      = {}
inverter_data = {}
_wx_cache     = {}  # Cache meteo Open-Meteo pentru automatizări
bms_connected      = False
inverter_connected = False
bms_error      = ""
inverter_error = ""

# Control pornire/oprire polling
bms_enabled      = True
inverter_enabled = True

# Históric în memorie (ultimele 1000 citiri)
bms_history      = deque(maxlen=1000)
inverter_history = deque(maxlen=1000)

# ─────────────────────────────────────────────────────────────
# BMS prin Bluetooth LE — alternativă la RS485
# Reutilizează integral protocolul JK (jk_build_readall_cmd,
# jk_parse_response, _bms_build_write_frame) — doar transportul fizic
# diferă. Multe module Bluetooth JK BMS expun o punte UART transparentă
# pe serviciul 0xFFE0 / caracteristica 0xFFE1 (notify + write). Dacă
# hardware-ul tău folosește alt UUID, se vor vedea în log (nivel DEBUG)
# toate serviciile/caracteristicile descoperite la conectare.
# ─────────────────────────────────────────────────────────────
BMS_BLE_SERVICE_UUID  = "0000ffe0-0000-1000-8000-00805f9b34fb"
BMS_BLE_CHAR_UUID     = "0000ffe1-0000-1000-8000-00805f9b34fb"
BMS_BLE_WRITE_RESPONSE = False   # unele module cer True — schimbă aici dacă scrierile eșuează

bms_transport    = "rs485"        # "rs485" sau "ble"
bms_ble_devices  = []             # ultimul rezultat de scanare
bms_ble_scanning = False
bms_ble_address  = None
bms_ble_name     = ""
bms_ble_status   = "disconnected" # disconnected|connecting|authenticating|connected|error
bms_ble_error    = ""
_bms_ble_cmd_queue = _queue_mod.Queue()   # {"action":.., "event":Event, "result":dict, ...}

# ─────────────────────────────────────────────────────────────
# SQLite – stocare date pentru grafice
# ─────────────────────────────────────────────────────────────
def init_db():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("""
        CREATE TABLE IF NOT EXISTS bms_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts REAL NOT NULL,
            soc REAL, voltage REAL, current REAL, power REAL,
            temp_cells REAL, temp_mos REAL, capacity_remain REAL,
            cycles INTEGER
        )
    """)
    c.execute("""
        CREATE TABLE IF NOT EXISTS inverter_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts REAL NOT NULL,
            grid_voltage REAL, grid_freq REAL,
            pv_voltage REAL, pv_current REAL, pv_power REAL,
            battery_voltage REAL, battery_current REAL,
            load_power REAL, load_pct REAL,
            inv_temp REAL, mode INTEGER
        )
    """)
    c.execute("""
        CREATE TABLE IF NOT EXISTS auto_rules (
            id INTEGER PRIMARY KEY,
            data TEXT NOT NULL
        )
    """)
    c.execute("""
        CREATE TABLE IF NOT EXISTS energy_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            date TEXT NOT NULL UNIQUE,
            inject_kwh REAL DEFAULT 0,
            import_kwh REAL DEFAULT 0,
            pv_kwh REAL DEFAULT 0,
            bat_charge_kwh REAL DEFAULT 0,
            bat_discharge_kwh REAL DEFAULT 0
        )
    """)
    # Migrare coloana bat_charge_kwh dacă nu există (upgrade DB vechi)
    try:
        c.execute("ALTER TABLE energy_log ADD COLUMN bat_charge_kwh REAL DEFAULT 0")
    except Exception:
        pass
    try:
        c.execute("ALTER TABLE energy_log ADD COLUMN bat_discharge_kwh REAL DEFAULT 0")
    except Exception:
        pass
    try:
        c.execute("ALTER TABLE energy_log ADD COLUMN load_kwh REAL DEFAULT 0")
    except Exception:
        pass
    # Tabel pentru totaluri pe viață nelimitată (injecție - import)
    c.execute("""
        CREATE TABLE IF NOT EXISTS energy_total (
            key TEXT PRIMARY KEY,
            value REAL DEFAULT 0
        )
    """)
    # Inițializare valori dacă nu există
    c.execute("INSERT OR IGNORE INTO energy_total (key, value) VALUES ('inject_kwh_total', 0)")
    c.execute("INSERT OR IGNORE INTO energy_total (key, value) VALUES ('import_kwh_total', 0)")
    c.execute("INSERT OR IGNORE INTO energy_total (key, value) VALUES ('bat_charge_kwh_total', 0)")
    c.execute("INSERT OR IGNORE INTO energy_total (key, value) VALUES ('bat_discharge_kwh_total', 0)")
    # Tabel setări (index A+, A-, preț kWh)
    c.execute("""
        CREATE TABLE IF NOT EXISTS settings (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL DEFAULT '0'
        )
    """)
    c.execute("INSERT OR IGNORE INTO settings (key, value) VALUES ('index_aplus', '0')")
    c.execute("INSERT OR IGNORE INTO settings (key, value) VALUES ('index_aminus', '0')")
    c.execute("INSERT OR IGNORE INTO settings (key, value) VALUES ('pret_kwh', '0.85')")
    c.execute("INSERT OR IGNORE INTO settings (key, value) VALUES ('billing_day', '1')")
    # Setări sistem solar (locație + panouri)
    c.execute("INSERT OR IGNORE INTO settings (key, value) VALUES ('pv_lat', '44.494')")
    c.execute("INSERT OR IGNORE INTO settings (key, value) VALUES ('pv_lon', '24.331')")
    c.execute("INSERT OR IGNORE INTO settings (key, value) VALUES ('pv_tilt', '30')")
    c.execute("INSERT OR IGNORE INTO settings (key, value) VALUES ('pv_azimuth', '180')")
    c.execute("INSERT OR IGNORE INTO settings (key, value) VALUES ('pv_kwp', '5.0')")
    c.execute("INSERT OR IGNORE INTO settings (key, value) VALUES ('pv_efficiency', '0.80')")
    c.execute("INSERT OR IGNORE INTO settings (key, value) VALUES ('pv_location_name', 'Curtișoara, Olt')")
    # Tabel contacte WhatsApp (CallMeBot)
    c.execute("""
        CREATE TABLE IF NOT EXISTS whatsapp_contacts (
            id   INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            phone TEXT NOT NULL,
            apikey TEXT NOT NULL DEFAULT '',
            enabled INTEGER NOT NULL DEFAULT 1
        )
    """)
    c.execute("CREATE INDEX IF NOT EXISTS idx_bms_ts ON bms_log(ts)")

    c.execute("CREATE INDEX IF NOT EXISTS idx_inv_ts ON inverter_log(ts)")
    conn.commit()
    conn.close()
    logger.info("DB inițializat: %s", DB_PATH)

def db_insert_bms(d):
    try:
        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        c.execute("""
            INSERT INTO bms_log (ts,soc,voltage,current,power,temp_cells,temp_mos,capacity_remain,cycles)
            VALUES (?,?,?,?,?,?,?,?,?)
        """, (
            time.time(),
            d.get("soc"), d.get("pack_voltage"), d.get("current"),
            d.get("power"), d.get("temp_avg"), d.get("temp_mos"),
            d.get("capacity_remain"), d.get("cycles")
        ))
        conn.commit()
        conn.close()
    except Exception as e:
        logger.warning("DB BMS insert error: %s", e)

def db_insert_inverter(d):
    try:
        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        c.execute("""
            INSERT INTO inverter_log
            (ts,grid_voltage,grid_freq,pv_voltage,pv_current,pv_power,
             battery_voltage,battery_current,load_power,load_pct,inv_temp,mode)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
        """, (
            time.time(),
            d.get("grid_voltage"), d.get("grid_freq"),
            d.get("pv_voltage"), d.get("pv_current"), d.get("pv_power"),
            d.get("battery_voltage"), d.get("battery_current"),
            d.get("load_power"), d.get("load_pct"),
            d.get("inv_temp"), d.get("mode")
        ))
        conn.commit()
        conn.close()
    except Exception as e:
        logger.warning("DB Invertor insert error: %s", e)

def db_query(table, hours=24):
    since = time.time() - hours * 3600
    try:
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = sqlite3.Row
        c = conn.cursor()
        c.execute(f"SELECT * FROM {table} WHERE ts >= ? ORDER BY ts ASC", (since,))
        rows = [dict(r) for r in c.fetchall()]
        conn.close()
        return rows
    except Exception as e:
        logger.warning("DB query error: %s", e)
        return []

# ─────────────────────────────────────────────────────────────
# Energy accumulator – injecție / import / PV zilnic
# ─────────────────────────────────────────────────────────────
_energy_last_ts = 0.0   # timestamp ultima acumulare

def db_energy_accumulate(inject_w: float, import_w: float, pv_w: float, dt_s: float,
                          bat_chg_w: float = 0.0, bat_dis_w: float = 0.0, load_w: float = 0.0):
    """Adaugă energia (Wh → kWh) pentru ziua curentă în energy_log. FIFO 730 zile."""
    if dt_s <= 0 or dt_s > 60:
        return
    date_str = datetime.now().strftime("%Y-%m-%d")
    kwh_inj     = inject_w  * dt_s / 3_600_000.0
    kwh_imp     = import_w  * dt_s / 3_600_000.0
    kwh_pv      = pv_w      * dt_s / 3_600_000.0
    kwh_bat_chg = bat_chg_w * dt_s / 3_600_000.0
    kwh_bat_dis = bat_dis_w * dt_s / 3_600_000.0
    kwh_load    = load_w    * dt_s / 3_600_000.0
    try:
        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        c.execute("""
            INSERT INTO energy_log (date, inject_kwh, import_kwh, pv_kwh, bat_charge_kwh, bat_discharge_kwh, load_kwh)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(date) DO UPDATE SET
                inject_kwh        = inject_kwh        + excluded.inject_kwh,
                import_kwh        = import_kwh        + excluded.import_kwh,
                pv_kwh            = pv_kwh            + excluded.pv_kwh,
                bat_charge_kwh    = bat_charge_kwh    + excluded.bat_charge_kwh,
                bat_discharge_kwh = bat_discharge_kwh + excluded.bat_discharge_kwh,
                load_kwh          = load_kwh          + excluded.load_kwh
        """, (date_str, kwh_inj, kwh_imp, kwh_pv, kwh_bat_chg, kwh_bat_dis, kwh_load))
        # FIFO: ștergem zilele mai vechi de 730 zile
        c.execute("DELETE FROM energy_log WHERE date < date('now', '-730 days')")
        conn.commit()
        conn.close()
    except Exception as e:
        logger.warning("DB energy accumulate error: %s", e)

def db_energy_query(days=30):
    """Returnează ultimele N zile din energy_log, ordonate crescător."""
    try:
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = sqlite3.Row
        c = conn.cursor()
        c.execute("""
            SELECT * FROM energy_log
            ORDER BY date DESC
            LIMIT ?
        """, (days,))
        rows = [dict(r) for r in c.fetchall()]
        conn.close()
        rows.reverse()
        return rows
    except Exception as e:
        logger.warning("DB energy query error: %s", e)
        return []

def db_energy_today():
    """Returnează rândul de azi sau dict gol."""
    date_str = datetime.now().strftime("%Y-%m-%d")
    try:
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = sqlite3.Row
        c = conn.cursor()
        c.execute("SELECT * FROM energy_log WHERE date = ?", (date_str,))
        row = c.fetchone()
        conn.close()
        if row:
            d = dict(row)
            d.setdefault("bat_charge_kwh", 0.0)
            d.setdefault("bat_discharge_kwh", 0.0)
            return d
        return {"date": date_str, "inject_kwh": 0.0, "import_kwh": 0.0, "pv_kwh": 0.0,
                "bat_charge_kwh": 0.0, "bat_discharge_kwh": 0.0}
    except Exception as e:
        logger.warning("DB energy today error: %s", e)
        return {"date": date_str, "inject_kwh": 0.0, "import_kwh": 0.0, "pv_kwh": 0.0,
                "bat_charge_kwh": 0.0, "bat_discharge_kwh": 0.0}

# ─────────────────────────────────────────────────────────────
# Settings (index A+, A-, preț kWh)
# ─────────────────────────────────────────────────────────────
def db_settings_get():
    """Returnează toate setările ca dict."""
    try:
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = sqlite3.Row
        c = conn.cursor()
        c.execute("SELECT key, value FROM settings")
        rows = {r["key"]: r["value"] for r in c.fetchall()}
        conn.close()
        return rows
    except Exception as e:
        logger.warning("DB settings get error: %s", e)
        return {"index_aplus": "0", "index_aminus": "0", "pret_kwh": "0.85"}

def db_settings_set(key, value):
    """Setează o valoare în settings."""
    try:
        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        c.execute("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)", (key, str(value)))
        conn.commit()
        conn.close()
    except Exception as e:
        logger.warning("DB settings set error: %s", e)

# ─────────────────────────────────────────────────────────────
# Energy total (pe viață nelimitată)
# ─────────────────────────────────────────────────────────────
def db_energy_total_get():
    """Returnează totalurile de viață.
    inject_kwh_total și import_kwh_total sunt ambele POZITIVE.
    net_kwh = inject - import (poate fi negativ dacă am importat mai mult).
    """
    try:
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = sqlite3.Row
        c = conn.cursor()
        c.execute("SELECT key, value FROM energy_total")
        rows = {r["key"]: r["value"] for r in c.fetchall()}
        conn.close()
        inj = float(rows.get("inject_kwh_total", 0))
        imp = abs(float(rows.get("import_kwh_total", 0)))  # abs() pentru compatibilitate DB vechi (valori negative)
        return {
            "inject_kwh_total":        inj,
            "import_kwh_total":        imp,
            "net_kwh_total":           round(inj - imp, 4),
            "bat_charge_kwh_total":    float(rows.get("bat_charge_kwh_total", 0)),
            "bat_discharge_kwh_total": float(rows.get("bat_discharge_kwh_total", 0)),
        }
    except Exception as e:
        logger.warning("DB energy_total get error: %s", e)
        return {"inject_kwh_total": 0.0, "import_kwh_total": 0.0, "net_kwh_total": 0.0,
                "bat_charge_kwh_total": 0.0, "bat_discharge_kwh_total": 0.0}

def db_energy_total_add(inject_kwh: float, import_kwh: float,
                         bat_chg_kwh: float = 0.0, bat_dis_kwh: float = 0.0):
    """Adaugă la totalul de viață nelimitată.
    inject_kwh_total  = suma kWh injectați în rețea (A-)
    import_kwh_total  = suma kWh importați din rețea (A+)
    Net = inject - import  (calculat la citire, nu stocat)
    """
    try:
        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        if inject_kwh > 0:
            c.execute("UPDATE energy_total SET value = value + ? WHERE key = 'inject_kwh_total'", (inject_kwh,))
        if import_kwh > 0:
            # Stocăm importul ca valoare POZITIVĂ; net-ul se calculează la citire (inject - import)
            c.execute("UPDATE energy_total SET value = value + ? WHERE key = 'import_kwh_total'", (import_kwh,))
        if bat_chg_kwh > 0:
            c.execute("UPDATE energy_total SET value = value + ? WHERE key = 'bat_charge_kwh_total'", (bat_chg_kwh,))
        if bat_dis_kwh > 0:
            c.execute("UPDATE energy_total SET value = value + ? WHERE key = 'bat_discharge_kwh_total'", (bat_dis_kwh,))
        conn.commit()
        conn.close()
    except Exception as e:
        logger.warning("DB energy_total add error: %s", e)

def energy_accumulator_thread():
    """Thread care rulează la fiecare 5s și acumulează energia zilnică."""
    global _energy_last_ts
    _energy_last_ts = time.time()
    while True:
        time.sleep(5)
        now = time.time()
        dt_s = now - _energy_last_ts
        _energy_last_ts = now
        try:
            with _lock:
                inv = dict(inverter_data)
                bms = dict(bms_data)
            if not inv:
                continue
            pv_w   = inv.get("pv_power_total") or inv.get("pv_power") or 0.0
            load_w = inv.get("load_power") or 0.0
            bat_v  = bms.get("pack_voltage") or inv.get("battery_voltage") or 48.0
            bat_a  = bms.get("current") or 0.0
            bat_chg_w = (bat_a * bat_v) if bat_a > 0.5 else 0.0
            bat_dis_w = (abs(bat_a) * bat_v) if bat_a < -0.5 else 0.0
            grid_v     = inv.get("grid_voltage") or 0.0
            grid_present = grid_v > 180
            mode_raw   = inv.get("mode_raw", "")
            is_bat_mode  = mode_raw == "B"
            # Aceeași formulă ca în JS updateTowerLive:
            # canInj = gridV > 180 && !isBat && pvPow > load + chgW + 100
            # injW   = canInj ? max(0, pvPow - load - chgW) : 0
            can_inject = grid_present and not is_bat_mode and pv_w > (load_w + bat_chg_w + 100)
            inject_w = max(0.0, pv_w - load_w - bat_chg_w) if can_inject else 0.0
            import_w = max(0.0, load_w + bat_chg_w - pv_w) if (grid_present and not is_bat_mode and not can_inject) else 0.0
            db_energy_accumulate(inject_w, import_w, pv_w, dt_s, bat_chg_w, bat_dis_w, load_w)
            # Acumulăm și în totalul pe viață
            kwh_inj     = inject_w    * dt_s / 3_600_000.0
            kwh_imp     = import_w    * dt_s / 3_600_000.0
            kwh_bat_chg = bat_chg_w   * dt_s / 3_600_000.0
            kwh_bat_dis = bat_dis_w   * dt_s / 3_600_000.0
            if kwh_inj > 0 or kwh_imp > 0 or kwh_bat_chg > 0 or kwh_bat_dis > 0:
                db_energy_total_add(kwh_inj, kwh_imp, kwh_bat_chg, kwh_bat_dis)
        except Exception as e:
            logger.warning("Energy accumulator error: %s", e)


# Structura frame conform protocolului oficial JK:
#   STX(2) + LENGTH(2) + TERMINAL(4) + CMD(1) + SOURCE(1) +
#   TRANSPORT(1) + DATA_ID(1) + RECORD_NO(4) + END(1) + CHECKSUM(2)
#
# CMD 0x06 = citire toate datele (READALL)
# SOURCE 0x03 = PC/GPS
# TRANSPORT 0x00 = request frame
# DATA_ID 0x00 = toate datele
# LENGTH = total bytes de la LENGTH până la CHECKSUM inclusiv
#         = 2+4+1+1+1+1+4+1+2 = 17 → 0x0011
#   dar conventia JK: LENGTH = (total_frame - 2) → total=19, LENGTH=0x0013

def jk_build_modbus_cmd() -> bytes:
    """
    Comandă Modbus RTU pentru citirea tensiunilor celulelor JK BMS.
    Conform citire_BMS.txt:
      01 10 16 20 00 01 02 00 00 d6 f1
      Slave=0x01, FC=0x10 (Write Multiple Registers),
      Addr=0x1620, Count=0x0001, ByteCount=0x02, Data=0x0000
      CRC LE: 0xd6 0xf1
    Această comandă declansează răspunsul cu tensiunile celulelor
    în format Little-Endian, /1000 = volți.
    """
    return bytes([0x01, 0x10, 0x16, 0x20, 0x00, 0x01, 0x02, 0x00, 0x00, 0xd6, 0xf1])


def jk_parse_modbus_cells(raw: bytes) -> dict:
    """
    Parsează răspunsul BMS JK (protocol propriu, magic 55 AA EB 90).
    Offseturi confirmate din analiza hex dump 308 bytes:
      off   6: tensiuni 16 celule x uint16 LE /1000 = V
      off  74: tensiune medie celulă uint16 LE /1000
      off  80: curenți balansare 16 celule x uint16 LE /1000 = A
      off 144: temperatură MOS uint16 LE *0.1 = °C
      off 150: tensiune pack uint16 LE /1000 = V
      off 154: capacitate rămasă uint32 LE /1000 = Ah
      off 158: curent int16 LE /1000 = A (negativ=descărcare)
      off 162: temperatură celule uint16 LE *0.1 = °C
      off 164: charge_switch (1 byte)
      off 165: discharge_switch (1 byte)
      off 176: cicluri uint16 LE
      off 178: capacitate nominală uint32 LE /1000 = Ah
      off 190: SOC (1 byte, %)
      off 256: temperatură2 uint16 LE *0.1 = °C
      off 258: balance_active (1 byte, 0=off, 1/2=on)
    """
    result = {}
    if len(raw) < 50:
        return result

    # Verifică magic header: 55 AA EB 90
    if len(raw) >= 4 and not (raw[0] == 0x55 and raw[1] == 0xAA and raw[2] == 0xEB and raw[3] == 0x90):
        logger.debug("BMS: magic header invalid: %s", raw[:4].hex())
        return result

    try:
        # ── Tensiuni celule (off 6, 16×uint16 LE /1000) ────────
        cells = []
        for i in range(16):
            if 6 + i*2 + 2 > len(raw):
                break
            v = struct.unpack_from('<H', raw, 6 + i*2)[0]
            if v > 500:   # >0.5V = celulă validă
                cells.append(round(v / 1000.0, 3))

        if cells:
            result["cells"]        = cells
            result["cell_count"]   = len(cells)
            result["cell_min"]     = round(min(cells), 3)
            result["cell_max"]     = round(max(cells), 3)
            result["cell_avg"]     = round(sum(cells) / len(cells), 3)
            result["cell_delta"]   = round(max(cells) - min(cells), 3)
            result["pack_voltage"] = round(sum(cells), 3)

        # ── Tensiune pack directă (off 150, uint16 LE /1000) ───
        if len(raw) >= 152:
            v_pack = struct.unpack_from('<H', raw, 150)[0]
            if v_pack > 1000:   # >1V plauzibil
                result["pack_voltage"] = round(v_pack / 1000.0, 3)

        # ── Curent (off 158, int32 LE /1000) ──────────────────
        # JK BMS 300A: curentul este int32 (4 bytes) pentru a suporta valori > 32A
        # Convenție JK offset-based: pozitiv = încărcare, negativ = descărcare
        if len(raw) >= 162:
            cur = struct.unpack_from('<i', raw, 158)[0]
            result["current"] = round(cur / 1000.0, 3)

        # ── Temperaturi (off 144, 162, 256 — uint16 LE *0.1) ───
        if len(raw) >= 146:
            t_mos = struct.unpack_from('<H', raw, 144)[0]
            if t_mos > 0:
                result["temp_mos"] = round(t_mos * 0.1, 1)

        if len(raw) >= 164:
            t1 = struct.unpack_from('<H', raw, 162)[0]
            if t1 > 0:
                result["temp1"] = round(t1 * 0.1, 1)

        if len(raw) >= 258:
            t2 = struct.unpack_from('<H', raw, 256)[0]
            if t2 > 0:
                result["temp2"] = round(t2 * 0.1, 1)

        # ── SOC (off 173, byte %) ────────────────────────────────
        # Confirmat: dump1=59% la 52.65V, dump2=74% la 53.18V — corelat cu LiFePO4 16s
        if len(raw) >= 174:
            soc = raw[173]
            if 0 <= soc <= 100:
                result["soc"] = soc

        # ── Capacitate rămasă (off 174, uint32 LE /1000) ────────
        # Confirmat: dump1=213Ah, dump2=265Ah din 360Ah nominal
        if len(raw) >= 178:
            cap_rem = struct.unpack_from('<I', raw, 174)[0]
            if 0 < cap_rem < 500000:  # sanity check <500Ah
                result["capacity_remain"] = round(cap_rem / 1000.0, 1)

        # ── Capacitate nominală (off 178, uint32 LE /1000) ──────
        if len(raw) >= 182:
            cap_nom = struct.unpack_from('<I', raw, 178)[0]
            result["capacity_nominal"] = round(cap_nom / 1000.0, 1)

        # ── Cicluri (off 176, uint16 LE) ────────────────────────
        if len(raw) >= 178:
            result["cycles"] = struct.unpack_from('<H', raw, 176)[0]

        # ── Switchuri MOS (off 164, 165) ────────────────────────
        if len(raw) >= 166:
            result["charge_switch"]    = bool(raw[164])
            result["discharge_switch"] = bool(raw[165])

        # ── Balansare (off 258) ──────────────────────────────────
        if len(raw) >= 259:
            result["balancing"] = 1 if raw[258] > 0 else 0
            result["balance_switch"] = True  # întotdeauna activ pe JK

        # ── Curenți balansare celule (off 80, 16×uint16 LE /1000) ─
        if len(raw) >= 112:
            bal_currents = []
            for i in range(16):
                bc = struct.unpack_from('<H', raw, 80 + i*2)[0]
                bal_currents.append(round(bc / 1000.0, 3))
            if any(v > 0 for v in bal_currents):
                result["balance_current"] = round(max(bal_currents), 3)

        # ── Calcule derivate ─────────────────────────────────────
        if "pack_voltage" in result and "current" in result:
            result["power"] = round(result["pack_voltage"] * result["current"], 1)

        temps = [result.get("temp1"), result.get("temp2")]
        temps = [t for t in temps if t is not None]
        if temps:
            result["temp_avg"] = round(sum(temps) / len(temps), 1)
            result["temp_max"] = max(temps)

        result["timestamp"] = datetime.now().isoformat()

        logger.debug("BMS OK: %d celule, %.3fV, %.3fA, SOC=%s%%, T1=%.1f°C, Tmos=%.1f°C",
                     len(cells),
                     result.get("pack_voltage", 0),
                     result.get("current", 0),
                     result.get("soc", "?"),
                     result.get("temp1", 0),
                     result.get("temp_mos", 0))

    except Exception as e:
        logger.warning("JK parse error: %s", e)
    return result



def jk_checksum(data: bytes) -> int:
    """Sumă simplă pe 16 biți conform protocolului JK."""
    return sum(data) & 0xFFFF

def jk_build_readall_cmd() -> bytes:
    """
    Construieste comanda READALL pentru JK BMS v19.
    Metodă verificată (Solar Assistant compatible):
      4E 57          STX
      00 13          LENGTH (total_frame - 2 = 17 = 0x11, dar JK numără și checksum → 0x13)
      00 00 00 00    TERMINAL (broadcast)
      06             CMD = Read All
      03             SOURCE = PC/GPS
      00             TRANSPORT = Request
      00             DATA_ID = 0x00 (all data)
      00 00 00 00    RECORD_NO
      68             END marker
      CS_HI CS_LO   CHECKSUM (suma tuturor bytes inclusiv END, exclusiv checksum)
    Total: 19 bytes
    """
    frame = bytearray([
        0x4E, 0x57,              # STX
        0x00, 0x13,              # LENGTH = 0x13 = 19 (frame size incl. checksum, excl. STX)
        0x00, 0x00, 0x00, 0x00,  # TERMINAL (broadcast)
        0x06,                    # CMD: Read All
        0x03,                    # SOURCE: PC
        0x00,                    # TRANSPORT: Request
        0x00,                    # DATA_ID: 0x00 = all
        0x00, 0x00, 0x00, 0x00,  # RECORD_NO
        0x68,                    # END
        0x00, 0x00,              # CHECKSUM placeholder
    ])
    cs = jk_checksum(frame[:-2])
    frame[-2] = (cs >> 8) & 0xFF
    frame[-1] = cs & 0xFF
    return bytes(frame)

def jk_build_readall_cmd_v2() -> bytes:
    """
    Variantă alternativă LENGTH=0x11 — unele firmware JK acceptă această formă.
    Solar Assistant trimite ambele și folosește primul răspuns valid.
    """
    frame = bytearray([
        0x4E, 0x57,
        0x00, 0x11,              # LENGTH = 0x11 = 17 (fara checksum)
        0x00, 0x00, 0x00, 0x00,
        0x06, 0x03, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00,
        0x68, 0x00, 0x00,
    ])
    cs = jk_checksum(frame[:-2])
    frame[-2] = (cs >> 8) & 0xFF
    frame[-1] = cs & 0xFF
    return bytes(frame)

def jk_build_modbus_fallback_cmd() -> bytes:
    """
    Comandă Modbus alternativă (funcție 0x10, scriere la registrul 0x1620) —
    folosită ca fallback când răspunsul la READALL nativ (4E57) nu conține
    celule valide. Identică cu cea trimisă de bms_poll_thread() pe RS485.
    Răspunsul așteptat începe cu magic 55 AA EB 90 și e parsat offset-based
    de jk_parse_modbus_cells().
    """
    return bytes([0x01, 0x10, 0x16, 0x20, 0x00, 0x01, 0x02, 0x00, 0x00, 0xd6, 0xf1])


def jk_parse_response(raw: bytes) -> dict:
    """
    Parsează răspunsul complet JK BMS v19.
    Răspunsul JK folosește aceeași structură de frame cu tag-value pairs
    în zona de date, fiecare câmp precedat de un tag byte.
    """
    result = {}
    if len(raw) < 20:
        return None

    # Caută frame start 0x4E 0x57
    start = -1
    for i in range(len(raw) - 1):
        if raw[i] == 0x4E and raw[i+1] == 0x57:
            start = i
            break
    if start == -1:
        logger.debug("JK: frame start 0x4E57 negăsit în %d bytes", len(raw))
        return None

    frame = raw[start:]
    if len(frame) < 20:
        return None

    try:
        # Header: STX(2) + LENGTH(2) + TERMINAL(4) + CMD(1) + SOURCE(1) + TRANSPORT(1)
        # Datele încep la offset 11
        pos = 11
        cells = []

        while pos < len(frame) - 4:
            tag = frame[pos]
            pos += 1

            if tag == 0x79:  # Cell voltages
                n_bytes = frame[pos]
                pos += 1
                n_cells = n_bytes // 3  # fiecare celulă: 1 byte index + 2 bytes tensiune
                for i in range(n_cells):
                    if pos + 3 > len(frame):
                        break
                    # byte 0 = cell index, bytes 1-2 = voltage in mV
                    _idx = frame[pos]
                    v = struct.unpack_from(">H", frame, pos + 1)[0] / 1000.0
                    cells.append(round(v, 3))
                    pos += 3
                result["cells"] = cells
                result["cell_count"] = len(cells)
                if cells:
                    result["cell_min"]   = round(min(cells), 3)
                    result["cell_max"]   = round(max(cells), 3)
                    result["cell_avg"]   = round(sum(cells) / len(cells), 3)
                    result["cell_delta"] = round(max(cells) - min(cells), 3)
                    result["pack_voltage"] = round(sum(cells), 3)

            elif tag == 0x80:  # Temp MOS tube (Power tube temperature)
                raw_t = struct.unpack_from(">H", frame, pos)[0]
                result["temp_mos"] = (raw_t - 2731) / 10.0
                pos += 2

            elif tag == 0x81:  # Temp battery box
                raw_t = struct.unpack_from(">H", frame, pos)[0]
                result["temp1"] = (raw_t - 2731) / 10.0
                pos += 2

            elif tag == 0x82:  # Temp battery cells
                raw_t = struct.unpack_from(">H", frame, pos)[0]
                result["temp2"] = (raw_t - 2731) / 10.0
                pos += 2

            elif tag == 0x83:  # Total battery voltage (10mV resolution)
                raw_v = struct.unpack_from(">H", frame, pos)[0]
                result["pack_voltage"] = round(raw_v * 0.01, 2)
                pos += 2

            elif tag == 0x84:  # Current (protocol v2.0+: highest bit = direction)
                raw_cur = struct.unpack_from(">H", frame, pos)[0]
                # Bit 15: 0=discharge, 1=charge (protocol C0 v0x01)
                # Rezoluție: 100mA per LSB → împărțim la 10 pentru a obține Amperi
                # (anterior 100 era greșit: producea -7A în loc de -70A la descărcare mare)
                if raw_cur & 0x8000:
                    current = (raw_cur & 0x7FFF) / 10.0   # charge = pozitiv
                else:
                    current = -(raw_cur / 10.0)            # discharge = negativ
                result["current"] = round(current, 2)
                pos += 2

            elif tag == 0x85:  # SOC
                result["soc"] = frame[pos]
                pos += 1

            elif tag == 0x86:  # Remaining capacity (mAh → Ah)
                result["capacity_remain"] = struct.unpack_from(">I", frame, pos)[0] / 1000.0
                pos += 4

            elif tag == 0x87:  # Nominal capacity
                result["capacity_nominal"] = struct.unpack_from(">I", frame, pos)[0] / 1000.0
                pos += 4

            elif tag == 0x89:  # Cycle count
                result["cycles"] = struct.unpack_from(">I", frame, pos)[0]
                pos += 4

            elif tag == 0x8A:  # Total cycle capacity
                result["cycle_capacity"] = struct.unpack_from(">I", frame, pos)[0] / 1000.0
                pos += 4

            elif tag == 0x8B:  # Alarm/Warning bits
                alarms_raw = struct.unpack_from(">H", frame, pos)[0]
                result["alarms_raw"] = alarms_raw
                result["alarms"] = parse_jk_alarms(alarms_raw)
                pos += 2

            elif tag == 0x8C:  # Status bits (charge/discharge/balance MOS state)
                status_raw = frame[pos]
                result["charge_switch"]    = bool(status_raw & 0x01)
                result["discharge_switch"] = bool(status_raw & 0x02)
                result["balance_switch"]   = bool(status_raw & 0x04)
                pos += 1

            elif tag == 0x8E:  # OVP total
                result["ovp"] = struct.unpack_from(">H", frame, pos)[0] * 0.01
                pos += 2

            elif tag == 0x8F:  # UVP total
                result["uvp"] = struct.unpack_from(">H", frame, pos)[0] * 0.01
                pos += 2

            elif tag == 0xC0:  # Protocol version
                result["protocol_version"] = frame[pos]
                pos += 1

            elif tag == 0xFF:  # End of data
                break
            else:
                # Skip unknown tags — încearcă să găsești lungimea standard
                # JK BMS nu are un câmp de lungime explicit pentru fiecare tag
                # Avansăm 1 byte și continuăm (best-effort)
                pos += 1

        # Calcule derivate
        if "pack_voltage" in result and "current" in result:
            result["power"] = round(result["pack_voltage"] * result["current"], 1)

        temps = [result.get("temp1"), result.get("temp2")]
        temps = [t for t in temps if t is not None]
        if temps:
            result["temp_avg"] = round(sum(temps) / len(temps), 1)
            result["temp_max"] = max(temps)

        result["timestamp"] = datetime.now().isoformat()
        return result if result else None

    except Exception as e:
        logger.warning("JK parse error: %s", e)
        return None

def parse_jk_alarms(raw: int) -> list:
    bits = {
        0:  "Capacitate redusă",
        1:  "Supraîncălzire MOS",
        2:  "Supratensiune pachet",
        3:  "Subtensiune pachet",
        4:  "Supraîncălzire celule",
        5:  "Supracurent încărcare",
        6:  "Supracurent descărcare",
        7:  "Diferență tensiune celule",
        8:  "Supraîncălzire baterie (box)",
        9:  "Temperatură joasă",
        10: "Supratensiune celulă",
        11: "Subtensiune celulă",
    }
    return [name for bit, name in bits.items() if raw & (1 << bit)]

# ─────────────────────────────────────────────────────────────
# SUMRY Invertor – Protocol Voltronic/Axpert RS232 (PIxx) CORECTAT
# ─────────────────────────────────────────────────────────────
def inverter_crc(data: bytes) -> int:
    """
    CRC-CCITT (XModem) pentru protocoale Voltronic/PI.
    Poly: 0x1021, Init: 0x0000, MSB first.
    """
    crc = 0x0000
    for byte in data:
        crc ^= (byte << 8)
        for _ in range(8):
            if crc & 0x8000:
                crc = ((crc << 1) ^ 0x1021) & 0xFFFF
            else:
                crc = (crc << 1) & 0xFFFF
    return crc

def inverter_build_cmd(cmd_str: str) -> bytes:
    """
    Construieste o comanda Voltronic:
    <CMD_ASCII><CRC_HI><CRC_LO><CR>
    CRC se calculează pe bytes ASCII ai comenzii.
    Bytes speciali din CRC (0x28='(', 0x0D=CR, 0x0A=LF) se evită +1.
    """
    data = cmd_str.encode("ascii")
    crc = inverter_crc(data)
    hi = (crc >> 8) & 0xFF
    lo = crc & 0xFF
    # Evita caractere speciale care ar deruta parserul de răspuns
    for bad in (0x28, 0x0D, 0x0A):
        if hi == bad:
            hi = (hi + 1) & 0xFF
        if lo == bad:
            lo = (lo + 1) & 0xFF
    return data + bytes([hi, lo, 0x0D])

def inverter_read_response(ser: serial.Serial, timeout: float = 3.0) -> str:
    """Citește răspuns de la invertor până la CR sau timeout."""
    raw = b""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if ser.in_waiting:
            chunk = ser.read(ser.in_waiting)
            raw += chunk
            if b"\r" in raw:
                break
        else:
            time.sleep(0.05)
    return raw.decode("ascii", errors="ignore")

def parse_qpigs(resp: str) -> dict:
    """
    Parsează răspunsul QPIGS (General Status Parameters).
    Format: (AAA.A BB.B CC.C DD.D EEEE FFF GGG HHH JJ.JJ KKK OOO TTTT EEEE UUU.U PPPPP XXXXX b7..b0<CRC><CR>
    """
    result = {}
    try:
        s = resp.strip()
        if s.startswith("("):
            s = s[1:]
        # Elimina CRC (ultimele 2 bytes non-space) și CR
        # CRC-ul este binary, nu ASCII printabil — tăiem ultimele 3 chars (CRC_HI CRC_LO CR)
        if len(s) > 3:
            s = s[:-3] if not s[-1:].isprintable() else s
        s = s.rstrip("\r\n")
        parts = s.split()
        if len(parts) < 16:
            logger.debug("QPIGS: prea puține câmpuri: %d (%r)", len(parts), resp[:80])
            return None

        result["grid_voltage"]           = float(parts[0])
        result["grid_freq"]              = float(parts[1])
        result["ac_out_voltage"]         = float(parts[2])
        result["ac_out_freq"]            = float(parts[3])
        result["ac_out_apparent_power"]  = int(parts[4])
        result["ac_out_active_power"]    = int(parts[5])
        result["load_pct"]               = int(parts[6])
        result["bus_voltage"]            = int(parts[7])
        result["battery_voltage"]        = float(parts[8])
        result["battery_current"]        = int(parts[9])
        result["battery_capacity"]       = int(parts[10])
        result["inv_temp"]               = int(parts[11])
        result["pv_current"]             = float(parts[12])
        result["pv_voltage"]             = float(parts[13])
        result["battery_voltage_scc"]    = float(parts[14])
        result["battery_discharge_current"] = int(parts[15]) if len(parts) > 15 else 0
        result["load_power"]             = result["ac_out_active_power"]
        # Calculam pv_power ÎNAINTE de a-l folosi în grid_power
        result["pv_power"]               = round(result["pv_voltage"] * result["pv_current"], 1)
        pv_p = result["pv_power"]
        # Putere trasa din retea estimată (doar MPPT1 aici — se recalculează corect în poll_thread)
        _mode_raw = result.get("mode_raw", "")
        if _mode_raw == "B":
            result["grid_power"] = 0.0
        else:
            result["grid_power"] = round(max(0.0, result["ac_out_active_power"] - pv_p), 1)

        # ── Direcție rețea — se va calcula în inverter_poll_thread ──
        # după ce QMOD returnează mode_raw corect.
        # Valori implicite până atunci:
        result["grid_direction"] = 0
        result["grid_net_power"] = 0.0

        # Status bits (câmpul 16)
        if len(parts) > 16:
            status = parts[16]
            result["status_bits"] = status
            result["charging_scc"] = len(status) > 0 and status[0] == "1"
            result["charging_ac"]  = len(status) > 1 and status[1] == "1"
            result["charging"]     = result["charging_scc"] or result["charging_ac"]

        result["timestamp"] = datetime.now().isoformat()
        return result
    except Exception as e:
        logger.warning("QPIGS parse error: %s — resp: %r", e, resp[:80])
        return None

def parse_qmod(resp: str) -> dict:
    """Mode: P=Power On, S=Standby, L=Line, B=Battery, F=Fault, H=Power Saving"""
    modes = {"P": 0, "S": 1, "L": 2, "B": 3, "F": 4, "H": 5}
    mode_names = {
        "P": "Power On", "S": "Standby", "L": "Line (Rețea)",
        "B": "Battery (Baterie)", "F": "Fault", "H": "Power Saving"
    }
    try:
        s = resp.strip()
        if s.startswith("("):
            s = s[1:]
        m = s[:1].upper()
        return {
            "mode":     modes.get(m, -1),
            "mode_str": mode_names.get(m, "Necunoscut"),
            "mode_raw": m,
        }
    except:
        return {}

def parse_qpiws(resp: str) -> dict:
    """Warning status — 32 de biți."""
    warn_map = [
        "Rezervat", "Invertor fault", "Bus over", "Bus under",
        "Bus soft fail", "Line fail", "OPV short", "Invertor voltage too low",
        "Invertor voltage too high", "Over temperature", "Fan locked",
        "Battery voltage high", "Battery low alarm", "Rezervat",
        "Battery under shutdown", "Rezervat", "Overload", "EEPROM fault",
        "Invertor over current", "Invertor soft fail", "Self test fail",
        "OP DC voltage over", "Bat open", "Current sensor fail",
        "Battery short", "Power limit", "PV voltage high",
        "MPPT overload fault", "MPPT overload warning",
        "Battery too low to charge", "Rezervat", "Rezervat",
    ]
    warnings = []
    try:
        s = resp.strip()
        if s.startswith("("):
            s = s[1:]
        bits = s.strip()
        for i, b in enumerate(bits):
            if b == "1" and i < len(warn_map):
                warnings.append(warn_map[i])
    except:
        pass
    return {"warnings": warnings}

def parse_qdi(resp: str) -> dict:
    """Default settings."""
    try:
        s = resp.strip()
        if s.startswith("("):
            s = s[1:]
        parts = s.strip().split()
        return {
            "default_ac_out_voltage": parts[0] if len(parts) > 0 else None,
            "default_ac_out_freq":    parts[1] if len(parts) > 1 else None,
        }
    except:
        return {}

def parse_qpigs2(resp: str) -> dict:
    """
    Parsează QPIGS2 — în versiunea simplificată, MPPT2 = MPPT1 (mirror).

    FIX v2: MPPT2 va arăta exact aceleași date ca MPPT1.
    Dacă doreștii date separate de la un al doilea dispozitiv MPPT,
    va trebui să adaugi un port serial dedicat.

    Pentru a evita confuzie, această funcție returnează dict gol,
    și datele MPPT2 sunt setate din MPPT1 în inverter_poll_thread().
    """
    # MPPT2 = MPPT1 (mirror)
    # Se va completa în inverter_poll_thread cu datele MPPT1
    return {}

# ─────────────────────────────────────────────────────────────
# Thread-uri de polling
# ─────────────────────────────────────────────────────────────
# Thread-uri de polling
# ─────────────────────────────────────────────────────────────
def bms_poll_thread():
    """
    Thread polling JK BMS 300A via comanda READALL (4E 57 ... CMD=06).
    Folosim protocolul nativ JK cu răspuns complet care include curentul real
    la tag 0x84 (int32 BE /1000 = A). Acest tag este corect pentru JK BMS 300A.
    Dacă READALL eșuează, fallback la Modbus pentru tensiunile celulelor.
    FIX: Folosim _bms_serial_lock pentru a evita conflictele cu write endpoint
    """
    global bms_data, bms_connected, bms_error
    logger.info("BMS thread pornit (READALL JK native), port: %s @ %d baud", BMS_PORT, BMS_BAUDRATE)
    db_counter = 0
    consecutive_errors = 0

    while True:
        if bms_transport != "rs485":
            # Transportul activ e Bluetooth — bms_ble_thread deține exclusiv
            # controlul asupra bms_data/bms_connected cât timp e conectat.
            # NU atingem starea globală aici ca să nu o suprascriem.
            time.sleep(1)
            continue

        if not bms_enabled:
            with _lock:
                bms_connected = False
                bms_error = "Deconectat manual"
            time.sleep(1)
            continue

        try:
            # FIX: Folosim lock pentru a preveni accese simultane din write endpoint
            with _bms_serial_lock:
                s = serial.Serial(
                    BMS_PORT, BMS_BAUDRATE,
                    timeout=3,
                    xonxoff=False, rtscts=False, dsrdtr=False,
                )
                time.sleep(0.3)
                s.reset_input_buffer()

                # Trimitem comanda READALL JK nativă (CMD=06)
                cmd_readall = jk_build_readall_cmd()
                s.write(cmd_readall)

                # Citim răspunsul complet
                raw = jk_read_response(s, timeout=3.0)

                parsed = None
                if raw and len(raw) > 50:
                    # Încearcă mai întâi protocolul cu tag-uri (v2, răspuns mai lung)
                    parsed = jk_parse_response(raw)
                    if not parsed:
                        # Fallback: parsare offset-based pentru firmware mai vechi
                        parsed = jk_parse_modbus_cells(raw)

                if not parsed or not parsed.get("cells"):
                    # Fallback Modbus pentru tensiuni celule
                    s.reset_input_buffer()
                    cmd_modbus = bytes([0x01, 0x10, 0x16, 0x20, 0x00, 0x01, 0x02, 0x00, 0x00, 0xd6, 0xf1])
                    s.write(cmd_modbus)
                    time.sleep(0.5)
                    raw2 = bytearray()
                    no_data = 0
                    while no_data < 20:
                        if s.in_waiting > 0:
                            raw2.extend(s.read(s.in_waiting))
                            no_data = 0
                        else:
                            no_data += 1
                            time.sleep(0.05)
                    if raw2:
                        parsed = jk_parse_modbus_cells(bytes(raw2))

                s.close()

            if parsed and parsed.get("cells"):
                # CURENT JK BMS 300A:
                # Ambele funcții de parsare returnează curentul cu convenția:
                #   pozitiv = încărcare, negativ = descărcare
                # Tag 0x84: bit15=1 → charge(+), bit15=0 → discharge(-)
                # Offset 158: int32 LE /1000, pozitiv = încărcare
                # NU mai inversăm semnul — vine deja corect din parsare.
                cur = parsed.get("current")
                if cur is not None:
                    parsed["current"] = round(cur, 2)
                    if "pack_voltage" in parsed:
                        parsed["power"] = round(parsed["pack_voltage"] * parsed["current"], 1)

                with _lock:
                    bms_data = parsed
                    bms_connected = True
                    bms_error = ""
                    bms_history.append({
                        "ts":      time.time(),
                        "soc":     parsed.get("soc"),
                        "voltage": parsed.get("pack_voltage"),
                        "current": parsed.get("current"),
                        "power":   parsed.get("power"),
                        "temp":    parsed.get("temp_avg"),
                    })
                consecutive_errors = 0
                db_counter += 1
                if db_counter >= 5:
                    db_insert_bms(parsed)
                    db_counter = 0
            else:
                consecutive_errors += 1
                logger.warning("BMS: răspuns invalid. Erori consecutive: %d", consecutive_errors)
                with _lock:
                    bms_connected = False
                    bms_error = f"Răspuns invalid ({len(raw)} bytes)"
                if consecutive_errors >= 5:
                    consecutive_errors = 0
                    time.sleep(3)

        except serial.SerialException as e:
            logger.error("BMS serial error: %s", e)
            with _lock:
                bms_connected = False
                bms_error = str(e)
            consecutive_errors = 0
            time.sleep(5)
        except Exception as e:
            logger.error("BMS thread error: %s", e)
            with _lock:
                bms_connected = False
                bms_error = str(e)
            time.sleep(3)

        time.sleep(POLL_INTERVAL_BMS)


def jk_read_response(ser: serial.Serial, timeout: float = 3.0) -> bytes:
    """
    Citește răspunsul JK BMS așteptând END marker 0x68 sau timeout.
    JK trimite un frame complet, detectăm sfârșitul la 4 bytes după 0x68
    (ultimii 2 = checksum, precedat de 0x68 = END byte la offset cunoscut).
    Strategie Solar Assistant: citim continuu și validăm frame start 0x4E57.
    """
    raw = bytearray()
    deadline = time.time() + timeout
    found_start = False

    while time.time() < deadline:
        chunk = ser.read(256)
        if chunk:
            raw.extend(chunk)
            # Detectează start frame
            if not found_start and b'\x4E\x57' in raw:
                idx = raw.index(b'\x4E\x57')
                raw = raw[idx:]
                found_start = True
            # Verifică dacă avem un frame complet: lungimea din bytes 2-3
            if found_start and len(raw) >= 4:
                declared_len = (raw[2] << 8) | raw[3]
                expected_total = declared_len + 2  # +2 pentru STX
                if len(raw) >= expected_total:
                    return bytes(raw[:expected_total])
        else:
            time.sleep(0.02)

    return bytes(raw)


# ─────────────────────────────────────────────────────────────
# BMS prin Bluetooth LE (JK BMS)
# ─────────────────────────────────────────────────────────────
def _bms_ble_find_frame(buf: bytearray):
    """
    Caută un frame JK complet (start 4E57 + LENGTH declarat) în bufferul
    de recepție BLE, unde datele sosesc fragmentate pe notificări GATT
    (MTU mic, de regulă 20-244 octeți/pachet). Aceeași logică ca la
    jk_read_response(), dar lucrează pe un buffer acumulat progresiv.
    Returnează (frame_bytes, buffer_ramas) — frame_bytes e None dacă
    nu avem încă un frame complet.
    """
    idx = buf.find(b'\x4E\x57')
    if idx == -1:
        if len(buf) > 4096:
            buf.clear()
        return None, buf
    if idx > 0:
        del buf[:idx]
    if len(buf) < 4:
        return None, buf
    declared_len = (buf[2] << 8) | buf[3]
    total = declared_len + 2
    if total <= 4 or total > 1024:
        del buf[:2]   # frame invalid — sărim peste STX și reîncercăm
        return None, buf
    if len(buf) < total:
        return None, buf
    frame = bytes(buf[:total])
    del buf[:total]
    return frame, buf


async def _bms_ble_scan(timeout: float = 6.0) -> list:
    from bleak import BleakScanner
    devices = await BleakScanner.discover(timeout=timeout)
    found = []
    for d in devices:
        found.append({"name": d.name or "", "address": d.address, "rssi": getattr(d, "rssi", None)})
    # Punem device-urile cu "jk" în nume primele — probabil BMS-ul căutat
    found.sort(key=lambda x: (0 if "jk" in (x["name"] or "").lower() else 1, x["name"] or ""))
    return found


async def _bms_ble_connect_and_run(address: str, password: str):
    """
    Conectare BLE, autentificare cu parola JK (tag 0x0A — identic cu
    autentificarea folosită la scrierile RS485, vezi _bms_build_write_frame
    și BMS_PASSWORD mai jos în fișier), apoi buclă de citire notificări +
    trimitere periodică READALL, până la o comandă "disconnect" din coadă.
    Datele parsate ajung în bms_data prin jk_parse_response() — EXACT
    aceeași funcție folosită de bms_poll_thread() pe RS485, deci structura
    rezultatului e identică indiferent de transport.
    """
    global bms_data, bms_connected, bms_error, bms_ble_status, bms_ble_error

    from bleak import BleakClient

    rx_buf = bytearray()

    def _on_notify(_handle, data):
        rx_buf.extend(bytes(data))
        logger.debug("BLE BMS notify: +%d octeți (buffer=%d)", len(data), len(rx_buf))

    bms_ble_status = "connecting"
    bms_ble_error  = ""
    try:
        async with BleakClient(address) as client:
            # Log de depanare — util dacă UUID-urile implicite nu se potrivesc cu hardware-ul
            try:
                for svc in client.services:
                    for ch in svc.characteristics:
                        logger.debug("BLE svc=%s char=%s props=%s", svc.uuid, ch.uuid, ch.properties)
            except Exception:
                pass

            await client.start_notify(BMS_BLE_CHAR_UUID, _on_notify)

            if password:
                bms_ble_status = "authenticating"
                pw_frame = _bms_build_write_frame(0x0A, password.encode("ascii"))
                await client.write_gatt_char(BMS_BLE_CHAR_UUID, pw_frame, response=BMS_BLE_WRITE_RESPONSE)
                await asyncio.sleep(0.3)

            bms_ble_status = "connected"
            with _lock:
                bms_connected = True
                bms_error = ""

            last_poll        = 0.0
            poll_sent_at      = 0.0
            fallback_sent     = False
            got_data_cycle    = False
            silence_logged    = False
            db_counter        = 0

            while True:
                now = time.time()
                if now - last_poll >= POLL_INTERVAL_BMS:
                    rx_buf.clear()
                    await client.write_gatt_char(BMS_BLE_CHAR_UUID, jk_build_readall_cmd(), response=BMS_BLE_WRITE_RESPONSE)
                    last_poll      = now
                    poll_sent_at   = now
                    fallback_sent  = False
                    got_data_cycle = False
                    silence_logged = False

                # Comenzi din API (scriere switch-uri / deconectare) — nu blocăm
                try:
                    job = _bms_ble_cmd_queue.get_nowait()
                except _queue_mod.Empty:
                    job = None

                if job is not None:
                    if job.get("action") == "disconnect":
                        job["event"].set()
                        break
                    elif job.get("action") == "write":
                        try:
                            pw_frame  = _bms_build_write_frame(0x0A, password.encode("ascii"))
                            cmd_frame = _bms_build_write_frame(job["tag_byte"], bytes([job["value_byte"]]))
                            await client.write_gatt_char(BMS_BLE_CHAR_UUID, pw_frame, response=BMS_BLE_WRITE_RESPONSE)
                            await asyncio.sleep(0.25)
                            await client.write_gatt_char(BMS_BLE_CHAR_UUID, cmd_frame, response=BMS_BLE_WRITE_RESPONSE)
                            job["result"]["ok"] = True
                        except Exception as e:
                            job["result"]["ok"] = False
                            job["result"]["error"] = str(e)
                        finally:
                            job["event"].set()

                # Reasamblează și parsează frame-uri complete (protocol nativ 4E57) —
                # verificăm ÎNTOTDEAUNA ce a sosit deja înainte de a decide dacă mai
                # e nevoie de fallback, ca să nu aruncăm un frame valid care tocmai a ajuns.
                # Doar cât timp NU am trecut încă pe fallback Modbus — altfel am putea
                # confunda un "4E 57" apărut întâmplător în datele binare Modbus cu un
                # start de frame nativ și am corupe bufferul de reasamblare.
                while not fallback_sent:
                    frame, rx_buf = _bms_ble_find_frame(rx_buf)
                    if frame is None:
                        break
                    parsed = jk_parse_response(frame)
                    if parsed and parsed.get("cells"):
                        got_data_cycle = True
                        cur = parsed.get("current")
                        if cur is not None and "pack_voltage" in parsed:
                            parsed["power"] = round(parsed["pack_voltage"] * cur, 1)
                        with _lock:
                            bms_data = parsed
                            bms_connected = True
                            bms_error = ""
                            bms_history.append({
                                "ts": time.time(), "soc": parsed.get("soc"),
                                "voltage": parsed.get("pack_voltage"), "current": parsed.get("current"),
                                "power": parsed.get("power"), "temp": parsed.get("temp_avg"),
                            })
                        db_counter += 1
                        if db_counter >= 5:
                            db_insert_bms(parsed)
                            db_counter = 0

                # READALL nativ (4E57) e comanda folosită și pe RS485, dar unele
                # module Bluetooth JK răspund doar la comanda Modbus (funcție 0x10,
                # magic răspuns 55 AA EB 90) — exact fallback-ul folosit deja de
                # bms_poll_thread() pe RS485. Dacă nu am primit date valide în
                # ~1.0s, îl încercăm și pe BLE (presupunând punte UART transparentă).
                # Bugetul de timp e gândit să încapă în întregime în cele 2s dintre
                # comenzile READALL (POLL_INTERVAL_BMS), ca ambele încercări să
                # apuce să primească răspuns înainte de următorul ciclu.
                if (not got_data_cycle and not fallback_sent
                        and now - poll_sent_at > 1.0):
                    rx_buf.clear()
                    await client.write_gatt_char(BMS_BLE_CHAR_UUID, jk_build_modbus_fallback_cmd(), response=BMS_BLE_WRITE_RESPONSE)
                    fallback_sent = True
                    logger.info("BLE BMS: fără date valide de la READALL nativ (4E57) — încerc fallback Modbus")

                # Fallback: răspuns Modbus (magic 55 AA EB 90), format offset-based —
                # doar dacă READALL nativ n-a dat deja date valide în acest ciclu.
                if not got_data_cycle and fallback_sent and len(rx_buf) >= 300:
                    idx = rx_buf.find(b'\x55\xAA\xEB\x90')
                    if idx != -1:
                        candidate = bytes(rx_buf[idx:])
                        parsed = jk_parse_modbus_cells(candidate)
                        if parsed and parsed.get("cells"):
                            got_data_cycle = True
                            logger.info("BLE BMS: date primite prin fallback Modbus (%d celule)", len(parsed["cells"]))
                            with _lock:
                                bms_data = parsed
                                bms_connected = True
                                bms_error = ""
                                bms_history.append({
                                    "ts": time.time(), "soc": parsed.get("soc"),
                                    "voltage": parsed.get("pack_voltage"), "current": parsed.get("current"),
                                    "power": parsed.get("power"), "temp": parsed.get("temp_avg"),
                                })
                            db_counter += 1
                            if db_counter >= 5:
                                db_insert_bms(parsed)
                                db_counter = 0
                        rx_buf.clear()
                    else:
                        logger.info("BLE BMS: %d octeți primiți dar niciun format recunoscut "
                                    "(nici 4E57, nici 55AAEB90) — primii octeți: %s",
                                    len(rx_buf), bytes(rx_buf[:24]).hex())
                        rx_buf.clear()

                # Diagnostic: dacă nu a sosit NIMIC prin notify după ambele comenzi
                # (nici READALL, nici fallback Modbus) — problema e mai probabil la
                # nivel de subscripție/notificare BLE, nu de protocol.
                if (not got_data_cycle and not silence_logged
                        and now - poll_sent_at > 1.6 and len(rx_buf) == 0):
                    logger.info("BLE BMS: niciun octet primit prin notify de la ultima comandă — "
                                "verifică dacă notificările sunt active pe caracteristica %s", BMS_BLE_CHAR_UUID)
                    silence_logged = True

                await asyncio.sleep(0.1)

    except Exception as e:
        logger.error("BLE BMS error: %s", e)
        bms_ble_status = "error"
        bms_ble_error  = str(e)
    finally:
        with _lock:
            bms_connected = False
        if bms_ble_status != "error":
            bms_ble_status = "disconnected"


def bms_ble_thread():
    """
    Thread dedicat conexiunii Bluetooth LE — rulează propriul event loop
    asyncio (bleak e async), separat de bms_poll_thread (RS485), care
    rămâne complet neschimbat și își reia activitatea automat quando
    bms_transport revine la "rs485" (după deconectare Bluetooth).
    """
    global bms_ble_status, bms_ble_error, bms_ble_devices, bms_ble_scanning
    global bms_ble_address, bms_ble_name, bms_transport

    try:
        from bleak import BleakClient  # noqa: F401 — doar verificăm că biblioteca e instalată
    except ImportError:
        logger.error("BLE: biblioteca 'bleak' nu este instalată! Rulați: pip install bleak --break-system-packages")
        bms_ble_status = "error"
        bms_ble_error  = "bleak not installed"
        return

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    logger.info("BMS-BLE thread pornit, aștept comenzi (scan/connect)")

    while True:
        try:
            job = _bms_ble_cmd_queue.get(timeout=0.3)
        except _queue_mod.Empty:
            continue

        action = job.get("action")

        if action == "scan":
            bms_ble_scanning = True
            try:
                found = loop.run_until_complete(_bms_ble_scan())
                bms_ble_devices = found
                job["result"]["devices"] = found
            except Exception as e:
                job["result"]["error"] = str(e)
                logger.warning("BLE scan error: %s", e)
            finally:
                bms_ble_scanning = False
                job["event"].set()

        elif action == "connect":
            bms_transport   = "ble"
            bms_ble_address = job["address"]
            bms_ble_name    = job.get("name", "")
            job["result"]["started"] = True
            job["event"].set()   # răspundem imediat API-ului; conectarea continuă în fundal
            try:
                loop.run_until_complete(_bms_ble_connect_and_run(job["address"], job.get("password", "")))
            except Exception as e:
                logger.error("BLE run error: %s", e)
                bms_ble_status = "error"
                bms_ble_error  = str(e)
            bms_transport = "rs485"   # revenim automat la RS485 după deconectare Bluetooth

        else:
            # "disconnect" / "write" primite când nu suntem conectați prin BLE
            job["result"]["ok"] = False
            job["result"]["error"] = "BMS Bluetooth neconectat"
            job["event"].set()


def inverter_poll_thread():
    global inverter_data, inverter_connected, inverter_error
    logger.info("Invertor thread pornit, port: %s @ %d baud", INVERTER_PORT, INVERTER_BAUDRATE)
    ser = None
    db_counter    = 0
    qpiri_counter = 0   # citim QPIRI la fiecare 10 cicluri (~30s)

    while True:
        if not inverter_enabled:
            if ser and ser.is_open:
                try:
                    ser.close()
                except:
                    pass
                ser = None
            with _lock:
                inverter_connected = False
                inverter_error = "Deconectat manual"
            time.sleep(1)
            continue

        try:
            if ser is None or not ser.is_open:
                ser = serial.Serial(
                    INVERTER_PORT, INVERTER_BAUDRATE,
                    bytesize=8, parity="N", stopbits=1,
                    timeout=3
                )
                logger.info("Invertor: port deschis %s", INVERTER_PORT)
                # Pauza mica dupa deschidere — invertorul Voltronic poate fi lent
                time.sleep(0.5)

            combined = {}

            # ── QPIGS – parametri generali ──────────────────
            ser.reset_input_buffer()
            cmd = inverter_build_cmd("QPIGS")
            logger.debug("INV: QPIGS cmd: %s", cmd.hex())
            ser.write(cmd)
            resp_raw = inverter_read_response(ser, timeout=4.0)
            logger.debug("INV: QPIGS resp: %r", resp_raw[:80])
            parsed = parse_qpigs(resp_raw)
            if parsed:
                combined.update(parsed)
            else:
                logger.warning("INV: QPIGS fără date valide")

            time.sleep(0.3)

            # ── QPIGS2 – al doilea string MPPT (Dual MPPT SUMRY) ──
            # FIX v2: MPPT2 = mirror MPPT1 (dacă doreștii date separate, adaugă port serial)
            ser.reset_input_buffer()
            ser.write(inverter_build_cmd("QPIGS2"))
            resp_raw2 = inverter_read_response(ser, timeout=2.0)
            logger.debug("INV: QPIGS2 req skipped - MPPT2 = mirror MPPT1")

            # MPPT2 = MPPT1 (mirror complet)
            combined["pv2_voltage"] = combined.get("pv_voltage", 0)
            combined["pv2_current"] = combined.get("pv_current", 0)
            combined["pv2_power"]   = combined.get("pv_power", 0)

            # Totalul PV = MPPT1 + MPPT2 = 2 x MPPT1 (pentru simetrie)
            pv1 = combined.get("pv_power", 0) or 0
            combined["pv_power_total"] = round(pv1 * 2, 1)  # MPPT1 + MPPT2 = 2 x MPPT1
            logger.info("INV: MPPT2=mirror MPPT1 (%.0fW cada), Total PV=%.0fW", pv1, combined["pv_power_total"])

            time.sleep(0.3)

            # ── QMOD – mod curent ────────────────────────────
            ser.reset_input_buffer()
            ser.write(inverter_build_cmd("QMOD"))
            resp_raw = inverter_read_response(ser, timeout=2.0)
            mod = parse_qmod(resp_raw)
            combined.update(mod)

            time.sleep(0.3)

            # ── QPIWS – warnings ─────────────────────────────
            ser.reset_input_buffer()
            ser.write(inverter_build_cmd("QPIWS"))
            resp_raw = inverter_read_response(ser, timeout=2.0)
            warn = parse_qpiws(resp_raw)
            combined.update(warn)

            time.sleep(0.3)

            # ── QPIRI la fiecare 10 cicluri — bulk/float voltage ─
            qpiri_counter += 1
            if qpiri_counter >= 10:
                qpiri_counter = 0
                ser.reset_input_buffer()
                ser.write(inverter_build_cmd("QPIRI"))
                qpiri_raw = inverter_read_response(ser, timeout=3.0).strip()
                if qpiri_raw.startswith("(") and "NAK" not in qpiri_raw:
                    qp = qpiri_raw[1:].split()
                    try:
                        combined["bulk_voltage"]  = float(qp[10])  # read-only
                        combined["float_voltage"] = float(qp[11])  # PBFT
                        combined["pbcv_voltage"]  = float(qp[8])   # PBCV → idx 8
                        combined["psdv_voltage"]  = float(qp[9])   # PSDV → idx 9
                        logger.debug("INV QPIRI: bulk=%.1f float=%.1f pbcv=%.1f",
                                     combined["bulk_voltage"], combined["float_voltage"], combined["pbcv_voltage"])
                    except (ValueError, IndexError):
                        pass
                time.sleep(0.3)

            # ── Recalculăm grid_net_power DUPĂ ce QMOD a dat mode_raw ─────────────
            _mode_raw     = combined.get("mode_raw", "")
            _gv           = combined.get("grid_voltage", 0) or 0
            _grid_present = _gv > 180
            # Folosim pv_power (MPPT1 real din QPIGS) pentru surplus — consistent cu ac_out_active_power
            _pv_p         = combined.get("pv_power") or 0
            _load_w       = combined.get("ac_out_active_power", 0) or 0
            # Curent baterie din BMS
            with _lock:
                _cur_bms = dict(bms_data)
            _bat_a        = float(_cur_bms.get("current") or 0.0)
            _bat_v        = float(_cur_bms.get("pack_voltage") or combined.get("battery_voltage") or 48.0)
            _bat_chg_w    = (_bat_a * _bat_v) if _bat_a > 0.5 else 0.0
            # Surplus net = PV - consum - încărcare baterie
            # pozitiv → injectăm; negativ → importăm
            _surplus = _pv_p - _load_w - _bat_chg_w
            if not _grid_present or _mode_raw == "B":
                combined["grid_direction"] = 0
                combined["grid_net_power"] = 0.0
            elif _surplus > 50:
                combined["grid_direction"] = -1   # A- export (injecție)
                combined["grid_net_power"] = round(-_surplus, 1)
                logger.info("INV: INJECȚIE %.0fW (PV=%.0fW, Load=%.0fW, BatChg=%.0fW)",
                            _surplus, _pv_p, _load_w, _bat_chg_w)
            elif _surplus < -50:
                combined["grid_direction"] = 1    # A+ import
                combined["grid_net_power"] = round(-_surplus, 1)
                logger.info("INV: IMPORT %.0fW (PV=%.0fW, Load=%.0fW, BatChg=%.0fW)",
                            -_surplus, _pv_p, _load_w, _bat_chg_w)
            else:
                combined["grid_direction"] = 0    # echilibru / standby
                combined["grid_net_power"] = 0.0

            # "grid_power" (folosit de KPI-ul principal și de schema flux) era calculat
            # în parse_qpigs() ca simplu (load - pv), ÎNAINTE să avem curentul de
            # încărcare baterie din BMS — de-aia nu reflecta consumul real când
            # invertorul trăgea curent din rețea special pentru încărcare.
            # Îl suprascriem aici cu aceeași formulă corectă folosită mai sus (include _bat_chg_w).
            if not _grid_present or _mode_raw == "B":
                combined["grid_power"] = 0.0
            else:
                combined["grid_power"] = round(max(0.0, -_surplus), 1)

            if combined and ("grid_voltage" in combined or "pv_voltage" in combined):
                combined["timestamp"] = datetime.now().isoformat()
                with _lock:
                    inverter_data = combined
                    inverter_connected = True
                    inverter_error = ""
                    inverter_history.append({
                        "ts":              time.time(),
                        "pv_power":        combined.get("pv_power"),
                        "load_power":      combined.get("load_power"),
                        "battery_voltage": combined.get("battery_voltage"),
                        "grid_voltage":    combined.get("grid_voltage"),
                        "mode":            combined.get("mode"),
                    })
                db_counter += 1
                if db_counter >= 5:
                    db_insert_inverter(combined)
                    db_counter = 0
            else:
                logger.warning("INV: nu am primit parametri valizi de la SUMRY")
                with _lock:
                    inverter_connected = False
                    inverter_error = "Fără răspuns valid la QPIGS"

        except serial.SerialException as e:
            logger.error("Invertor serial error: %s", e)
            with _lock:
                inverter_connected = False
                inverter_error = str(e)
            if ser:
                try: ser.close()
                except: pass
                ser = None
            time.sleep(5)
        except Exception as e:
            logger.error("Invertor thread error: %s", e)
            with _lock:
                inverter_connected = False
                inverter_error = str(e)
            time.sleep(3)

        # ── Procesăm comenzile din coadă — MEREU, indiferent de polling ──
        # Procesăm TOATE job-urile acumulate înainte de următorul sleep
        while True:
            try:
                job = _inv_cmd_queue.get_nowait()
            except _queue_mod.Empty:
                break
            try:
                # Deschidem portul dacă e necesar (ex: după o SerialException)
                if ser is None or not ser.is_open:
                    ser = serial.Serial(
                        INVERTER_PORT, INVERTER_BAUDRATE,
                        bytesize=8, parity="N", stopbits=1, timeout=3
                    )
                    time.sleep(0.3)
                time.sleep(0.15)
                ser.reset_input_buffer()
                frame = inverter_build_cmd(job["cmd"])
                ser.write(frame)
                ser.flush()
                resp = inverter_read_response(ser, timeout=3.5).strip()
                job["result"]["response"] = resp
                # ACK pentru comenzi de setare; răspuns valid (startswith "(") pentru comenzi de citire
                job["result"]["ok"] = "(ACK" in resp or (resp.startswith("(") and "NAK" not in resp)
                logger.info("INV CMD %r → %r", job["cmd"], resp[:60])
            except Exception as e:
                job["result"]["response"] = str(e)
                job["result"]["ok"] = False
                logger.warning("INV CMD error %r: %s", job["cmd"], e)
                # Dacă portul a murit, închidem ca să se redeschidă la următoarea iterație
                if ser:
                    try: ser.close()
                    except: pass
                    ser = None
            finally:
                job["event"].set()

        time.sleep(POLL_INTERVAL_INVERTER)

# ─────────────────────────────────────────────────────────────
# API Routes
# ─────────────────────────────────────────────────────────────
HTML_PAGE = r"""
<!DOCTYPE html>
<html lang="ro">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>SolarDash — Sistem Energie</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=Rajdhani:wght@400;500;600;700&family=JetBrains+Mono:wght@400;600&family=Nunito:wght@300;400;600&display=swap" rel="stylesheet">
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.0/dist/chart.umd.min.js"></script>
<link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css" integrity="sha256-p4NxAoJBhIIN+hmNHrzRCf9tD/miZyoHS5obTRR9BMY=" crossorigin=""/>
<script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js" integrity="sha256-20nQCchB9co0qIjJZRGuk2/Z9VM+kNiyxNV1lvTlZBo=" crossorigin=""></script>
<style>
:root {
  --bg: #060a0f;
  --bg2: #0b1118;
  --bg3: #111820;
  --bg4: #161e28;
  --border: rgba(255,255,255,0.07);
  --border2: rgba(255,255,255,0.12);
  --solar: #f59e0b;
  --solar2: #fbbf24;
  --grid: #3b82f6;
  --grid2: #60a5fa;
  --bat: #10b981;
  --bat2: #34d399;
  --load: #8b5cf6;
  --load2: #a78bfa;
  --danger: #ef4444;
  --warn: #f97316;
  --ok: #22c55e;
  --text: #e2e8f0;
  --text2: #94a3b8;
  --text3: #475569;
  --glow-solar: 0 0 20px rgba(245,158,11,0.3);
  --glow-grid: 0 0 20px rgba(59,130,246,0.3);
  --glow-bat: 0 0 20px rgba(16,185,129,0.3);
  --glow-load: 0 0 20px rgba(139,92,246,0.3);
  --radius: 12px;
  --radius2: 8px;
  --font-display: 'Rajdhani', sans-serif;
  --font-mono: 'JetBrains Mono', monospace;
  --font-body: 'Nunito', sans-serif;
}

* { margin:0; padding:0; box-sizing:border-box; }
html { scroll-behavior: smooth; }

body {
  background: var(--bg);
  color: var(--text);
  font-family: var(--font-body);
  min-height: 100vh;
  overflow-x: hidden;
}

body::before {
  content:'';
  position:fixed; inset:0;
  background-image: url("data:image/svg+xml,%3Csvg viewBox='0 0 256 256' xmlns='http://www.w3.org/2000/svg'%3E%3Cfilter id='noise'%3E%3CfeTurbulence type='fractalNoise' baseFrequency='0.9' numOctaves='4' stitchTiles='stitch'/%3E%3C/filter%3E%3Crect width='100%25' height='100%25' filter='url(%23noise)' opacity='0.04'/%3E%3C/svg%3E");
  pointer-events:none; z-index:0; opacity:.5;
}

header {
  position: sticky; top:0; z-index:100;
  background: rgba(6,10,15,0.92);
  backdrop-filter: blur(20px);
  border-bottom: 1px solid var(--border);
  padding: 0 24px;
  display: flex; align-items: center; justify-content: space-between;
  height: 60px; gap: 12px; flex-wrap: wrap;
}
.logo {
  display: flex; align-items: center; gap: 10px;
  font-family: var(--font-display); font-size: 22px; font-weight: 700;
  letter-spacing: 2px;
}
.logo-icon {
  width: 32px; height: 32px;
  background: linear-gradient(135deg, var(--solar), var(--bat));
  border-radius: 8px;
  display: flex; align-items: center; justify-content: center;
  font-size: 16px;
}
.logo span { color: var(--solar); }

.header-status {
  display: flex; align-items: center; gap: 12px; flex-wrap: wrap;
}
.status-dot {
  display: flex; align-items: center; gap: 6px;
  font-size: 12px; font-family: var(--font-mono);
  color: var(--text2);
}
.dot {
  width: 8px; height: 8px; border-radius: 50%;
  background: var(--text3);
  transition: all 0.5s;
}
.dot.ok  { background: var(--ok);     box-shadow: 0 0 8px var(--ok);     animation: pulse-dot 2s infinite; }
.dot.err { background: var(--danger); box-shadow: 0 0 8px var(--danger); }
.dot.off { background: var(--text3); }

@keyframes pulse-dot { 0%,100% { opacity:1; } 50% { opacity:0.5; } }

#server-time { font-family: var(--font-mono); font-size: 11px; color: var(--text3); }

/* Connect/Disconnect buttons in header */
.conn-btn {
  padding: 4px 10px; border-radius: 5px;
  font-family: var(--font-mono); font-size: 11px; font-weight: 600;
  cursor: pointer; border: 1px solid; transition: all 0.2s;
}
.conn-btn.connected    { background: rgba(16,185,129,0.15); border-color: var(--bat);    color: var(--bat2);  }
.conn-btn.disconnected { background: rgba(239,68,68,0.15);  border-color: var(--danger); color: var(--danger); }
.conn-btn:hover { opacity: 0.8; }

nav {
  background: var(--bg2);
  border-bottom: 1px solid var(--border);
  display: flex; padding: 0 24px; gap: 4px;
  overflow-x: auto;
}
.nav-tab {
  padding: 12px 20px;
  font-family: var(--font-display); font-size: 14px; font-weight: 600;
  letter-spacing: 1px; text-transform: uppercase;
  color: var(--text2);
  border: none; background: none; cursor: pointer;
  border-bottom: 2px solid transparent;
  transition: all 0.2s;
  white-space: nowrap;
}
.nav-tab:hover { color: var(--text); }
.nav-tab.active { color: var(--solar); border-bottom-color: var(--solar); }

main { padding: 24px; position: relative; z-index:1; }
.page { display: none; }
.page.active { display: block; }

.grid { display: grid; gap: 16px; }
.grid-2 { grid-template-columns: repeat(2, 1fr); }
.grid-3 { grid-template-columns: repeat(3, 1fr); }
.grid-4 { grid-template-columns: repeat(4, 1fr); }
.grid-auto { grid-template-columns: repeat(auto-fit, minmax(240px, 1fr)); }
.col-span-2 { grid-column: span 2; }
.col-span-3 { grid-column: span 3; }

@media (max-width: 900px) {
  .grid-4 { grid-template-columns: repeat(2, 1fr); }
  .grid-3 { grid-template-columns: repeat(2, 1fr); }
}
@media (max-width: 600px) {
  .grid-4, .grid-3, .grid-2 { grid-template-columns: 1fr; }
  .col-span-2, .col-span-3 { grid-column: span 1; }
}

.card {
  background: var(--bg2);
  border: 1px solid var(--border);
  border-radius: var(--radius);
  padding: 20px;
  transition: border-color 0.3s;
  position: relative;
  overflow: hidden;
}
.card::before {
  content:''; position:absolute; inset:0;
  background: linear-gradient(135deg, rgba(255,255,255,0.02), transparent);
  pointer-events:none;
}
.card:hover { border-color: var(--border2); }
.card-header {
  display: flex; align-items: center; justify-content: space-between;
  margin-bottom: 16px;
}
.card-title {
  font-family: var(--font-display); font-size: 12px; font-weight: 600;
  letter-spacing: 2px; text-transform: uppercase; color: var(--text2);
}
.card-badge {
  font-family: var(--font-mono); font-size: 10px;
  padding: 2px 8px; border-radius: 4px;
  background: var(--bg4);
}

.metric-big {
  font-family: var(--font-mono); font-size: 42px; font-weight: 600;
  line-height: 1; letter-spacing: -1px;
  transition: all 0.4s;
}
.metric-unit { font-family: var(--font-mono); font-size: 28px; font-weight: 600; color: var(--text2); margin-left: 14px; line-height: 1; transition: color 0.4s; }
.metric-row  { display: flex; align-items: baseline; gap: 0; }
.metric-label { font-size: 12px; color: var(--text3); margin-top: 6px; font-family: var(--font-mono); letter-spacing: 1px; }
.metric-sub { font-family: var(--font-mono); font-size: 13px; color: var(--text2); margin-top: 8px; }

.card-solar { border-top: 2px solid var(--solar); }
.card-solar .metric-big  { color: var(--solar); }
.card-solar .metric-unit { color: var(--solar); opacity: 0.7; }
.card-grid  { border-top: 2px solid var(--grid);  }
.card-grid  .metric-big  { color: var(--grid2);  }
.card-grid  .metric-unit { color: var(--grid2);  opacity: 0.7; }
.card-bat   { border-top: 2px solid var(--bat);   }
.card-bat   .metric-big  { color: var(--bat2);   }
.card-bat   .metric-unit { color: var(--bat2);   opacity: 0.7; }
.card-load  { border-top: 2px solid var(--load);  }
.card-load  .metric-big  { color: var(--load2);  }
.card-load  .metric-unit { color: var(--load2);  opacity: 0.7; }

.soc-ring-wrap { display: flex; align-items: center; justify-content: center; gap: 24px; }
.soc-ring-container { position: relative; width: 160px; height: 160px; flex-shrink: 0; }
.soc-ring-svg { width:100%; height:100%; transform: rotate(-90deg); }
.soc-track { fill:none; stroke: var(--bg4); stroke-width:10; }
.soc-fill {
  fill:none; stroke-width:10; stroke-linecap:round;
  stroke-dasharray: 408;
  stroke-dashoffset: 408;
  transition: stroke-dashoffset 1.2s cubic-bezier(0.4,0,0.2,1), stroke 0.5s;
}
.soc-center {
  position: absolute; top:50%; left:50%;
  transform: translate(-50%,-50%);
  text-align:center;
}
.soc-pct { font-family: var(--font-mono); font-size: 28px; font-weight: 600; }
.soc-label { font-family: var(--font-display); font-size: 11px; letter-spacing: 3px; color: var(--text3); }
.soc-details { display: flex; flex-direction: column; gap: 8px; flex: 1; }
.soc-row { display: flex; justify-content: space-between; align-items: center; }
.soc-row-label { font-family: var(--font-display); font-size: 11px; letter-spacing: 1.5px; color: var(--text3); text-transform: uppercase; }
.soc-row-val   { font-family: var(--font-mono); font-size: 14px; color: var(--bat2); }

.schema-wrap { width:100%; overflow:hidden; }
.schema-svg  { width:100%; height:auto; display:block; }

.flow-track {
  fill: none;
  stroke-width: 3;
  opacity: 0.13;
  stroke-linecap: round;
}
.flow-dots {
  fill: none;
  stroke-width: 3;
  stroke-dasharray: 5 13;
  stroke-linecap: round;
  transition: opacity 0.4s ease;
}
.flow-dots.flow-active {
  animation: flow-move 1.1s linear infinite;
}
.flow-dots.flow-reverse {
  animation: flow-move-rev 1.1s linear infinite;
}
.flow-dots.flow-off { opacity: 0 !important; }

@keyframes flow-move     { from{stroke-dashoffset:0} to{stroke-dashoffset:-36} }
@keyframes flow-move-rev { from{stroke-dashoffset:0} to{stroke-dashoffset: 36} }

/* ── Particule stâlp injecție ── */
@keyframes twr-pulse {
  0%   { opacity:0.2; transform:scale(0.7); }
  50%  { opacity:1;   transform:scale(1.3); }
  100% { opacity:0.2; transform:scale(0.7); }
}
.twr-p { animation: twr-pulse 1.4s ease-in-out infinite; transform-origin: center; }
#twr-particles .twr-p:nth-child(1) { animation-delay: 0s;    }
#twr-particles .twr-p:nth-child(2) { animation-delay: 0.28s; }
#twr-particles .twr-p:nth-child(3) { animation-delay: 0.56s; }
#twr-particles .twr-p:nth-child(4) { animation-delay: 0.84s; }
#twr-particles .twr-p:nth-child(5) { animation-delay: 1.12s; }

.schema-node { filter: drop-shadow(0 4px 14px rgba(0,0,0,0.45)); }
.flow-badge {
  font-family: 'JetBrains Mono', monospace;
  font-size: 11px; font-weight: 700;
  paint-order: stroke fill;
  stroke-linejoin: round; stroke-width: 4px;
  transition: opacity 0.4s;
}

.gauge-wrap { display: flex; flex-direction: column; align-items: center; gap: 8px; }
.gauge-svg  { width: 140px; height: 80px; overflow: visible; }
.gauge-track { fill:none; stroke: var(--bg4); stroke-width:12; }
.gauge-fill  {
  fill:none; stroke-width:12; stroke-linecap:round;
  stroke-dasharray: 220;
  stroke-dashoffset: 220;
  transition: stroke-dashoffset 1s ease, stroke 0.5s;
}
.gauge-val  { font-family: var(--font-mono); font-size: 22px; font-weight: 600; text-anchor:middle; }
.gauge-unit { font-size: 12px; fill: var(--text3); text-anchor: middle; }

.temp-bar-wrap { display: flex; flex-direction: column; gap: 10px; }
.temp-row { display: flex; align-items: center; gap: 10px; }
.temp-label { font-family: var(--font-mono); font-size: 11px; color: var(--text2); width: 60px; flex-shrink:0; }
.temp-bar-bg { flex: 1; height: 8px; background: var(--bg4); border-radius: 4px; overflow: hidden; }
.temp-bar-fill {
  height: 100%; border-radius: 4px;
  background: linear-gradient(90deg, var(--bat), var(--solar), var(--danger));
  transition: width 1s ease;
}
.temp-val { font-family: var(--font-mono); font-size: 12px; width: 48px; text-align:right; }

.mode-badge {
  display: inline-flex; align-items: center; gap: 8px;
  padding: 8px 16px; border-radius: 20px;
  font-family: var(--font-display); font-size: 16px; font-weight: 700;
  letter-spacing: 1px; border: 2px solid; transition: all 0.5s;
}
.mode-badge.line    { border-color: var(--grid);   color: var(--grid2);  background: rgba(59,130,246,0.1);  }
.mode-badge.battery { border-color: var(--bat);    color: var(--bat2);   background: rgba(16,185,129,0.1);  }
.mode-badge.solar   { border-color: var(--solar);  color: var(--solar2); background: rgba(245,158,11,0.1);  }
.mode-badge.fault   { border-color: var(--danger); color: var(--danger); background: rgba(239,68,68,0.1);   }

.alarm-list { display: flex; flex-direction: column; gap: 6px; }
.alarm-item {
  display: flex; align-items: center; gap: 10px;
  padding: 8px 12px; border-radius: 6px;
  background: rgba(239,68,68,0.1); border: 1px solid rgba(239,68,68,0.3);
  font-size: 13px;
  animation: alarm-flash 1.5s infinite;
}
@keyframes alarm-flash { 0%,100% { opacity: 1; } 50% { opacity: 0.7; } }
.alarm-icon { color: var(--danger); font-size: 16px; }
.no-alarms { text-align: center; padding: 16px; color: var(--ok); font-family: var(--font-mono); font-size: 13px; }

.chart-wrap { position: relative; width: 100%; }
.chart-wrap canvas { max-height: 220px; }

.control-group {
  background: var(--bg3); border: 1px solid var(--border);
  border-radius: var(--radius); padding: 20px; margin-bottom: 16px;
}
.control-group-title {
  font-family: var(--font-display); font-size: 13px; font-weight: 700;
  letter-spacing: 2px; text-transform: uppercase; color: var(--text2);
  margin-bottom: 16px; display: flex; align-items: center; gap: 8px;
}
.control-row {
  display: flex; align-items: center; justify-content: space-between;
  padding: 10px 0; border-bottom: 1px solid var(--border);
  gap: 12px; flex-wrap: wrap;
}
.control-row:last-child { border-bottom: none; }
.control-label { font-size: 13px; color: var(--text); flex: 1; min-width: 140px; }
.control-desc  { font-size: 11px; color: var(--text3); margin-top: 2px; }

.btn {
  padding: 8px 18px; border-radius: 6px;
  font-family: var(--font-display); font-size: 13px; font-weight: 700;
  letter-spacing: 1px; cursor: pointer;
  border: 1px solid; transition: all 0.2s;
}
.btn-solar  { background: rgba(245,158,11,0.15); border-color: var(--solar);  color: var(--solar2); }
.btn-solar:hover { background: rgba(245,158,11,0.3);  box-shadow: var(--glow-solar); }
.btn-grid   { background: rgba(59,130,246,0.15);  border-color: var(--grid);   color: var(--grid2);  }
.btn-grid:hover  { background: rgba(59,130,246,0.3);   box-shadow: var(--glow-grid);  }
.btn-bat    { background: rgba(16,185,129,0.15);  border-color: var(--bat);    color: var(--bat2);   }
.btn-bat:hover   { background: rgba(16,185,129,0.3);   box-shadow: var(--glow-bat);   }
.btn-danger { background: rgba(239,68,68,0.15);   border-color: var(--danger); color: var(--danger); }
.btn-danger:hover { background: rgba(239,68,68,0.3); }
.btn-ok     { background: rgba(34,197,94,0.15);   border-color: var(--ok);     color: var(--ok);     }
.btn-ok:hover    { background: rgba(34,197,94,0.3);  }
.btn-ble    { background: rgba(14,165,233,0.15);  border-color: #0ea5e9;       color: #38bdf8;       }
.btn-ble:hover   { background: rgba(14,165,233,0.3);  box-shadow: 0 0 12px rgba(14,165,233,0.35); }

/* ── Bluetooth BMS modal ─────────────────────────────────── */
.ble-modal-overlay {
  position: fixed; inset: 0; z-index: 2000;
  background: rgba(0,0,0,0.6); backdrop-filter: blur(3px);
  display: none; align-items: center; justify-content: center; padding: 20px;
}
.ble-modal-overlay.open { display: flex; }
.ble-modal {
  background: var(--bg2); border: 1px solid var(--border2);
  border-radius: var(--radius); width: 100%; max-width: 420px;
  max-height: 80vh; display: flex; flex-direction: column;
  box-shadow: 0 20px 60px rgba(0,0,0,0.5);
}
.ble-modal-header {
  display: flex; align-items: center; justify-content: space-between;
  padding: 16px 20px; border-bottom: 1px solid var(--border);
}
.ble-modal-title {
  font-family: var(--font-display); font-size: 14px; font-weight: 700;
  letter-spacing: 1px; text-transform: uppercase; color: #38bdf8;
}
.ble-modal-close {
  background: none; border: none; color: var(--text3);
  font-size: 20px; cursor: pointer; line-height: 1; padding: 4px;
}
.ble-modal-close:hover { color: var(--text); }
.ble-modal-body { padding: 16px 20px; overflow-y: auto; }
.ble-device-list { display: flex; flex-direction: column; gap: 8px; }
.ble-device-row {
  display: flex; align-items: center; justify-content: space-between;
  background: var(--bg3); border: 1px solid var(--border);
  border-radius: 8px; padding: 10px 14px; cursor: pointer; transition: all 0.15s;
}
.ble-device-row:hover { border-color: #0ea5e9; background: var(--bg4); }
.ble-device-name { font-size: 13px; color: var(--text); font-weight: 600; }
.ble-device-addr { font-family: var(--font-mono); font-size: 10px; color: var(--text3); margin-top: 2px; }
.ble-device-rssi { font-family: var(--font-mono); font-size: 11px; color: var(--text2); white-space: nowrap; }
.ble-empty { text-align: center; color: var(--text3); font-size: 12px; padding: 20px 0; }
.ble-spinner {
  width: 28px; height: 28px; margin: 20px auto;
  border: 3px solid var(--bg4); border-top-color: #38bdf8;
  border-radius: 50%; animation: spin 0.8s linear infinite;
}
.ble-status-line {
  text-align: center; font-family: var(--font-mono); font-size: 12px;
  color: var(--text2); padding: 8px 0;
}

.toggle { position:relative; width:44px; height:24px; flex-shrink: 0; }
.toggle input { opacity:0; width:0; height:0; }
.toggle-slider {
  position:absolute; inset:0; border-radius:12px;
  background: var(--bg4); border: 1px solid var(--border2);
  cursor:pointer; transition:.3s;
}
.toggle-slider::before {
  content:''; position:absolute;
  height:18px; width:18px; left:2px; bottom:2px;
  border-radius:50%; background:var(--text3);
  transition:.3s;
}
.toggle input:checked + .toggle-slider { background: rgba(16,185,129,0.3); border-color: var(--bat); }
.toggle input:checked + .toggle-slider::before { transform:translateX(20px); background:var(--bat2); }

.input-field {
  background: var(--bg4); border: 1px solid var(--border2);
  color: var(--text); border-radius: 6px;
  padding: 6px 12px; font-family: var(--font-mono); font-size: 13px;
  width: 100px; outline:none; transition: border-color 0.2s;
}
.input-field:focus { border-color: var(--solar); }

.select-field {
  background: var(--bg4); border: 1px solid var(--border2);
  color: var(--text); border-radius: 6px;
  padding: 8px 12px; font-family: var(--font-display); font-size: 13px;
  outline:none; cursor:pointer; transition: border-color 0.2s;
}
.select-field:focus { border-color: var(--solar); }

#cmd-response {
  margin-top: 12px; padding: 10px 14px;
  border-radius: 6px; font-family: var(--font-mono); font-size: 12px;
  display: none;
}
#cmd-response.ok  { background: rgba(34,197,94,0.15);  border: 1px solid var(--ok);     color: var(--ok);     }
#cmd-response.err { background: rgba(239,68,68,0.15);  border: 1px solid var(--danger); color: var(--danger); }

.stat-row {
  display: flex; align-items: center; justify-content: space-between;
  padding: 10px 0; border-bottom: 1px solid var(--border); font-size: 13px;
}
.stat-row:last-child { border-bottom: none; }
.stat-key { color: var(--text2); font-family: var(--font-mono); font-size: 12px; }
.stat-val { font-family: var(--font-mono); font-weight: 600; }

::-webkit-scrollbar { width: 6px; height: 6px; }
::-webkit-scrollbar-track { background: var(--bg2); }
::-webkit-scrollbar-thumb { background: var(--bg4); border-radius: 3px; }
::-webkit-scrollbar-thumb:hover { background: var(--text3); }

.loading-overlay {
  position:fixed; inset:0; z-index:1000;
  background: var(--bg);
  display:flex; flex-direction:column; align-items:center; justify-content:center;
  gap:16px; transition: opacity 0.5s;
}
.loading-overlay.hidden { opacity:0; pointer-events:none; }
.loading-spinner {
  width: 48px; height: 48px;
  border: 3px solid var(--bg4);
  border-top-color: var(--solar);
  border-radius: 50%;
  animation: spin 0.8s linear infinite;
}
@keyframes spin { to { transform: rotate(360deg); } }
.loading-text { font-family: var(--font-display); font-size: 14px; letter-spacing: 3px; color: var(--text2); text-transform: uppercase; }

@keyframes fadeUp { from { opacity:0; transform:translateY(16px); } to { opacity:1; transform:translateY(0); } }
.card { animation: fadeUp 0.4s ease both; }
.card:nth-child(1) { animation-delay: 0.05s; }
.card:nth-child(2) { animation-delay: 0.1s;  }
.card:nth-child(3) { animation-delay: 0.15s; }
.card:nth-child(4) { animation-delay: 0.2s;  }
.card:nth-child(5) { animation-delay: 0.25s; }
.card:nth-child(6) { animation-delay: 0.3s;  }

/* Cells grid */
.cells-grid {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(80px, 1fr));
  gap: 8px; margin-top: 8px;
}
.cell-item {
  background: var(--bg3); border: 1px solid var(--border);
  border-radius: 6px; padding: 8px; text-align: center;
  position: relative; overflow: hidden;
}
.cell-item.warn   { border-color: var(--warn);   }
.cell-item.danger { border-color: var(--danger);  }
.cell-num     { font-family: var(--font-mono); font-size: 10px; color: var(--text3); display: block; }
.cell-voltage { font-family: var(--font-mono); font-size: 13px; font-weight: 600; color: var(--bat2); }
.cell-item.warn   .cell-voltage { color: var(--warn);   }
.cell-item.danger .cell-voltage { color: var(--danger); }

/* ── METEO ─────────────────────────────────────────────────────── */
.weather-wrap {
  margin-top: 16px;
}
.weather-card {
  background: var(--bg2);
  border: 1px solid var(--border);
  border-top: 2px solid #38bdf8;
  border-radius: var(--radius);
  padding: 16px 20px;
  position: relative; overflow: hidden;
}
.weather-card::before {
  content:''; position:absolute; inset:0;
  background: linear-gradient(135deg, rgba(56,189,248,0.03), transparent);
  pointer-events:none;
}
.weather-header {
  display: flex; align-items: center; justify-content: space-between;
  margin-bottom: 14px; flex-wrap: wrap; gap: 8px;
}
.weather-title {
  font-family: var(--font-display); font-size: 12px; font-weight: 600;
  letter-spacing: 2px; text-transform: uppercase; color: #38bdf8;
}
.weather-updated {
  font-family: var(--font-mono); font-size: 10px; color: var(--text3);
}
.weather-now {
  display: flex; align-items: center; gap: 20px; flex-wrap: wrap;
  padding-bottom: 14px; border-bottom: 1px solid var(--border);
  margin-bottom: 14px;
}
.weather-icon-big {
  font-size: 52px; line-height: 1; filter: drop-shadow(0 0 12px rgba(56,189,248,0.3));
}
.weather-now-data { display: flex; flex-direction: column; gap: 4px; }
.weather-temp {
  font-family: var(--font-mono); font-size: 36px; font-weight: 700; color: #e2e8f0;
  line-height: 1;
}
.weather-desc {
  font-family: var(--font-display); font-size: 14px; font-weight: 600;
  letter-spacing: 1px; color: #94a3b8; text-transform: uppercase;
}
.weather-details {
  display: flex; gap: 16px; flex-wrap: wrap; margin-top: 4px;
}
.weather-det-item {
  font-family: var(--font-mono); font-size: 11px; color: var(--text2);
  display: flex; align-items: center; gap: 4px;
}
.weather-solar-bar {
  display: flex; flex-direction: column; gap: 4px; flex: 1; min-width: 160px;
}
.weather-solar-label {
  font-family: var(--font-display); font-size: 10px; letter-spacing: 1.5px;
  color: #f59e0b; text-transform: uppercase;
}
.weather-solar-track {
  height: 8px; background: var(--bg4); border-radius: 4px; overflow: hidden;
}
.weather-solar-fill {
  height: 100%; border-radius: 4px;
  background: linear-gradient(90deg, #f59e0b, #fbbf24);
  transition: width 0.8s ease;
}
.weather-solar-val {
  font-family: var(--font-mono); font-size: 11px; color: #f59e0b;
}
.weather-hourly {
  display: flex; gap: 8px; overflow-x: auto; padding-bottom: 4px;
}
.weather-hourly::-webkit-scrollbar { height: 3px; }
.weather-hourly::-webkit-scrollbar-track { background: var(--bg3); }
.weather-hourly::-webkit-scrollbar-thumb { background: var(--border2); border-radius: 2px; }
.weather-hour {
  display: flex; flex-direction: column; align-items: center; gap: 3px;
  min-width: 52px; padding: 8px 4px;
  background: var(--bg3); border-radius: 8px;
  border: 1px solid var(--border);
  transition: border-color 0.2s;
}
.weather-hour.now-hour { border-color: #38bdf8; background: rgba(56,189,248,0.06); }
.weather-hour-time { font-family: var(--font-mono); font-size: 10px; color: var(--text3); }
.weather-hour-icon { font-size: 20px; line-height: 1; }
.weather-hour-temp { font-family: var(--font-mono); font-size: 11px; color: var(--text); }
.weather-hour-rain { font-family: var(--font-mono); font-size: 10px; color: #38bdf8; }
.weather-hour-solar {
  width: 100%; height: 3px; border-radius: 2px;
  background: linear-gradient(90deg, #f59e0b, #fbbf24);
}
.weather-days {
  display: grid; grid-template-columns: repeat(auto-fill, minmax(100px, 1fr)); gap: 8px;
  margin-top: 14px;
}
.weather-day {
  display: flex; flex-direction: column; align-items: center; gap: 4px;
  padding: 10px 6px; background: var(--bg3); border-radius: 8px;
  border: 1px solid var(--border);
}
.weather-day-name { font-family: var(--font-display); font-size: 10px; letter-spacing: 1.5px; color: var(--text3); text-transform: uppercase; }
.weather-day-icon { font-size: 24px; line-height: 1; }
.weather-day-temps { font-family: var(--font-mono); font-size: 11px; color: var(--text); }
.weather-day-rain  { font-family: var(--font-mono); font-size: 10px; color: #38bdf8; }
.weather-day-solar { font-family: var(--font-mono); font-size: 10px; color: #f59e0b; }
.weather-err { font-family: var(--font-mono); font-size: 12px; color: var(--danger); padding: 12px 0; text-align: center; }
.weather-loading { font-family: var(--font-mono); font-size: 12px; color: var(--text3); padding: 12px 0; text-align: center; animation: pulse-dot 2s infinite; }
@media (max-width: 600px) {
  .weather-now { gap: 12px; }
  .weather-icon-big { font-size: 38px; }
  .weather-temp { font-size: 28px; }
}
</style>
</head>
<body>

<!-- Loading -->
<div class="loading-overlay" id="loading">
  <div class="loading-spinner"></div>
  <div class="loading-text">Inițializare SolarDash</div>
</div>

<!-- Bluetooth BMS Modal -->
<div class="ble-modal-overlay" id="ble-modal-overlay" onclick="if(event.target===this) closeBleModal()">
  <div class="ble-modal">
    <div class="ble-modal-header">
      <div class="ble-modal-title">🔵 Bluetooth BMS</div>
      <button class="ble-modal-close" onclick="closeBleModal()">✕</button>
    </div>
    <div class="ble-modal-body" id="ble-modal-body"></div>
  </div>
</div>

<!-- WiFi Provisioning Modal -->
<div class="ble-modal-overlay" id="wifi-modal-overlay" onclick="if(event.target===this) closeWifiModal()">
  <div class="ble-modal">
    <div class="ble-modal-header">
      <div class="ble-modal-title">📶 Rețea WiFi</div>
      <button class="ble-modal-close" onclick="closeWifiModal()">✕</button>
    </div>
    <div class="ble-modal-body" id="wifi-modal-body"></div>
  </div>
</div>

<!-- Header -->
<header>
  <div class="logo">
    <div class="logo-icon">⚡</div>
    SOLAR<span>DASH</span>
  </div>
  <div class="header-status">
    <div class="status-dot">
      <div class="dot" id="dot-mqtt"></div>
      <span id="mqtt-status-label" style="font-size:11px">MQTT</span>
    </div>
    <div id="server-time">--:--:--</div>
  </div>
</header>

<!-- Navigation -->
<nav>
  <button class="nav-tab active" onclick="showPage('dashboard')">📊 Dashboard</button>
  <button class="nav-tab" onclick="showPage('schema')">⚡ Schemă Flux</button>
  <button class="nav-tab" onclick="showPage('bms')">🔋 BMS Detalii</button>
  <button class="nav-tab" onclick="showPage('inverter')">🔆 Invertor</button>
  <button class="nav-tab" onclick="showPage('charts')">📈 Grafice</button>
  <button class="nav-tab" onclick="showPage('productie')">🏭 Producție</button>
  <button class="nav-tab" onclick="showPage('controls')">⚙️ Setări</button>
  <button class="nav-tab" onclick="showPage('auto')">🤖 Automatizări</button>
</nav>

<main>

<!-- ════════════════════════════════ DASHBOARD ════════════════════════════════ -->
<div class="page active" id="page-dashboard">

  <div class="grid grid-4" style="margin-bottom:16px">
    <div class="card card-solar">
      <div class="card-header">
        <div class="card-title">☀️ Putere PV</div>
        <div class="card-badge" style="color:var(--solar)" id="badge-pv-pct">0%</div>
      </div>
      <div class="metric-row">
        <div class="metric-big" id="kpi-pv">—</div><span class="metric-unit" id="kpi-pv-unit">W</span>
      </div>
      <div class="metric-sub">
        <span id="kpi-pv-v">—</span> V &nbsp;·&nbsp; <span id="kpi-pv-a">—</span> A
      </div>
    </div>

    <div class="card card-grid">
      <div class="card-header">
        <div class="card-title">🔌 Rețea</div>
        <div class="card-badge" style="color:var(--grid2)" id="badge-grid-freq">—Hz</div>
      </div>
      <div class="metric-row">
        <span id="kpi-grid-arrow" style="font-size:28px;line-height:1;margin-right:2px;transition:all 0.4s"></span>
        <div class="metric-big" id="kpi-grid">—</div><span class="metric-unit" id="kpi-grid-unit">W</span>
      </div>
      <div class="metric-sub" id="kpi-grid-status">— &nbsp;·&nbsp; <span id="kpi-grid-v">—</span> V</div>
      <div class="metric-sub" style="margin-top:4px;font-size:11px;display:flex;gap:10px;flex-wrap:wrap">
        <span style="color:#f97316">↑ azi: <span id="kpi-grid-inj-kwh" style="font-family:var(--font-mono);font-weight:700">—</span> kWh</span>
        <span style="color:var(--grid2)">↓ azi: <span id="kpi-grid-imp-kwh" style="font-family:var(--font-mono);font-weight:700">—</span> kWh</span>
      </div>
    </div>

    <div class="card card-bat">
      <div class="card-header">
        <div class="card-title">🔋 Baterie</div>
        <div class="card-badge" style="color:var(--bat2)" id="badge-soc">— %</div>
      </div>
      <div class="metric-row">
        <div class="metric-big" id="kpi-bat">—</div><span class="metric-unit" id="kpi-bat-unit">W</span>
      </div>
      <div class="metric-sub">
        <span id="kpi-bat-v">—</span> V &nbsp;·&nbsp; <span id="kpi-bat-a">—</span> A
      </div>
    </div>

    <div class="card card-load">
      <div class="card-header">
        <div class="card-title">💡 Consum</div>
        <div class="card-badge" style="color:var(--load2)" id="badge-load-pct">0%</div>
      </div>
      <div class="metric-row">
        <div class="metric-big" id="kpi-load">—</div><span class="metric-unit" id="kpi-load-unit">W</span>
      </div>
      <div class="metric-sub" id="kpi-mode-str">—</div>
    </div>
  </div>

  <div class="grid grid-3" style="margin-bottom:16px">
    <div class="card card-bat">
      <div class="card-header"><div class="card-title">🔋 Stare Baterie</div></div>
      <div class="soc-ring-wrap">
        <div class="soc-ring-container">
          <svg class="soc-ring-svg" viewBox="0 0 148 148">
            <circle class="soc-track" cx="74" cy="74" r="65"/>
            <circle class="soc-fill" id="soc-ring" cx="74" cy="74" r="65"/>
          </svg>
          <div class="soc-center">
            <div class="soc-pct" id="soc-pct" style="color:var(--bat2)">—%</div>
            <div class="soc-label">SOC</div>
          </div>
        </div>
        <div class="soc-details">
          <div class="soc-row"><span class="soc-row-label">TENSIUNE</span><span class="soc-row-val" id="bms-voltage-d">—</span></div>
          <div class="soc-row"><span class="soc-row-label">CURENT</span><span class="soc-row-val" id="bms-current-d">—</span></div>
          <div class="soc-row"><span class="soc-row-label">PUTERE</span><span class="soc-row-val" id="bms-power-d">—</span></div>
          <div class="soc-row"><span class="soc-row-label">CAPAC.</span><span class="soc-row-val" id="bms-cap-d">—</span></div>
          <div class="soc-row"><span class="soc-row-label">DELTA V</span><span class="soc-row-val" id="bms-delta-d">—</span></div>
          <div class="soc-row"><span class="soc-row-label">CICLURI</span><span class="soc-row-val" id="bms-cycles-d">—</span></div>
        </div>
      </div>
    </div>

    <div class="card col-span-2">
      <div class="card-header">
        <div class="card-title">📈 Putere Live (2 min)</div>
        <div class="card-badge">AUTO-REFRESH</div>
      </div>
      <div class="chart-wrap"><canvas id="chart-live-power"></canvas></div>
    </div>
  </div>

  <div class="grid grid-3">
    <div class="card">
      <div class="card-header"><div class="card-title">🌡️ Temperaturi BMS</div></div>
      <div class="temp-bar-wrap" id="temp-bars">
        <div class="temp-row">
          <span class="temp-label">Celule 1</span>
          <div class="temp-bar-bg"><div class="temp-bar-fill" id="tb-1" style="width:0%"></div></div>
          <span class="temp-val" id="tv-1">—°C</span>
        </div>
        <div class="temp-row">
          <span class="temp-label">Celule 2</span>
          <div class="temp-bar-bg"><div class="temp-bar-fill" id="tb-2" style="width:0%"></div></div>
          <span class="temp-val" id="tv-2">—°C</span>
        </div>
        <div class="temp-row">
          <span class="temp-label">MOS</span>
          <div class="temp-bar-bg"><div class="temp-bar-fill" id="tb-mos" style="width:0%"></div></div>
          <span class="temp-val" id="tv-mos">—°C</span>
        </div>
        <div class="temp-row">
          <span class="temp-label">Invertor</span>
          <div class="temp-bar-bg"><div class="temp-bar-fill" id="tb-inv" style="width:0%"></div></div>
          <span class="temp-val" id="tv-inv">—°C</span>
        </div>
      </div>
    </div>

    <div class="card">
      <div class="card-header">
        <div class="card-title">⚠️ Alarme Active</div>
        <div class="card-badge" id="alarm-count">0</div>
      </div>
      <div class="alarm-list" id="alarm-list">
        <div class="no-alarms">✓ Sistem OK — Nicio alarmă</div>
      </div>
    </div>

    <div class="card">
      <div class="card-header"><div class="card-title">🔧 Status Sistem</div></div>
      <div>
        <div class="stat-row"><span class="stat-key">Mod Invertor</span><span class="stat-val" id="s-mode">—</span></div>
        <div class="stat-row"><span class="stat-key">Încărcare SCC</span><span class="stat-val" id="s-chg-scc">—</span></div>
        <div class="stat-row"><span class="stat-key">Încărcare AC</span><span class="stat-val" id="s-chg-ac">—</span></div>
        <div class="stat-row"><span class="stat-key">Balansare BMS</span><span class="stat-val" id="s-balance">—</span></div>
        <div class="stat-row"><span class="stat-key">Switch Încărcare</span><span class="stat-val" id="s-chsw">—</span></div>
        <div class="stat-row"><span class="stat-key">Switch Descărcare</span><span class="stat-val" id="s-disw">—</span></div>
      </div>
    </div>
  </div>
</div>

<!-- ════════════════════════════════ SCHEMA FLUX ════════════════════════════════ -->
<div class="page" id="page-schema">
  <div class="card" style="padding:24px">
    <div class="card-header">
      <div class="card-title">⚡ Schemă Flux Energie în Timp Real</div>
      <div class="card-badge" id="schema-mode-badge">—</div>
    </div>
    <div class="schema-wrap">
      <svg class="schema-svg" viewBox="0 0 860 440" id="schema-svg" preserveAspectRatio="xMidYMid meet">
        <defs>
          <!-- Marker săgeată solar (galben) -->
          <marker id="arr-solar" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto">
            <path d="M1 2L8 5L1 8" fill="none" stroke="#f59e0b" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"/>
          </marker>
          <!-- Marker săgeată baterie descărcare (verde deschis) -->
          <marker id="arr-bat-dis" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto">
            <path d="M1 2L8 5L1 8" fill="none" stroke="#34d399" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"/>
          </marker>
          <!-- Marker săgeată baterie încărcare (verde) -->
          <marker id="arr-bat-chg" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto">
            <path d="M1 2L8 5L1 8" fill="none" stroke="#10b981" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"/>
          </marker>
          <!-- Marker săgeată import rețea (albastru) -->
          <marker id="arr-grid-in" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto">
            <path d="M1 2L8 5L1 8" fill="none" stroke="#3b82f6" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"/>
          </marker>
          <!-- Marker săgeată injecție rețea (portocaliu) -->
          <marker id="arr-inject" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto">
            <path d="M1 2L8 5L1 8" fill="none" stroke="#f97316" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"/>
          </marker>
          <!-- Marker săgeată consum (violet) -->
          <marker id="arr-load" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto">
            <path d="M1 2L8 5L1 8" fill="none" stroke="#8b5cf6" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"/>
          </marker>
        </defs>

        <!-- Background -->
        <rect width="860" height="440" fill="#0b1120" rx="10"/>

        <!--
          NODURI:
            PV:      rect(20,30,190×120)   centru dreapta: (210, 90)
            BAT:     rect(20,300,190×120)  centru dreapta: (210, 360)
            INV:     rect(335,160,190×120) stânga: (335,220) dreapta: (525,220) sus: (430,160)
            REȚEA:   rect(650,30,190×120)  centru stânga: (650, 90)
            CONSUM:  rect(650,300,190×120) centru stânga: (650, 360)

          TRASEE (conform screenshot — linii albe cu colțuri):

          1. PV → INV:     diagonal direct (210,90) → (335,220)
          2. BAT ↔ INV:    diagonal direct (210,360) ↔ (335,220)  [2 linii separate offset]
          3. INV → REȚEA+CONSUM:
               Din dreapta INV (525,220) → punct comun (587,220)
               Ramură sus:   (587,220) → (587,90)  → (650,90)  [spre REȚEA]
               Ramură jos:   (587,220) → (587,360) → (650,360) [spre CONSUM]
          4. REȚEA → INV:  același traseu invers, linie offset
        -->

        <!-- ═══ LINII ANIMATE (fără track-uri vizibile în idle) ═══ -->

        <!-- 1. PV → INV  (L drept: PV(210,90) → cot(308,90) → vertical → INV(335,214)) -->
        <polyline id="fd-pv-inv"
                  points="210,90 308,90 308,214 335,214"
                  class="flow-dots flow-off" fill="none"
                  stroke="#f59e0b" stroke-width="3" opacity="0.9"
                  stroke-linecap="round" stroke-linejoin="round"
                  marker-end="url(#arr-solar)"/>

        <!-- 2a. BAT → INV  (L descărcare: BAT(210,360) → cot(308,360) → vertical → INV(335,226)) -->
        <polyline id="fd-bat-inv"
                  points="210,360 308,360 308,226 335,226"
                  class="flow-dots flow-off" fill="none"
                  stroke="#34d399" stroke-width="3" opacity="0.9"
                  stroke-linecap="round" stroke-linejoin="round"
                  marker-end="url(#arr-bat-dis)"/>

        <!-- 2b. INV → BAT  (L încărcare offset: INV(335,220) → cot(302,220) → vertical → BAT(210,354)) -->
        <polyline id="fd-inv-bat"
                  points="335,220 302,220 302,354 210,354"
                  class="flow-dots flow-off" fill="none"
                  stroke="#10b981" stroke-width="3" opacity="0.9"
                  stroke-linecap="round" stroke-linejoin="round"
                  marker-end="url(#arr-bat-chg)"/>
        <!-- 3. REȚEA → INV  (L invers: REȚEA → cotitură → INV, offset +6px față de injecție) -->
        <!-- Traseul: (650,84) → (596,84) → (596,214) → (525,214) -->
        <polyline id="fd-grid-inv"
                  points="650,84 596,84 596,214 525,214"
                  class="flow-dots flow-off" fill="none"
                  stroke="#3b82f6" stroke-width="3" opacity="0.9"
                  marker-end="url(#arr-grid-in)"/>

        <!-- 4. INV → REȚEA  (L: INV → cotitură → REȚEA, offset -6px față de import) -->
        <!-- Traseul: (525,226) → (584,226) → (584,96) → (650,96) -->
        <polyline id="fd-inv-grid"
                  points="525,226 584,226 584,96 650,96"
                  class="flow-dots flow-off" fill="none"
                  stroke="#f97316" stroke-width="3" opacity="0.9"
                  marker-end="url(#arr-inject)"/>

        <!-- 5. INV → CONSUM  (L: INV → cotitură → CONSUM) -->
        <!-- Traseul: (525,220) → (590,220) → (590,360) → (650,360) -->
        <polyline id="fd-inv-load"
                  points="525,220 590,220 590,360 650,360"
                  class="flow-dots flow-off" fill="none"
                  stroke="#8b5cf6" stroke-width="3" opacity="0.9"
                  marker-end="url(#arr-load)"/>

        <!-- ═══════════════════════ NOD: PANOURI PV ═══════════════════════ -->
        <g class="schema-node">
          <rect x="20" y="30" width="190" height="120" rx="4" fill="#0f1c0d" stroke="#f59e0b" stroke-width="1.5"/>
          <rect x="20" y="30" width="190" height="26" rx="4" fill="#f59e0b" opacity="0.15"/>
          <line x1="20" y1="56" x2="210" y2="56" stroke="#f59e0b" stroke-width="0.5" opacity="0.4"/>
          <text x="115" y="48" text-anchor="middle" fill="#f59e0b" font-family="Rajdhani,sans-serif" font-size="12" font-weight="700" letter-spacing="2">PANOURI PV</text>
          <text x="115" y="82" text-anchor="middle" fill="#fbbf24" font-family="JetBrains Mono" font-size="26" font-weight="700" id="schema-pv-power">— W</text>
          <text x="115" y="106" text-anchor="middle" fill="#94a3b8" font-family="JetBrains Mono" font-size="12" id="schema-pv-vi">—V / —A</text>
          <text x="115" y="124" text-anchor="middle" fill="#4b5563" font-family="JetBrains Mono" font-size="10" id="schema-pv2-label">—</text>
        </g>

        <!-- ═══════════════════════ NOD: BATERIE ═══════════════════════ -->
        <g class="schema-node">
          <rect x="20" y="300" width="190" height="120" rx="4" fill="#0d1a14" stroke="#10b981" stroke-width="1.5" id="bat-node-rect"/>
          <rect x="20" y="300" width="190" height="26" rx="4" fill="#10b981" opacity="0.15" id="bat-node-bar"/>
          <line x1="20" y1="326" x2="210" y2="326" stroke="#10b981" stroke-width="0.5" opacity="0.4"/>
          <text x="115" y="318" text-anchor="middle" fill="#10b981" font-family="Rajdhani,sans-serif" font-size="12" font-weight="700" letter-spacing="2">BATERIE</text>
          <text x="115" y="348" text-anchor="middle" fill="#34d399" font-family="JetBrains Mono" font-size="26" font-weight="700" id="schema-soc">—%</text>
          <text x="115" y="372" text-anchor="middle" fill="#e2e8f0" font-family="JetBrains Mono" font-size="12" id="schema-bat-v">— V</text>
          <text x="115" y="390" text-anchor="middle" fill="#94a3b8" font-family="JetBrains Mono" font-size="11" id="schema-bat-a">— A</text>
          <text x="115" y="406" text-anchor="middle" fill="#4b5563" font-family="JetBrains Mono" font-size="10" id="schema-bat-rem">— Ah</text>
        </g>

        <!-- ═══════════════════════ NOD: INVERTOR (centru) ═══════════════════════ -->
        <g class="schema-node">
          <rect x="335" y="160" width="190" height="120" rx="4" fill="#0c1a18" stroke="#34d399" stroke-width="2"/>
          <rect x="335" y="160" width="190" height="26" rx="4" fill="#10b981" opacity="0.2"/>
          <line x1="335" y1="186" x2="525" y2="186" stroke="#10b981" stroke-width="0.5" opacity="0.4"/>
          <text x="430" y="178" text-anchor="middle" fill="#34d399" font-family="Rajdhani,sans-serif" font-size="13" font-weight="700" letter-spacing="3">⚡ INVERTOR</text>
          <text x="430" y="210" text-anchor="middle" fill="#10b981" font-family="Rajdhani,sans-serif" font-size="13" font-weight="600" id="schema-inv-mode">—</text>
          <text x="430" y="232" text-anchor="middle" fill="#e2e8f0" font-family="JetBrains Mono" font-size="11" id="schema-inv-temp">—°C</text>
          <text x="430" y="252" text-anchor="middle" fill="#4b5563" font-family="JetBrains Mono" font-size="10" id="schema-bus-v">BUS: — V</text>
          <!-- LED status -->
          <circle cx="358" cy="174" r="4" fill="#10b981" id="schema-led-bms" opacity="0.7"/>
          <circle cx="374" cy="174" r="4" fill="#f59e0b" id="schema-led-pv"  opacity="0.7"/>
          <circle cx="390" cy="174" r="4" fill="#3b82f6" id="schema-led-ac"  opacity="0.4"/>
        </g>

        <!-- ═══════════════════════ NOD: REȚEA ═══════════════════════ -->
        <g class="schema-node" id="node-grid">
          <rect x="650" y="30" width="190" height="120" rx="4" fill="#0d1422" stroke="#3b82f6" stroke-width="1.5" id="grid-node-rect"/>
          <rect x="650" y="30" width="190" height="26" rx="4" fill="#3b82f6" opacity="0.15" id="grid-node-bar"/>
          <line x1="650" y1="56" x2="840" y2="56" stroke="#3b82f6" stroke-width="0.5" opacity="0.4"/>
          <text x="745" y="48" text-anchor="middle" fill="#3b82f6" font-family="Rajdhani,sans-serif" font-size="12" font-weight="700" letter-spacing="2" id="schema-grid-label">↑ REȚEA</text>
          <text x="745" y="82" text-anchor="middle" fill="#60a5fa" font-family="JetBrains Mono" font-size="22" font-weight="700" id="schema-grid-power">— W</text>
          <text x="745" y="104" text-anchor="middle" fill="#94a3b8" font-family="JetBrains Mono" font-size="11" id="schema-grid-direction">—</text>
          <text x="745" y="120" text-anchor="middle" fill="#4b5563" font-family="JetBrains Mono" font-size="10" id="schema-grid-freq">— Hz</text>
          <text x="745" y="134" text-anchor="middle" fill="#4b5563" font-family="JetBrains Mono" font-size="10" id="schema-grid-v">— V</text>
        </g>

        <!-- ═══════════════════════ NOD: CONSUM ═══════════════════════ -->
        <g class="schema-node">
          <rect x="650" y="300" width="190" height="120" rx="4" fill="#110f1e" stroke="#8b5cf6" stroke-width="1.5"/>
          <rect x="650" y="300" width="190" height="26" rx="4" fill="#8b5cf6" opacity="0.15"/>
          <line x1="650" y1="326" x2="840" y2="326" stroke="#8b5cf6" stroke-width="0.5" opacity="0.4"/>
          <text x="745" y="318" text-anchor="middle" fill="#8b5cf6" font-family="Rajdhani,sans-serif" font-size="12" font-weight="700" letter-spacing="2">CONSUM</text>
          <text x="745" y="350" text-anchor="middle" fill="#a78bfa" font-family="JetBrains Mono" font-size="26" font-weight="700" id="schema-load-w">— W</text>
          <text x="745" y="374" text-anchor="middle" fill="#e2e8f0" font-family="JetBrains Mono" font-size="12" id="schema-load-pct">—%</text>
          <text x="745" y="392" text-anchor="middle" fill="#94a3b8" font-family="JetBrains Mono" font-size="11" id="schema-ac-out">— V AC</text>
          <text x="745" y="408" text-anchor="middle" fill="#4b5563" font-family="JetBrains Mono" font-size="10" id="schema-load-va">— VA</text>
        </g>

        <!-- Elemente invizibile pentru compatibilitate JS -->
        <text id="bat-soc-bar-schema" x="0" y="0" opacity="0"/>
        <text id="bat-cell-bar-schema" x="0" y="0" opacity="0"/>
        <text id="schema-soc-pct" x="0" y="0" opacity="0"/>
        <text id="schema-inv-mode-lcd" x="0" y="0" opacity="0"/>
        <text id="schema-bus-v-lcd" x="0" y="0" opacity="0"/>
        <text id="schema-inv-temp-lcd" x="0" y="0" opacity="0"/>
        <text id="schema-pv2" x="0" y="0" opacity="0"/>
      </svg>
    </div>


    </div>

    <!-- ════ METEO — locație dinamică din Configurare Sistem Solar ════ -->
    <div class="weather-wrap">
      <div class="weather-card">
        <div class="weather-header">
          <div class="weather-title">🌤️ Meteo &amp; Estimativ Solar — <span id="wx-location-name">Curtișoara, Olt</span></div>
          <div class="weather-updated" id="wx-updated">se încarcă…</div>
        </div>
        <!-- Starea actuală -->
        <div class="weather-now">
          <div class="weather-icon-big" id="wx-icon-now">⏳</div>
          <div class="weather-now-data">
            <div class="weather-temp"><span id="wx-temp-now">—</span>°C</div>
            <div class="weather-desc" id="wx-desc-now">—</div>
            <div class="weather-details">
              <span class="weather-det-item">💧 <span id="wx-humid">—</span>%</span>
              <span class="weather-det-item">💨 <span id="wx-wind">—</span> km/h</span>
              <span class="weather-det-item">☁️ <span id="wx-cloud">—</span>%</span>
              <span class="weather-det-item">🌧️ <span id="wx-precip-now">—</span> mm</span>
            </div>
          </div>
          <!-- Bară radiatia solara acum -->
          <div class="weather-solar-bar" style="margin-left:auto">
            <div class="weather-solar-label">☀ Radiație solară</div>
            <div class="weather-solar-track">
              <div class="weather-solar-fill" id="wx-solar-bar" style="width:0%"></div>
            </div>
            <div class="weather-solar-val"><span id="wx-solar-now">—</span> W/m²</div>
            <div style="margin-top:6px">
              <div class="weather-solar-label" style="color:#34d399">⚡ Estimat PV azi</div>
              <div style="font-family:var(--font-mono);font-size:13px;font-weight:700;color:#34d399" id="wx-pv-est-today">— kWh</div>
              <div style="font-family:var(--font-mono);font-size:11px;color:#34d399;opacity:0.7;margin-top:2px" id="wx-pv-now-w">— W estimat acum</div>
            </div>
          </div>
        </div>

        <!-- Prognoză orară (următoarele 24h) -->
        <div style="margin-bottom:10px">
          <div style="font-family:var(--font-display);font-size:10px;letter-spacing:1.5px;color:var(--text3);margin-bottom:8px">PROGNOZĂ ORARĂ — URMĂTOARELE 24H</div>
          <div class="weather-hourly" id="wx-hourly">
            <div class="weather-loading">Se încarcă prognoza orară…</div>
          </div>
        </div>

        <!-- Prognoză zilnică (7 zile) -->
        <div>
          <div style="font-family:var(--font-display);font-size:10px;letter-spacing:1.5px;color:var(--text3);margin-bottom:8px">PROGNOZĂ 7 ZILE</div>
          <div class="weather-days" id="wx-days">
            <div class="weather-loading">Se încarcă prognoza…</div>
          </div>
        </div>
      </div>
    </div>
  </div>
</div>

<!-- ════════════════════════════════ BMS DETALII ════════════════════════════════ -->
<div class="page" id="page-bms">
  <div class="grid grid-2" style="margin-bottom:16px">
    <div class="card card-bat">
      <div class="card-header">
        <div class="card-title">🔋 Parametri Pachet</div>
        <div class="card-badge" id="bms-ts">—</div>
      </div>
      <div>
        <div class="stat-row"><span class="stat-key">Tensiune Pachet</span><span class="stat-val" id="b-voltage">—</span></div>
        <div class="stat-row"><span class="stat-key">Curent</span><span class="stat-val" id="b-current">—</span></div>
        <div class="stat-row"><span class="stat-key">Putere</span><span class="stat-val" id="b-power">—</span></div>
        <div class="stat-row"><span class="stat-key">SOC</span><span class="stat-val" id="b-soc">—</span></div>
        <div class="stat-row"><span class="stat-key">Capacitate Rămasa</span><span class="stat-val" id="b-cap-rem">—</span></div>
        <div class="stat-row"><span class="stat-key">Capacitate Nominală</span><span class="stat-val" id="b-cap-nom">—</span></div>
        <div class="stat-row"><span class="stat-key">Cicluri</span><span class="stat-val" id="b-cycles">—</span></div>
        <div class="stat-row"><span class="stat-key">Capacitate Totală Cicluri</span><span class="stat-val" id="b-cycle-cap">—</span></div>
      </div>
    </div>

    <div class="card">
      <div class="card-header"><div class="card-title">🌡️ Temperaturi & Protecții</div></div>
      <div>
        <div class="stat-row"><span class="stat-key">Temp. Celule 1</span><span class="stat-val" id="b-t1">—</span></div>
        <div class="stat-row"><span class="stat-key">Temp. Celule 2</span><span class="stat-val" id="b-t2">—</span></div>
        <div class="stat-row"><span class="stat-key">Temp. MOS</span><span class="stat-val" id="b-tmos">—</span></div>
        <div class="stat-row"><span class="stat-key">Balansare activă</span><span class="stat-val" id="b-bal">—</span></div>
        <div class="stat-row"><span class="stat-key">Curent balansare</span><span class="stat-val" id="b-bal-cur">—</span></div>
        <div class="stat-row"><span class="stat-key">OVP (supratensiune)</span><span class="stat-val" id="b-ovp">—</span></div>
        <div class="stat-row"><span class="stat-key">UVP (subtensiune)</span><span class="stat-val" id="b-uvp">—</span></div>
      </div>
    </div>
  </div>

  <div class="card">
    <div class="card-header">
      <div class="card-title">⚡ Tensiuni Celule</div>
      <div style="display:flex;gap:16px;font-family:var(--font-mono);font-size:12px">
        <span>MIN: <span id="cell-min" style="color:var(--danger)">—</span> V</span>
        <span>AVG: <span id="cell-avg" style="color:var(--bat2)">—</span> V</span>
        <span>MAX: <span id="cell-max" style="color:var(--solar)">—</span> V</span>
        <span>Δ: <span id="cell-delta" style="color:var(--warn)">—</span> V</span>
      </div>
    </div>
    <div class="cells-grid" id="cells-grid"></div>
  </div>

  <div class="card" style="margin-top:16px">
    <div class="card-header"><div class="card-title">📊 Grafic Tensiuni Celule</div></div>
    <div class="chart-wrap"><canvas id="chart-cells" style="max-height:180px"></canvas></div>
  </div>
</div>

<!-- ════════════════════════════════ INVERTOR ════════════════════════════════ -->
<div class="page" id="page-inverter">
  <div class="grid grid-3" style="margin-bottom:16px">
    <div class="card card-solar">
      <div class="card-header"><div class="card-title">☀️ Intrare PV (Dual MPPT)</div></div>
      <div class="stat-row"><span class="stat-key">Putere totală PV</span><span class="stat-val" id="i-pv-w">—</span></div>
      <div class="stat-row" style="border-top:1px solid var(--border);margin-top:4px;padding-top:4px">
        <span class="stat-key" style="color:var(--solar)">MPPT1 — Tensiune</span><span class="stat-val" id="i-pv-v">—</span></div>
      <div class="stat-row"><span class="stat-key" style="color:var(--solar)">MPPT1 — Curent</span><span class="stat-val" id="i-pv-a">—</span></div>
      <div class="stat-row"><span class="stat-key" style="color:var(--solar)">MPPT1 — Putere</span><span class="stat-val" id="i-pv1-w">—</span></div>
      <div class="stat-row" style="border-top:1px solid var(--border);margin-top:4px;padding-top:4px">
        <span class="stat-key" style="color:var(--solar2)">MPPT2 — Tensiune</span><span class="stat-val" id="i-pv2-v">—</span></div>
      <div class="stat-row"><span class="stat-key" style="color:var(--solar2)">MPPT2 — Curent</span><span class="stat-val" id="i-pv2-a">—</span></div>
      <div class="stat-row"><span class="stat-key" style="color:var(--solar2)">MPPT2 — Putere</span><span class="stat-val" id="i-pv2-w">—</span></div>
      <div class="stat-row" style="border-top:1px solid var(--border);margin-top:4px;padding-top:4px">
        <span class="stat-key">Tensiune SCC bat.</span><span class="stat-val" id="i-scc-v">—</span></div>
    </div>

    <div class="card card-grid">
      <div class="card-header"><div class="card-title">🔌 Rețea AC</div></div>
      <div class="stat-row"><span class="stat-key">Tensiune intrare</span><span class="stat-val" id="i-grid-v">—</span></div>
      <div class="stat-row"><span class="stat-key">Frecvență</span><span class="stat-val" id="i-grid-f">—</span></div>
      <div class="stat-row"><span class="stat-key">Tensiune ieșire AC</span><span class="stat-val" id="i-out-v">—</span></div>
      <div class="stat-row"><span class="stat-key">Frecvență ieșire</span><span class="stat-val" id="i-out-f">—</span></div>
      <div class="stat-row"><span class="stat-key">Bus DC</span><span class="stat-val" id="i-bus-v">—</span></div>
    </div>

    <div class="card card-load">
      <div class="card-header"><div class="card-title">💡 Sarcină & Mod</div></div>
      <div class="stat-row"><span class="stat-key">Putere activă</span><span class="stat-val" id="i-load-w">—</span></div>
      <div class="stat-row"><span class="stat-key">Putere aparentă</span><span class="stat-val" id="i-load-va">—</span></div>
      <div class="stat-row"><span class="stat-key">Sarcină %</span><span class="stat-val" id="i-load-pct">—</span></div>
      <div class="stat-row"><span class="stat-key">Temperatură</span><span class="stat-val" id="i-temp">—</span></div>
      <div class="stat-row"><span class="stat-key">Mod curent</span><span class="stat-val" id="i-mode">—</span></div>
    </div>
  </div>

  <div class="grid grid-2">
    <div class="card card-bat">
      <div class="card-header"><div class="card-title">🔋 Baterie (din Invertor)</div></div>
      <div class="stat-row"><span class="stat-key">Tensiune</span><span class="stat-val" id="i-bat-v">—</span></div>
      <div class="stat-row"><span class="stat-key">Curent încărcare</span><span class="stat-val" id="i-bat-chg">—</span></div>
      <div class="stat-row"><span class="stat-key">Curent descărcare</span><span class="stat-val" id="i-bat-dis">—</span></div>
      <div class="stat-row"><span class="stat-key">Capacitate %</span><span class="stat-val" id="i-bat-cap">—</span></div>
      <div class="stat-row"><span class="stat-key">Încărcare SCC</span><span class="stat-val" id="i-chg-scc">—</span></div>
      <div class="stat-row"><span class="stat-key">Încărcare AC</span><span class="stat-val" id="i-chg-ac">—</span></div>
    </div>

    <div class="card">
      <div class="card-header"><div class="card-title">⚠️ Avertizări Invertor</div></div>
      <div id="inv-warnings-list"><div class="no-alarms">✓ Nicio avertizare</div></div>
    </div>
  </div>
</div>

<!-- ════════════════════════════════ GRAFICE ════════════════════════════════ -->
<div class="page" id="page-charts">
  <div style="display:flex;align-items:center;gap:12px;margin-bottom:16px">
    <span style="font-family:var(--font-display);font-size:13px;color:var(--text2)">Perioadă:</span>
    <select class="select-field" id="chart-hours" onchange="loadHistoryCharts()">
      <option value="2">Ultimele 2 ore</option>
      <option value="6">Ultimele 6 ore</option>
      <option value="24" selected>Ultimele 24 ore</option>
      <option value="72">Ultimele 3 zile</option>
      <option value="168">Ultimele 7 zile</option>
    </select>
    <button class="btn btn-solar" onclick="loadHistoryCharts()">Actualizează</button>
  </div>

  <div class="grid grid-2">
    <div class="card col-span-2">
      <div class="card-header"><div class="card-title">☀️ Putere PV & Consum</div></div>
      <div class="chart-wrap"><canvas id="chart-pv-load" style="max-height:220px"></canvas></div>
    </div>
    <div class="card">
      <div class="card-header"><div class="card-title">🔋 SOC Baterie</div></div>
      <div class="chart-wrap"><canvas id="chart-soc" style="max-height:200px"></canvas></div>
    </div>
    <div class="card">
      <div class="card-header"><div class="card-title">⚡ Tensiune & Curent Baterie</div></div>
      <div class="chart-wrap"><canvas id="chart-bat-vi" style="max-height:200px"></canvas></div>
    </div>
    <div class="card">
      <div class="card-header"><div class="card-title">🌡️ Temperaturi</div></div>
      <div class="chart-wrap"><canvas id="chart-temps" style="max-height:200px"></canvas></div>
    </div>
    <div class="card">
      <div class="card-header"><div class="card-title">🔌 Tensiune Rețea</div></div>
      <div class="chart-wrap"><canvas id="chart-grid" style="max-height:200px"></canvas></div>
    </div>
  </div>
</div>

<!-- ════════════════════════════════ PRODUCȚIE ════════════════════════════════ -->
<div class="page" id="page-productie">
  <div style="display:flex;gap:12px;align-items:center;margin-bottom:18px;flex-wrap:wrap">
    <span style="font-family:var(--font-display);font-size:13px;color:var(--text2)">Perioadă grafic:</span>
    <select class="select-field" id="prod-days" onchange="loadProductieData()">
      <option value="7">Ultimele 7 zile</option>
      <option value="14">Ultimele 14 zile</option>
      <option value="30" selected>Ultimele 30 zile</option>
    </select>
    <button class="btn btn-solar" onclick="loadProductieData()">Actualizează</button>
  </div>

  <!-- Titlu secțiune -->
  <div style="text-align:center;margin-bottom:16px">
    <span style="font-family:var(--font-display);font-size:11px;letter-spacing:3px;color:var(--text3);text-transform:uppercase">Stocare &amp; Export Energie</span>
  </div>

  <!-- Cele 2 casete principale -->
  <div style="display:flex;gap:16px;justify-content:center;align-items:flex-start;flex-wrap:wrap;margin-bottom:24px">

    <!-- ══ CASETA BATERIE ══ -->
    <div class="card" style="flex:1;min-width:240px;max-width:400px;padding:16px 14px 18px">
      <div style="font-family:var(--font-display);font-size:11px;letter-spacing:2.5px;color:var(--text3);text-transform:uppercase;text-align:center;margin-bottom:4px">🔋 Stocare Baterie</div>
      <div style="display:flex;flex-direction:column;align-items:center;gap:8px">

      <svg id="svg-bat3d" viewBox="0 0 220 300" xmlns="http://www.w3.org/2000/svg" style="width:min(200px,85%);filter:drop-shadow(0 8px 24px rgba(0,0,0,0.5))">
        <defs>
          <linearGradient id="bg-bat-face" x1="0%" y1="0%" x2="100%" y2="0%">
            <stop offset="0%"   stop-color="#1e3a2f"/>
            <stop offset="50%"  stop-color="#22543d"/>
            <stop offset="100%" stop-color="#1a3028"/>
          </linearGradient>
          <linearGradient id="bg-bat-fill" x1="0%" y1="100%" x2="0%" y2="0%">
            <stop offset="0%"   stop-color="#16a34a"/>
            <stop offset="100%" stop-color="#34d399"/>
          </linearGradient>
          <linearGradient id="bg-bat-top" x1="0%" y1="0%" x2="100%" y2="100%">
            <stop offset="0%"   stop-color="#2d6a4f"/>
            <stop offset="100%" stop-color="#1b4332"/>
          </linearGradient>
          <linearGradient id="bg-bat-side" x1="0%" y1="0%" x2="100%" y2="0%">
            <stop offset="0%"   stop-color="#1b4332"/>
            <stop offset="100%" stop-color="#0f2d22"/>
          </linearGradient>
          <clipPath id="bat-fill-clip">
            <rect id="bat-fill-rect" x="28" y="60" width="136" height="198" rx="2"/>
          </clipPath>
          <filter id="bat-glow">
            <feGaussianBlur stdDeviation="3" result="blur"/>
            <feMerge><feMergeNode in="blur"/><feMergeNode in="SourceGraphic"/></feMerge>
          </filter>
        </defs>
        <ellipse cx="120" cy="292" rx="68" ry="8" fill="rgba(0,0,0,0.35)"/>
        <polygon points="164,60 200,42 200,240 164,258" fill="url(#bg-bat-side)" stroke="#0f2d22" stroke-width="0.5"/>
        <polygon points="28,60 164,60 200,42 64,42" fill="url(#bg-bat-top)" stroke="#2d6a4f" stroke-width="0.5"/>
        <rect x="28" y="60" width="136" height="198" rx="3" fill="url(#bg-bat-face)" stroke="#16a34a" stroke-width="1"/>
        <rect x="28" y="60" width="136" height="198" rx="3" fill="url(#bg-bat-fill)" clip-path="url(#bat-fill-clip)" id="bat-soc-fill" opacity="0.85"/>
        <line x1="28" y1="126" x2="164" y2="126" stroke="rgba(255,255,255,0.07)" stroke-width="0.8"/>
        <line x1="28" y1="159" x2="164" y2="159" stroke="rgba(255,255,255,0.07)" stroke-width="0.8"/>
        <line x1="28" y1="192" x2="164" y2="192" stroke="rgba(255,255,255,0.07)" stroke-width="0.8"/>
        <line x1="28" y1="225" x2="164" y2="225" stroke="rgba(255,255,255,0.07)" stroke-width="0.8"/>
        <rect x="34" y="66" width="124" height="186" rx="2" fill="none" stroke="rgba(52,211,153,0.15)" stroke-width="1"/>
        <rect x="80" y="48" width="32" height="14" rx="3" fill="#2d6a4f" stroke="#34d399" stroke-width="1"/>
        <rect x="86" y="42" width="8" height="8" rx="1.5" fill="#34d399"/>
        <rect x="98" y="42" width="8" height="8" rx="1.5" fill="#34d399"/>
        <text id="bat3d-soc-pct" x="96" y="162" text-anchor="middle" fill="#d1fae5"
              font-family="JetBrains Mono, monospace" font-size="38" font-weight="700"
              filter="url(#bat-glow)">—%</text>
        <text x="96" y="178" text-anchor="middle" fill="rgba(209,250,229,0.6)"
              font-family="JetBrains Mono, monospace" font-size="10">SOC</text>
        <text id="bat3d-kwh" x="96" y="214" text-anchor="middle" fill="#34d399"
              font-family="JetBrains Mono, monospace" font-size="17" font-weight="600">— kWh</text>
        <text x="96" y="228" text-anchor="middle" fill="rgba(209,250,229,0.5)"
              font-family="JetBrains Mono, monospace" font-size="9">rămaşi</text>
        <rect x="164" y="60" width="8" height="198" rx="2" fill="rgba(0,0,0,0.3)"/>
        <rect id="bat3d-side-bar" x="164" y="258" width="8" height="0" rx="2" fill="#34d399" opacity="0.7"/>
        <rect x="28" y="60" width="136" height="198" rx="3" fill="none"
              id="bat3d-charge-glow" stroke="#34d399" stroke-width="0" opacity="0"/>
      </svg>

      <!-- kWh azi + total baterie (sub SVG, simetric cu stalp) -->
      <div style="text-align:center;display:flex;flex-direction:column;gap:2px">
        <span id="bat-kwh-today-chg-ext" style="font-family:'JetBrains Mono',monospace;font-size:20px;font-weight:700;color:#34d399">— kWh</span>
        <span style="font-family:'JetBrains Mono',monospace;font-size:9px;color:rgba(52,211,153,0.6)">încărcate azi</span>
        <span id="bat-kwh-total-chg-ext" style="font-family:'JetBrains Mono',monospace;font-size:13px;color:rgba(52,211,153,0.8);margin-top:2px">— kWh</span>
        <span style="font-family:'JetBrains Mono',monospace;font-size:9px;color:rgba(52,211,153,0.45)">total încărcat nelimitat</span>
      </div>

      <!-- Info sub baterie -->
      <div style="display:flex;flex-direction:column;gap:6px;width:100%;max-width:220px">
        <div style="display:flex;justify-content:space-between;align-items:center">
          <span style="font-family:var(--font-display);font-size:10px;letter-spacing:1.5px;color:var(--text3)">TENSIUNE</span>
          <span id="bat3d-v" style="font-family:var(--font-mono);font-size:13px;color:var(--bat2)">— V</span>
        </div>
        <div style="display:flex;justify-content:space-between;align-items:center">
          <span style="font-family:var(--font-display);font-size:10px;letter-spacing:1.5px;color:var(--text3)">CURENT</span>
          <span id="bat3d-a" style="font-family:var(--font-mono);font-size:13px;color:var(--bat2)">— A</span>
        </div>
        <div style="display:flex;justify-content:space-between;align-items:center">
          <span style="font-family:var(--font-display);font-size:10px;letter-spacing:1.5px;color:var(--text3)">STATUS</span>
          <span id="bat3d-status" style="font-family:var(--font-display);font-size:10px;letter-spacing:1px;color:#34d399">—</span>
        </div>
        <div style="display:flex;justify-content:space-between;align-items:center">
          <span style="font-family:var(--font-display);font-size:10px;letter-spacing:1.5px;color:var(--text3)">NOMINAL</span>
          <span id="bat3d-nom" style="font-family:var(--font-mono);font-size:13px;color:var(--text2)">— Ah</span>
        </div>
        <!-- Statistici kWh baterie -->
        <div style="margin-top:6px;border-top:1px solid var(--border);padding-top:6px">
          <div style="display:flex;justify-content:space-between;align-items:center">
            <span style="font-family:var(--font-display);font-size:9px;letter-spacing:1px;color:#34d399">AZI ÎNCARCAT</span>
            <span id="bat3d-chg-today" style="font-family:var(--font-mono);font-size:12px;color:#34d399">— kWh</span>
          </div>
          <div style="display:flex;justify-content:space-between;align-items:center">
            <span style="font-family:var(--font-display);font-size:9px;letter-spacing:1px;color:#f59e0b">AZI DESCĂRCAT</span>
            <span id="bat3d-dis-today" style="font-family:var(--font-mono);font-size:12px;color:#f59e0b">— kWh</span>
          </div>
          <div style="margin-top:4px;border-top:1px solid var(--border);padding-top:4px">
            <div style="display:flex;justify-content:space-between;align-items:center">
              <span style="font-family:var(--font-display);font-size:9px;letter-spacing:1px;color:rgba(52,211,153,0.7)">TOTAL ÎNCARCAT</span>
              <span id="bat3d-chg-total" style="font-family:var(--font-mono);font-size:12px;color:rgba(52,211,153,0.8)">— kWh</span>
            </div>
            <div style="display:flex;justify-content:space-between;align-items:center">
              <span style="font-family:var(--font-display);font-size:9px;letter-spacing:1px;color:rgba(245,158,11,0.7)">TOTAL DESCĂRCAT</span>
              <span id="bat3d-dis-total" style="font-family:var(--font-mono);font-size:12px;color:rgba(245,158,11,0.8)">— kWh</span>
            </div>
          </div>
        </div>
        <!-- Monedă kWh -->
        <div style="margin-top:8px;border-top:1px solid var(--border);padding-top:8px;text-align:center">
          <svg id="svg-coin-bat" viewBox="0 0 60 60" xmlns="http://www.w3.org/2000/svg" style="width:44px;height:44px">
            <defs>
              <radialGradient id="coin-grad-bat" cx="40%" cy="35%">
                <stop offset="0%"   stop-color="#fde68a"/>
                <stop offset="60%"  stop-color="#34d399"/>
                <stop offset="100%" stop-color="#059669"/>
              </radialGradient>
            </defs>
            <ellipse cx="30" cy="32" rx="22" ry="6" fill="rgba(5,150,105,0.4)"/>
            <circle id="bat-coin-circle" cx="30" cy="28" r="22" fill="url(#coin-grad-bat)" stroke="#059669" stroke-width="1.5"/>
            <circle cx="30" cy="28" r="18" fill="none" stroke="rgba(255,255,255,0.2)" stroke-width="1"/>
            <text x="30" y="33" text-anchor="middle" fill="#064e3b"
                  font-family="Rajdhani,sans-serif" font-size="13" font-weight="700">kWh</text>
          </svg>
          <div style="font-family:var(--font-mono);font-size:11px;color:var(--bat2);margin-top:2px" id="bat3d-kwh-rem-ext">— kWh răm.</div>
        </div>
      </div>
      </div><!-- end flex col -->
    </div><!-- end caseta baterie -->

    <!-- ══ CASETA EXPORT REȚEA ══ -->
    <div class="card" style="flex:1;min-width:240px;max-width:400px;padding:16px 14px 18px">
      <div style="font-family:var(--font-display);font-size:11px;letter-spacing:2.5px;color:var(--text3);text-transform:uppercase;text-align:center;margin-bottom:4px">⚡ Export Rețea</div>
      <div style="display:flex;flex-direction:column;align-items:center;gap:8px">

      <svg id="svg-tower3d" viewBox="0 0 220 300" xmlns="http://www.w3.org/2000/svg" style="width:min(200px,85%);filter:drop-shadow(0 8px 24px rgba(0,0,0,0.5))">
        <defs>
          <linearGradient id="twr-metal" x1="0%" y1="0%" x2="100%" y2="0%">
            <stop offset="0%"   stop-color="#c8cdd6"/>
            <stop offset="40%"  stop-color="#f0f2f5"/>
            <stop offset="100%" stop-color="#9aa0ab"/>
          </linearGradient>
          <linearGradient id="twr-arm" x1="0%" y1="0%" x2="100%" y2="0%">
            <stop offset="0%"   stop-color="#b0b6c0"/>
            <stop offset="50%"  stop-color="#e0e4ea"/>
            <stop offset="100%" stop-color="#8a8f98"/>
          </linearGradient>
          <linearGradient id="twr-base" x1="0%" y1="0%" x2="0%" y2="100%">
            <stop offset="0%"   stop-color="#c0c5ce"/>
            <stop offset="100%" stop-color="#787d86"/>
          </linearGradient>
          <filter id="twr-glow">
            <feGaussianBlur stdDeviation="2.5" result="blur"/>
            <feMerge><feMergeNode in="blur"/><feMergeNode in="SourceGraphic"/></feMerge>
          </filter>
          <filter id="inj-glow">
            <feGaussianBlur stdDeviation="4" result="blur"/>
            <feMerge><feMergeNode in="blur"/><feMergeNode in="SourceGraphic"/></feMerge>
          </filter>
        </defs>
        <ellipse cx="110" cy="292" rx="50" ry="6" fill="rgba(0,0,0,0.3)"/>
        <polygon points="86,270 134,270 128,258 92,258" fill="url(#twr-base)" stroke="#888" stroke-width="0.5"/>
        <polygon points="134,270 144,265 138,253 128,258" fill="#6a7080" stroke="#555" stroke-width="0.5"/>
        <polygon points="92,258 128,258 138,253 102,253" fill="#c5c9d2" stroke="#999" stroke-width="0.5"/>
        <polygon points="96,258 124,258 118,200 102,200" fill="url(#twr-metal)" stroke="#aaa" stroke-width="0.5"/>
        <polygon points="124,258 134,253 128,195 118,200" fill="#9aa0ab" stroke="#888" stroke-width="0.5"/>
        <polygon points="96,230 124,230 124,225 96,225" fill="#c8cdd6" stroke="#aaa" stroke-width="0.4"/>
        <polygon points="102,200 118,200 113,145 107,145" fill="url(#twr-metal)" stroke="#aaa" stroke-width="0.5"/>
        <polygon points="118,200 128,195 123,140 113,145" fill="#9aa0ab" stroke="#888" stroke-width="0.5"/>
        <polygon points="102,175 118,175 118,171 102,171" fill="#c8cdd6" stroke="#aaa" stroke-width="0.4"/>
        <polygon points="107,145 113,145 112,90 108,90" fill="url(#twr-metal)" stroke="#aaa" stroke-width="0.5"/>
        <polygon points="113,145 123,140 122,85 112,90" fill="#9aa0ab" stroke="#888" stroke-width="0.5"/>
        <polygon points="107,120 113,120 113,116 107,116" fill="#c8cdd6" stroke="#aaa" stroke-width="0.4"/>
        <polygon points="108,90 112,90 112,85 108,85" fill="url(#twr-metal)" stroke="#aaa" stroke-width="0.3"/>
        <polygon points="44,80  176,80  176,76  44,76" fill="url(#twr-arm)" stroke="#999" stroke-width="0.4"/>
        <polygon points="62,96  158,96  158,92  62,92" fill="url(#twr-arm)" stroke="#999" stroke-width="0.4"/>
        <polygon points="108,76 112,76 111,60 109,60" fill="url(#twr-metal)" stroke="#ccc" stroke-width="0.5"/>
        <circle cx="110" cy="58" r="3" fill="#e0e4ea" stroke="#aaa" stroke-width="0.5"/>
        <ellipse cx="55"  cy="80" rx="5" ry="3" fill="#d0d5dc" stroke="#999" stroke-width="0.5"/>
        <ellipse cx="55"  cy="84" rx="4" ry="2" fill="#b0b5bc" stroke="#888" stroke-width="0.4"/>
        <ellipse cx="85"  cy="80" rx="5" ry="3" fill="#d0d5dc" stroke="#999" stroke-width="0.5"/>
        <ellipse cx="85"  cy="84" rx="4" ry="2" fill="#b0b5bc" stroke="#888" stroke-width="0.4"/>
        <ellipse cx="135" cy="80" rx="5" ry="3" fill="#d0d5dc" stroke="#999" stroke-width="0.5"/>
        <ellipse cx="135" cy="84" rx="4" ry="2" fill="#b0b5bc" stroke="#888" stroke-width="0.4"/>
        <ellipse cx="165" cy="80" rx="5" ry="3" fill="#d0d5dc" stroke="#999" stroke-width="0.5"/>
        <ellipse cx="165" cy="84" rx="4" ry="2" fill="#b0b5bc" stroke="#888" stroke-width="0.4"/>
        <path d="M55,86 Q80,105 110,105 Q140,105 165,86" fill="none" stroke="#555" stroke-width="1.2"/>
        <path d="M55,86 Q80,108 110,108 Q140,108 165,86" fill="none" stroke="#444" stroke-width="0.8"/>
        <path d="M62,94 Q86,110 110,110 Q134,110 158,94" fill="none" stroke="#555" stroke-width="1.0"/>
        <g id="twr-particles" opacity="0">
          <circle class="twr-p" cx="110" cy="108" r="2.5" fill="#f97316"/>
          <circle class="twr-p" cx="80"  cy="100" r="2"   fill="#fb923c"/>
          <circle class="twr-p" cx="140" cy="100" r="2"   fill="#fb923c"/>
          <circle class="twr-p" cx="55"  cy="87"  r="1.5" fill="#fbbf24"/>
          <circle class="twr-p" cx="165" cy="87"  r="1.5" fill="#fbbf24"/>
        </g>
      </svg>

      <!-- TEXT injecție live + kWh azi/total (simetric cu bateria) -->
      <div id="twr-inject-label" style="min-height:22px;text-align:center">
        <span id="twr-inject-w-ext" style="font-family:'JetBrains Mono',monospace;font-size:15px;font-weight:700;color:#f97316;text-shadow:0 0 10px rgba(249,115,22,0.6);display:none"></span>
      </div>
      <div style="text-align:center;display:flex;flex-direction:column;gap:2px">
        <span id="twr-kwh-today-ext" style="font-family:'JetBrains Mono',monospace;font-size:20px;font-weight:700;color:#fb923c">— kWh</span>
        <span style="font-family:'JetBrains Mono',monospace;font-size:9px;color:rgba(251,146,60,0.6)">injecție azi</span>
        <span id="twr-kwh-total-ext" style="font-family:'JetBrains Mono',monospace;font-size:13px;color:rgba(251,146,60,0.8);margin-top:2px">— kWh</span>
        <span style="font-family:'JetBrains Mono',monospace;font-size:9px;color:rgba(251,146,60,0.45)">total injectat disponibil</span>
      </div>

      <!-- Info sub stâlp -->
      <div style="display:flex;flex-direction:column;gap:6px;width:100%;max-width:220px">
        <div style="display:flex;justify-content:space-between;align-items:center">
          <span style="font-family:var(--font-display);font-size:10px;letter-spacing:1.5px;color:var(--text3)">AZI INJECTAT</span>
          <span id="twr3d-today" style="font-family:var(--font-mono);font-size:13px;color:#f97316">— kWh</span>
        </div>
        <div style="display:flex;justify-content:space-between;align-items:center">
          <span style="font-family:var(--font-display);font-size:10px;letter-spacing:1.5px;color:var(--text3)">AZI IMPORTAT</span>
          <span id="twr3d-import" style="font-family:var(--font-mono);font-size:13px;color:var(--grid2)">— kWh</span>
        </div>
        <div style="display:flex;justify-content:space-between;align-items:center">
          <span style="font-family:var(--font-display);font-size:10px;letter-spacing:1.5px;color:var(--text3)">AZI PV</span>
          <span id="twr3d-pv" style="font-family:var(--font-mono);font-size:13px;color:var(--solar)">— kWh</span>
        </div>
        <div style="display:flex;justify-content:space-between;align-items:center">
          <span style="font-family:var(--font-display);font-size:10px;letter-spacing:1.5px;color:var(--text3)">TOTAL INJECTAT</span>
          <span id="twr3d-total" style="font-family:var(--font-mono);font-size:13px;font-weight:700;color:#fb923c">— kWh</span>
        </div>
        <!-- Monedă RON -->
        <div style="margin-top:8px;border-top:1px solid var(--border);padding-top:8px">
          <div style="text-align:center;margin-bottom:6px">
            <svg id="svg-coin-twr" viewBox="0 0 60 60" xmlns="http://www.w3.org/2000/svg" style="width:44px;height:44px">
              <defs>
                <radialGradient id="coin-grad-twr" cx="40%" cy="35%">
                  <stop offset="0%"   stop-color="#fde68a"/>
                  <stop offset="60%"  stop-color="#f59e0b"/>
                  <stop offset="100%" stop-color="#b45309"/>
                </radialGradient>
              </defs>
              <ellipse cx="30" cy="32" rx="22" ry="6" fill="rgba(180,83,9,0.5)"/>
              <circle cx="30" cy="28" r="22" fill="url(#coin-grad-twr)" stroke="#b45309" stroke-width="1.5"/>
              <circle cx="30" cy="28" r="18" fill="none" stroke="rgba(255,255,255,0.2)" stroke-width="1"/>
              <text id="coin-twr-symbol" x="30" y="33" text-anchor="middle" fill="#78350f"
                    font-family="Rajdhani,sans-serif" font-size="13" font-weight="700">RON</text>
            </svg>
          </div>
          <div style="display:flex;justify-content:space-between;align-items:center">
            <span style="font-family:var(--font-display);font-size:9px;letter-spacing:1px;color:#f97316">AZI INJ.</span>
            <span id="twr3d-ron-today-inj" style="font-family:var(--font-mono);font-size:12px;color:#f97316">— RON</span>
          </div>
          <div style="display:flex;justify-content:space-between;align-items:center">
            <span style="font-family:var(--font-display);font-size:9px;letter-spacing:1px;color:var(--grid2)">AZI CONS.</span>
            <span id="twr3d-ron-today-imp" style="font-family:var(--font-mono);font-size:12px;color:var(--grid2)">— RON</span>
          </div>
          <div style="margin-top:4px;border-top:1px solid var(--border);padding-top:4px">
            <div style="display:flex;justify-content:space-between;align-items:center">
              <span style="font-family:var(--font-display);font-size:9px;letter-spacing:1px;color:#fb923c">TOTAL INJ.</span>
              <span id="twr3d-ron-total-inj" style="font-family:var(--font-mono);font-size:12px;color:#fb923c">— RON</span>
            </div>
            <div style="display:flex;justify-content:space-between;align-items:center">
              <span style="font-family:var(--font-display);font-size:9px;letter-spacing:1px;color:var(--grid2)">TOTAL CONS.</span>
              <span id="twr3d-ron-total-imp" style="font-family:var(--font-mono);font-size:12px;color:var(--grid2)">— RON</span>
            </div>
          </div>
        </div>
      </div>
      </div><!-- end flex col -->
    </div><!-- end caseta retea -->
  </div><!-- end cele 2 casete -->

  <!-- Grafic energie zilnică -->
  <div class="card" style="margin-top:8px">
    <div class="card-header"><div class="card-title">📊 Energie Zilnică (injecție / import / PV)</div></div>
    <div class="chart-wrap"><canvas id="chart-energy-daily" style="max-height:240px"></canvas></div>
  </div>

  <!-- Tabel zilnic -->
  <div class="card" style="margin-top:8px">
    <div class="card-header" style="display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:8px">
      <div class="card-title">📅 Istoric Zilnic</div>
      <div style="display:flex;align-items:center;gap:10px">
        <button onclick="tblDailyPrevMonth()" style="background:none;border:1px solid var(--border);color:var(--text2);border-radius:6px;padding:3px 10px;cursor:pointer;font-size:14px">←</button>
        <span id="tbl-daily-month-label" style="font-family:var(--font-mono);font-size:12px;color:var(--text2);min-width:90px;text-align:center">—</span>
        <button onclick="tblDailyNextMonth()" style="background:none;border:1px solid var(--border);color:var(--text2);border-radius:6px;padding:3px 10px;cursor:pointer;font-size:14px">→</button>
      </div>
    </div>
    <div style="overflow-x:auto;overflow-y:auto;max-height:420px">
      <table id="tbl-daily" style="width:100%;border-collapse:collapse;font-family:var(--font-mono);font-size:12px">
        <thead style="position:sticky;top:0;z-index:2;background:var(--card-bg,#1e293b)">
          <tr style="border-bottom:1px solid var(--border);color:var(--text3);font-size:10px;letter-spacing:1px;text-transform:uppercase">
            <th style="padding:6px 8px;text-align:left;font-weight:600"></th>
            <th style="padding:6px 8px;text-align:right;font-weight:600">Load</th>
            <th style="padding:6px 8px;text-align:right;font-weight:600">Solar PV</th>
            <th style="padding:6px 8px;text-align:right;font-weight:600">Bat. încărcat</th>
            <th style="padding:6px 8px;text-align:right;font-weight:600">Bat. descărcat</th>
            <th style="padding:6px 8px;text-align:right;font-weight:600">Grid folosit</th>
            <th style="padding:6px 8px;text-align:right;font-weight:600">Grid exportat</th>
          </tr>
        </thead>
        <tbody id="tbl-daily-body">
          <tr><td colspan="7" style="padding:16px;text-align:center;color:var(--text3)">Se încarcă...</td></tr>
        </tbody>
      </table>
    </div>
  </div>

  <!-- Tabel lunar -->
  <div class="card" style="margin-top:8px">
    <div class="card-header" style="display:flex;align-items:center;justify-content:space-between">
      <div class="card-title">📆 Istoric Lunar</div>
      <span style="font-family:var(--font-mono);font-size:10px;color:var(--text3)">ultimii 2 ani</span>
    </div>
    <div style="overflow-x:auto;overflow-y:auto;max-height:420px">
      <table id="tbl-monthly" style="width:100%;border-collapse:collapse;font-family:var(--font-mono);font-size:12px">
        <thead style="position:sticky;top:0;z-index:2;background:var(--card-bg,#1e293b)">
          <tr style="border-bottom:1px solid var(--border);color:var(--text3);font-size:10px;letter-spacing:1px;text-transform:uppercase">
            <th style="padding:6px 8px;text-align:left;font-weight:600"></th>
            <th style="padding:6px 8px;text-align:right;font-weight:600">Load</th>
            <th style="padding:6px 8px;text-align:right;font-weight:600">Solar PV</th>
            <th style="padding:6px 8px;text-align:right;font-weight:600">Bat. încărcat</th>
            <th style="padding:6px 8px;text-align:right;font-weight:600">Bat. descărcat</th>
            <th style="padding:6px 8px;text-align:right;font-weight:600">Grid folosit</th>
            <th style="padding:6px 8px;text-align:right;font-weight:600">Grid exportat</th>
          </tr>
        </thead>
        <tbody id="tbl-monthly-body">
          <tr><td colspan="7" style="padding:16px;text-align:center;color:var(--text3)">Se încarcă...</td></tr>
        </tbody>
      </table>
    </div>
  </div>
</div>


<div class="page" id="page-controls">

  <!-- ── CASETA INDEX CONTOR ── -->
  <div class="control-group" style="border-top:2px solid var(--solar)">
    <div class="control-group-title">🔢 Index Contor & Preț kWh</div>
    <div class="control-row">
      <div>
        <div class="control-label">Index A+ (Consum din rețea) — kWh</div>
        <div class="control-desc">Valoarea citită pe contorul smart la A+ (import). Introduceți indexul actual.</div>
      </div>
      <div style="display:flex;gap:8px;align-items:center">
        <input type="number" id="idx-aplus" class="select-field" style="width:130px" step="0.001" min="0" placeholder="ex: 1234.567" value="0"/>
      </div>
    </div>
    <div class="control-row">
      <div>
        <div class="control-label">Index A- (Injecție în rețea) — kWh</div>
        <div class="control-desc">Valoarea citită pe contorul smart la A- (export). Introduce indexul actual.</div>
      </div>
      <div style="display:flex;gap:8px;align-items:center">
        <input type="number" id="idx-aminus" class="select-field" style="width:130px" step="0.001" min="0" placeholder="ex: 5678.901" value="0"/>
      </div>
    </div>
    <div class="control-row">
      <div>
        <div class="control-label">Preț kWh — RON/kWh</div>
        <div class="control-desc">Prețul pe care îl plătiți / primiți per kWh. Folosit la calculul sumelor RON în Producție.</div>
      </div>
      <div style="display:flex;gap:8px;align-items:center">
        <input type="number" id="idx-pret" class="select-field" style="width:130px" step="0.01" min="0" placeholder="ex: 0.85" value="0.85"/>
      </div>
    </div>
    <div class="control-row">
      <div>
        <div class="control-label">Scadență factură — ziua din lună</div>
        <div class="control-desc">Ziua din lună când începe o nouă perioadă de facturare (ex: 1 = prima zi, 15 = a 15-a zi). La această dată, TOTAL CONS. se resetează automat.</div>
      </div>
      <div style="display:flex;gap:8px;align-items:center">
        <input type="number" id="idx-billing-day" class="select-field" style="width:100px" step="1" min="1" max="28" placeholder="ex: 1" value="1"/>
        <span style="font-family:var(--font-mono);font-size:12px;color:var(--text2)">a lunii</span>
      </div>
    </div>
    <div class="control-row" style="justify-content:flex-end;gap:12px">
      <span id="idx-save-resp" style="font-family:var(--font-mono);font-size:12px;color:var(--ok);display:none"></span>
      <button class="btn btn-solar" onclick="saveIndexSettings()">💾 Salvează Index</button>
    </div>
    <div class="control-row" style="border-top:1px solid var(--border);margin-top:6px;padding-top:10px">
      <div>
        <div class="control-label">Reset Injectat Disponibil</div>
        <div class="control-desc">Resetează contorul intern SolarDash la 0 (inject_kwh_total și import_kwh_total). Folosește când citești contorul fizic și vrei să resinchronizezi — SolarDash va recalcula pornind din 0, adăugând și scăzând din nou de la momentul reset-ului.</div>
      </div>
      <div style="display:flex;flex-direction:column;gap:6px;align-items:flex-end">
        <span id="idx-reset-resp" style="font-family:var(--font-mono);font-size:12px;display:none"></span>
        <button class="btn" style="background:rgba(239,68,68,0.15);border:1px solid rgba(239,68,68,0.4);color:#f87171" onclick="resetInjectatDisponibil()">🔄 Reset Injectat Disponibil</button>
      </div>
    </div>
    <div style="padding:8px 0;font-family:var(--font-mono);font-size:11px;color:var(--text3)">
      ℹ️ Indexul A- este baza pentru <b>Total Injectat</b> din Producție. SolarDash adaugă automat fiecare kWh injectat și scade fiecare kWh importat — astfel știi în orice moment câți kWh mai ai disponibili din ce ai injectat în rețea.
    </div>
  </div>

  <!-- ── CASETA SISTEM SOLAR ── -->
  <div class="control-group" style="border-top:2px solid var(--solar)">
    <div class="control-group-title">☀️ Configurare Sistem Solar</div>

    <!-- Locație -->
    <div style="padding:6px 0 10px;font-family:var(--font-display);font-size:10px;letter-spacing:1.5px;color:var(--solar);text-transform:uppercase">📍 Locație Instalare</div>

    <!-- Căutare adresă (țară, județ, stradă) -->
    <div class="control-row" style="align-items:flex-start">
      <div style="flex:1;position:relative">
        <div class="control-label">Caută adresă</div>
        <div class="control-desc">Introdu țară, județ, oraș și/sau stradă. Ex: „Strada Republicii, Cluj-Napoca, Cluj, România”</div>
        <div style="display:flex;gap:8px;margin-top:6px">
          <input type="text" id="pv-addr-search" class="select-field" style="flex:1" placeholder="ex: Str. Republicii, Cluj-Napoca, Cluj, România" onkeydown="if(event.key==='Enter'){event.preventDefault();pvSearchAddress();}"/>
          <button class="btn btn-solar" type="button" onclick="pvSearchAddress()">🔍 Caută</button>
        </div>
        <div id="pv-addr-results" style="display:none;margin-top:6px;border:1px solid var(--border);border-radius:var(--radius);background:var(--bg3);max-height:220px;overflow-y:auto"></div>
        <div id="pv-addr-status" style="font-family:var(--font-mono);font-size:11px;color:var(--text3);margin-top:4px"></div>
      </div>
    </div>

    <!-- Hartă interactivă (click sau drag marker pentru a seta locația) -->
    <div class="control-row" style="flex-direction:column;align-items:stretch">
      <div class="control-desc" style="margin-bottom:6px">🗺️ Click pe hartă sau trage marcatorul pentru a seta locația exactă a instalației (OpenStreetMap)</div>
      <div id="pv-map" style="width:100%;height:280px;border-radius:var(--radius);border:1px solid var(--border);overflow:hidden"></div>
    </div>

    <div class="control-row">
      <div>
        <div class="control-label">Latitudine</div>
        <div class="control-desc">Latitudinea GPS a instalației (grade zecimale). Ex: 44.494</div>
      </div>
      <div style="display:flex;gap:8px;align-items:center">
        <input type="number" id="pv-lat" class="select-field" style="width:140px" step="0.0001" min="-90" max="90" placeholder="44.494" onchange="pvOnManualLatLonChange()"/>
        <span style="font-family:var(--font-mono);font-size:12px;color:var(--text2)">°N</span>
      </div>
    </div>
    <div class="control-row">
      <div>
        <div class="control-label">Longitudine</div>
        <div class="control-desc">Longitudinea GPS a instalației (grade zecimale). Ex: 24.331</div>
      </div>
      <div style="display:flex;gap:8px;align-items:center">
        <input type="number" id="pv-lon" class="select-field" style="width:140px" step="0.0001" min="-180" max="180" placeholder="24.331" onchange="pvOnManualLatLonChange()"/>
        <span style="font-family:var(--font-mono);font-size:12px;color:var(--text2)">°E</span>
      </div>
    </div>
    <div class="control-row">
      <div>
        <div class="control-label">Nume locație</div>
        <div class="control-desc">Completat automat din căutare/hartă — afișat în secțiunea Meteo. Poți edita manual.</div>
      </div>
      <div style="display:flex;gap:8px;align-items:center">
        <input type="text" id="pv-location-name" class="select-field" style="width:220px" placeholder="ex: Curtișoara, Olt"/>
        <button class="btn" type="button" style="font-size:11px" onclick="pvReverseGeocode(parseFloat(document.getElementById('pv-lat').value), parseFloat(document.getElementById('pv-lon').value))">🔎 Auto</button>
      </div>
    </div>

    <!-- Panouri -->
    <div style="padding:10px 0 6px;font-family:var(--font-display);font-size:10px;letter-spacing:1.5px;color:var(--solar);text-transform:uppercase;border-top:1px solid var(--border);margin-top:6px">🔲 Orientare Panouri</div>
    <div class="control-row">
      <div>
        <div class="control-label">Înclinație (Tilt) — grade</div>
        <div class="control-desc">Unghiul față de orizontală. 0° = orizontal, 90° = vertical. Optim România: 30–35°</div>
      </div>
      <div style="display:flex;gap:8px;align-items:center">
        <input type="number" id="pv-tilt" class="select-field" style="width:100px" step="1" min="0" max="90" placeholder="30" onchange="updatePvBadges()" oninput="updatePvBadges()"/>
        <span style="font-family:var(--font-mono);font-size:12px;color:var(--text2)">°</span>
        <div id="pv-tilt-badge" style="font-family:var(--font-mono);font-size:11px;color:var(--solar);min-width:60px"></div>
      </div>
    </div>
    <div class="control-row">
      <div>
        <div class="control-label">Azimut — grade</div>
        <div class="control-desc">Orientarea față de Nord (sens orar). 0°=Nord, 90°=Est, 180°=Sud, 270°=Vest. Optim: 180° (Sud)</div>
      </div>
      <div style="display:flex;gap:8px;align-items:center">
        <input type="number" id="pv-azimuth" class="select-field" style="width:100px" step="1" min="0" max="360" placeholder="180" onchange="updatePvBadges()" oninput="updatePvBadges()"/>
        <span style="font-family:var(--font-mono);font-size:12px;color:var(--text2)">°</span>
        <div id="pv-azimuth-badge" style="font-family:var(--font-mono);font-size:11px;color:var(--solar);min-width:80px"></div>
      </div>
    </div>

    <!-- Putere instalată -->
    <div style="padding:10px 0 6px;font-family:var(--font-display);font-size:10px;letter-spacing:1.5px;color:var(--solar);text-transform:uppercase;border-top:1px solid var(--border);margin-top:6px">⚡ Putere Instalată</div>
    <div class="control-row">
      <div>
        <div class="control-label">Putere de vârf (kWp)</div>
        <div class="control-desc">Suma puterilor nominale ale tuturor panourilor. Ex: 10 panouri × 500W = 5.0 kWp</div>
      </div>
      <div style="display:flex;gap:8px;align-items:center">
        <input type="number" id="pv-kwp" class="select-field" style="width:100px" step="0.1" min="0.1" max="100" placeholder="5.0" oninput="updatePvPreview()"/>
        <span style="font-family:var(--font-mono);font-size:12px;color:var(--text2)">kWp</span>
      </div>
    </div>
    <div class="control-row">
      <div>
        <div class="control-label">Eficiență sistem (%)</div>
        <div class="control-desc">Pierderi cabluri, invertor, temperatură, murdărie. Valoare tipică: 75–85%</div>
      </div>
      <div style="display:flex;gap:8px;align-items:center">
        <input type="number" id="pv-eff" class="select-field" style="width:100px" step="1" min="50" max="100" placeholder="80" oninput="updatePvPreview()"/>
        <span style="font-family:var(--font-mono);font-size:12px;color:var(--text2)">%</span>
      </div>
    </div>

    <!-- Preview calcul -->
    <div id="pv-calc-preview" style="margin:10px 0;padding:10px 14px;background:var(--bg3);border-radius:var(--radius);border:1px solid var(--border);font-family:var(--font-mono);font-size:12px;color:var(--text2);display:none">
      <span style="color:var(--solar)">☀ Preview:</span> la <span id="pv-preview-rad">—</span> W/m² radiație →
      estimat <span id="pv-preview-now" style="color:var(--solar);font-weight:700">— W</span> instant |
      zi tipică însorită (<span id="pv-preview-kwh-day" style="color:var(--solar)">—</span>)
    </div>

    <div class="control-row" style="justify-content:flex-end;gap:12px">
      <span id="pv-save-resp" style="font-family:var(--font-mono);font-size:12px;color:var(--ok);display:none"></span>
      <button class="btn" onclick="loadPvSettings()" style="background:var(--bg4)">↺ Resetează</button>
      <button class="btn btn-solar" onclick="savePvSettings()">💾 Salvează</button>
    </div>
    <div style="padding:6px 0;font-family:var(--font-mono);font-size:11px;color:var(--text3)">
      ℹ️ Aceste date sunt folosite pentru estimarea producției PV în secțiunea Meteo și pentru calculul corect al orelor de vârf solar. Locația este folosită și pentru actualizarea coordonatelor în prognoza meteo.
    </div>
  </div>

  <!-- Connect/Disconnect panel -->
  <div class="control-group">
    <div class="control-group-title">🔌 Conexiuni Dispozitive</div>
    <div class="control-row">
      <div>
        <div class="control-label" id="bms-conn-label">JK BMS — /dev/ttyUSB1 @ 115200 baud</div>
        <div class="control-desc" id="bms-err-desc">RS485 · Protocol JK v19 READALL + Modbus celule</div>
      </div>
      <div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap">
        <div class="dot" id="dot-bms-ctrl" style="flex-shrink:0"></div>
        <span class="stat-val" id="ctrl-bms-status">—</span>
        <button class="btn" id="ctrl-btn-bms" onclick="toggleDevice('bms')">—</button>
        <button class="btn btn-ble" id="ctrl-btn-ble" onclick="openBleModal()">🔵 Bluetooth BMS</button>
      </div>
    </div>
    <div class="control-row">
      <div>
        <div class="control-label">SUMRY Invertor — /dev/ttyUSB0 @ 2400 baud</div>
        <div class="control-desc" id="inv-err-desc">RS232 · Protocol Voltronic QPIGS/QMOD/QPIWS</div>
      </div>
      <div style="display:flex;gap:8px;align-items:center">
        <div class="dot" id="dot-inv-ctrl" style="flex-shrink:0"></div>
        <span class="stat-val" id="ctrl-inv-status">—</span>
        <button class="btn" id="ctrl-btn-inv" onclick="toggleDevice('inverter')">—</button>
      </div>
    </div>
  </div>

  <!-- ── CASETA REȚEA WIFI ── -->
  <div class="control-group">
    <div class="control-group-title">📶 Rețea WiFi</div>
    <div class="control-row">
      <div>
        <div class="control-label" id="wifi-status-label">—</div>
        <div class="control-desc" id="wifi-status-desc">Se verifică starea rețelei…</div>
      </div>
      <div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap">
        <button class="btn btn-ble" onclick="openWifiModal()">📶 Scanează rețele</button>
        <button class="btn btn-danger" id="ctrl-btn-wifi-disc" style="display:none" onclick="wifiDisconnect()">Deconectare</button>
      </div>
    </div>
    <div style="padding:8px 0;font-family:var(--font-mono);font-size:11px;color:var(--text3)">
      ℹ️ Dacă Raspberry Pi nu e conectat la nicio rețea, pornește automat hotspot-ul <b>„solardash”</b> (fără parolă) pe <b>192.168.1.1</b>. Conectează telefonul la el, apoi folosește „Scanează rețele” ca să te conectezi la rețeaua de acasă — hotspot-ul dispare automat. Apasă „Deconectare” ca să revii la hotspot.
    </div>
  </div>

  <div class="control-group">
    <div class="control-group-title">⚡ Prioritate Sursă Invertor</div>
    <div class="control-row">
      <div>
        <div class="control-label">Utility First (Rețea prioritară)</div>
        <div class="control-desc">Folosește rețeaua în primul rând, încarcă bateria din rețea</div>
      </div>
      <button class="btn btn-grid" onclick="sendInvCmd('POP00')">Activează</button>
    </div>
    <div class="control-row">
      <div>
        <div class="control-label">Solar First (Solar prioritar)</div>
        <div class="control-desc">Solar → Sarcina, excesul încarcă bateria, rețeaua ca backup</div>
      </div>
      <button class="btn btn-solar" onclick="sendInvCmd('POP01')">Activează</button>
    </div>
    <div class="control-row">
      <div>
        <div class="control-label">SBU (Solar → Baterie → Utility)</div>
        <div class="control-desc">Solar primul, bateria al doilea, rețeaua ca ultim backup</div>
      </div>
      <button class="btn btn-bat" onclick="sendInvCmd('POP02')">Activează</button>
    </div>
  </div>

  <div class="control-group">
    <div class="control-group-title">🔋 Prioritate Încărcare Baterie</div>
    <div class="control-row">
      <div>
        <div class="control-label">Solar</div>
        <div class="control-desc">Bateria se încarcă exclusiv din panourile solare</div>
      </div>
      <button class="btn btn-solar" onclick="sendInvCmd('PCP02')">Activează</button>
    </div>
    <div class="control-row">
      <div>
        <div class="control-label">Solar + Rețea</div>
        <div class="control-desc">Bateria se încarcă din solar, iar rețeaua completează dacă solarul nu ajunge</div>
      </div>
      <button class="btn" onclick="sendInvCmd('PCP01')">Activează</button>
    </div>
    <div class="control-row">
      <div>
        <div class="control-label">Rețea</div>
        <div class="control-desc">Bateria se încarcă prioritar din rețea</div>
      </div>
      <button class="btn btn-grid" onclick="sendInvCmd('PCP00')">Activează</button>
    </div>
  </div>

  <div class="control-group">
    <div class="control-group-title">🔌 Curent Maxim Încărcare</div>
    <div class="control-row">
      <div>
        <div class="control-label">Curent max. încărcare totală</div>
        <div class="control-desc">Limita curentului de încărcare (Solar + AC). Ex: 060 = 60A</div>
      </div>
      <div style="display:flex;gap:8px;align-items:center">
        <input class="input-field" id="mnchgc-val" type="number" min="10" max="120" value="60" style="width:80px">
        <span style="color:var(--text2);font-family:var(--font-mono);font-size:12px">A</span>
        <button class="btn btn-solar" onclick="sendInvCmdInput('MNCHGC', 'mnchgc-val', 3)">Setează</button>
      </div>
    </div>
    <div class="control-row">
      <div>
        <div class="control-label">Curent max. încărcare AC (rețea)</div>
        <div class="control-desc">Limita curentului de la rețea. Ex: 30 = 30A</div>
      </div>
      <div style="display:flex;gap:8px;align-items:center">
        <input class="input-field" id="muchgc-val" type="number" min="2" max="60" value="30" style="width:80px">
        <span style="color:var(--text2);font-family:var(--font-mono);font-size:12px">A</span>
        <button class="btn btn-grid" onclick="sendInvCmdInput('MUCHGC0', 'muchgc-val', 2)">Setează</button>
      </div>
    </div>
  </div>

  <div class="control-group">
    <div class="control-group-title">🔋 Tensiuni Baterie Invertor</div>

    <div class="control-row">
      <div>
        <div class="control-label">Revenire la rețea — PBCV</div>
        <div class="control-desc">Tensiunea baterie sub care invertorul comută pe rețea. <b>Max ~49V</b> (sub bulk). Curent: <span id="pbcv-live">—</span> V</div>
      </div>
      <div style="display:flex;gap:8px;align-items:center">
        <input class="input-field" id="pbcv-val" type="number" min="40" max="49" step="0.1" style="width:80px">
        <span style="color:var(--text2);font-family:var(--font-mono);font-size:12px">V</span>
        <button class="btn btn-grid" onclick="sendInvCmdFloatValidated('PBCV','pbcv-val',40,49)">Setează</button>
      </div>
    </div>

    <div class="control-row">
      <div>
        <div class="control-label">Tensiune cut-off — PSDV</div>
        <div class="control-desc">Sub această tensiune invertorul oprește total descărcarea. <b>Sub PBCV</b>. Curent: <span id="psdv-live">—</span> V</div>
      </div>
      <div style="display:flex;gap:8px;align-items:center">
        <input class="input-field" id="psdv-val" type="number" min="40" max="48" step="0.1" style="width:80px">
        <span style="color:var(--text2);font-family:var(--font-mono);font-size:12px">V</span>
        <button class="btn btn-danger" onclick="sendInvCmdFloatValidated('PSDV','psdv-val',40,48)">Setează</button>
      </div>
    </div>

    <div class="control-row">
      <div>
        <div class="control-label">Tensiune float / CV — PBFT</div>
        <div class="control-desc">Tensiunea de menținere după încărcare completă. Curent: <span id="pcvv-live">—</span> V</div>
      </div>
      <div style="display:flex;gap:8px;align-items:center">
        <input class="input-field" id="pcvv-val" type="number" min="48" max="58" step="0.1" style="width:80px">
        <span style="color:var(--text2);font-family:var(--font-mono);font-size:12px">V</span>
        <button class="btn btn-bat" onclick="sendInvCmdFloat('PBFT', 'pcvv-val')">Setează</button>
      </div>
    </div>

    <div class="control-row" style="opacity:0.5">
      <div>
        <div class="control-label">Tensiune bulk / CV — read-only</div>
        <div class="control-desc">Setabilă doar din meniul fizic al invertorului. Curent: <span id="pbft-live">—</span> V</div>
      </div>
      <div style="display:flex;gap:8px;align-items:center">
        <input class="input-field" id="pbft-val" type="number" disabled style="width:80px;opacity:0.4">
        <span style="color:var(--text2);font-family:var(--font-mono);font-size:12px">V</span>
        <span style="font-family:var(--font-mono);font-size:10px;color:var(--text3)">read-only</span>
      </div>
    </div>

  </div>

  <div class="control-group">
    <div class="control-group-title">🔋 Switchuri BMS JK</div>
    <div class="control-row">
      <div>
        <div class="control-label">Switch Încărcare BMS</div>
        <div class="control-desc">Activează/dezactivează încărcarea din BMS</div>
      </div>
      <label class="toggle">
        <input type="checkbox" id="sw-charge" onchange="bmsSwitchWrite('DA', this.checked ? 1 : 0)">
        <span class="toggle-slider"></span>
      </label>
    </div>
    <div class="control-row">
      <div>
        <div class="control-label">Switch Descărcare BMS</div>
        <div class="control-desc">Activează/dezactivează descărcarea din BMS</div>
      </div>
      <label class="toggle">
        <input type="checkbox" id="sw-discharge" onchange="bmsSwitchWrite('DB', this.checked ? 1 : 0)">
        <span class="toggle-slider"></span>
      </label>
    </div>
    <div class="control-row">
      <div>
        <div class="control-label">Switch Balansare BMS</div>
        <div class="control-desc">Activează/dezactivează balansarea celulelor</div>
      </div>
      <label class="toggle">
        <input type="checkbox" id="sw-balance" onchange="bmsSwitchWrite('DC', this.checked ? 1 : 0)">
        <span class="toggle-slider"></span>
      </label>
    </div>
  </div>

  <div id="cmd-response"></div>

  <div class="control-group">
    <div class="control-group-title">🕐 Dată &amp; Oră Sistem</div>

    <!-- Oră curentă server -->
    <div style="background:var(--bg3);border:1px solid var(--border);border-radius:8px;padding:14px;margin-bottom:14px">
      <div style="font-size:11px;color:var(--text3);font-family:var(--font-mono);margin-bottom:6px">ORA CURENTĂ SERVER</div>
      <div id="dt-current" style="font-family:var(--font-mono);font-size:22px;color:var(--solar);letter-spacing:2px">—</div>
      <div id="dt-tz-current" style="font-size:11px;color:var(--text3);font-family:var(--font-mono);margin-top:4px">Fus orar: —</div>
    </div>

    <!-- Setare fus orar -->
    <div class="control-row" style="flex-direction:column;align-items:flex-start;gap:8px">
      <div>
        <div class="control-label">Fus Orar</div>
        <div class="control-desc">Caută: București, Romania, Bucharest, Europe/Bucharest, UTC, etc.</div>
      </div>
      <div style="display:flex;gap:8px;width:100%;flex-wrap:wrap">
        <input id="dt-tz-search" type="text" class="input-field" style="flex:1;min-width:200px"
               placeholder="ex: Bucharest, Romania, Europe/Berlin..."
               oninput="dtSearchTz()" onkeydown="if(event.key==='Enter') dtApplyTz()">
        <div style="position:relative;flex:1;min-width:200px">
          <select id="dt-tz-results" class="input-field" style="width:100%" size="1" onchange="document.getElementById('dt-tz-search').value=this.value">
            <option value="">— rezultate căutare —</option>
          </select>
        </div>
        <button class="btn btn-solar" onclick="dtApplyTz()">Aplică Fus Orar</button>
      </div>
      <div id="dt-tz-resp" style="font-family:var(--font-mono);font-size:11px;display:none"></div>
    </div>

    <!-- Sincronizare NTP -->
    <div class="control-row">
      <div>
        <div class="control-label">Sincronizare NTP (internet)</div>
        <div class="control-desc">Activează sincronizarea automată a orei cu serverele NTP</div>
      </div>
      <button class="btn btn-ok" onclick="dtNtpSync()">⟳ Sync NTP</button>
    </div>

    <!-- Setare manuală -->
    <div class="control-row" style="flex-direction:column;align-items:flex-start;gap:8px">
      <div>
        <div class="control-label">Setare Manuală Dată &amp; Oră</div>
        <div class="control-desc">Folosește doar dacă NTP nu funcționează (fără internet)</div>
      </div>
      <div style="display:flex;gap:8px;flex-wrap:wrap;align-items:center">
        <div>
          <div style="font-size:10px;color:var(--text3);margin-bottom:3px">An</div>
          <input id="dt-year"  type="number" min="2020" max="2099" class="input-field" style="width:80px" placeholder="2026">
        </div>
        <div>
          <div style="font-size:10px;color:var(--text3);margin-bottom:3px">Lună</div>
          <input id="dt-month" type="number" min="1" max="12" class="input-field" style="width:65px" placeholder="5">
        </div>
        <div>
          <div style="font-size:10px;color:var(--text3);margin-bottom:3px">Zi</div>
          <input id="dt-day"   type="number" min="1" max="31" class="input-field" style="width:65px" placeholder="31">
        </div>
        <div>
          <div style="font-size:10px;color:var(--text3);margin-bottom:3px">Oră</div>
          <input id="dt-hour"  type="number" min="0" max="23" class="input-field" style="width:65px" placeholder="14">
        </div>
        <div>
          <div style="font-size:10px;color:var(--text3);margin-bottom:3px">Minut</div>
          <input id="dt-min"   type="number" min="0" max="59" class="input-field" style="width:65px" placeholder="30">
        </div>
        <div>
          <div style="font-size:10px;color:var(--text3);margin-bottom:3px">Secundă</div>
          <input id="dt-sec"   type="number" min="0" max="59" class="input-field" style="width:65px" placeholder="0">
        </div>
        <button class="btn btn-solar" onclick="dtSetManual()" style="margin-top:16px">Setează Ora</button>
        <button class="btn" onclick="dtFillNow()" style="margin-top:16px" title="Completează cu ora browserului">↙ Din browser</button>
      </div>
      <div id="dt-manual-resp" style="font-family:var(--font-mono);font-size:11px;display:none"></div>
    </div>
  </div>

  <div class="control-group">
    <div class="control-group-title">&#9881;&#65039; Configurație Sistem</div>
    <div id="sys-config" style="font-family:var(--font-mono);font-size:12px;color:var(--text2);line-height:2"></div>
  </div>

  <!-- ── CASETA WHATSAPP ── -->
  <div class="control-group" style="border-top:2px solid #25d366">
    <div class="control-group-title">📱 WhatsApp — Notificări Automatizări</div>
    <div style="padding:8px 0 12px;font-family:var(--font-mono);font-size:11px;color:var(--text3);line-height:1.7">
      Mesajele se trimit via <b style="color:#25d366">CallMeBot</b> (gratuit, fără server propriu).<br>
      <b>Activare (o singură dată per număr):</b><br>
      1. Salvează numărul <b style="color:#fff">+34 644 66 73 00</b> în agenda ta ca "CallMeBot"<br>
      2. Trimite-i pe WhatsApp exact: <b style="color:#25d366">I allow callmebot to send me messages</b><br>
      3. În câteva secunde primești un mesaj cu <b style="color:#fff">apikey</b> — introdu-l mai jos.<br>
      <span style="color:#4b5563">Fiecare număr de telefon are propriul apikey. Numerele internaționale cu +40...</span>
    </div>

    <!-- Lista contacte existente -->
    <div id="wa-contacts-list" style="margin-bottom:14px"></div>

    <!-- Formular adăugare/editare contact -->
    <div style="background:var(--bg3);border:1px solid rgba(37,211,102,0.25);border-radius:10px;padding:14px" id="wa-add-form">
      <div style="font-family:var(--font-display);font-size:11px;letter-spacing:1.5px;color:#25d366;margin-bottom:12px" id="wa-form-title">+ ADAUGĂ CONTACT</div>
      <div style="display:grid;grid-template-columns:1fr 1fr 1fr;gap:10px;margin-bottom:10px">
        <div>
          <div style="font-size:10px;color:var(--text3);margin-bottom:3px">Nume</div>
          <input id="wa-new-name"   type="text"   class="input-field" style="width:100%" placeholder="ex: Ion Popescu">
        </div>
        <div>
          <div style="font-size:10px;color:var(--text3);margin-bottom:3px">Telefon (internațional)</div>
          <input id="wa-new-phone"  type="text"   class="input-field" style="width:100%" placeholder="ex: +40722123456">
        </div>
        <div>
          <div style="font-size:10px;color:var(--text3);margin-bottom:3px">API Key CallMeBot</div>
          <input id="wa-new-apikey" type="text"   class="input-field" style="width:100%" placeholder="ex: 1234567">
        </div>
      </div>
      <div style="display:flex;gap:10px;align-items:center;flex-wrap:wrap">
        <button class="btn" onclick="waSaveContact()" style="background:#25d366;color:#000;font-weight:700">💾 Salvează</button>
        <button class="btn" onclick="waCancelEdit()" id="wa-cancel-btn" style="display:none;background:var(--bg4)">✕ Anulează</button>
        <span id="wa-form-resp" style="font-family:var(--font-mono);font-size:11px;display:none"></span>
      </div>
    </div>
  </div>

</div>

<script>
// ─── WhatsApp Contacts UI ─────────────────────────────────────
let _waContacts = [];
let _waEditId   = null;

async function waLoadContacts() {
  try {
    const r = await fetch('/api/whatsapp/contacts');
    _waContacts = await r.json();
    waRenderContacts();
  } catch(e) { console.warn('waLoadContacts:', e); }
}

function waRenderContacts() {
  const el = document.getElementById('wa-contacts-list');
  if (!el) return;
  if (!_waContacts || _waContacts.length === 0) {
    el.innerHTML = '<div style="font-family:var(--font-mono);font-size:12px;color:var(--text3);padding:8px 0">Niciun contact adăugat.</div>';
    return;
  }
  el.innerHTML = _waContacts.map(ct => `
    <div style="display:flex;align-items:center;gap:10px;padding:10px 12px;background:var(--bg3);border:1px solid var(--border);border-radius:8px;margin-bottom:8px;flex-wrap:wrap">
      <div style="width:8px;height:8px;border-radius:50%;flex-shrink:0;background:${ct.enabled ? '#25d366' : '#374151'}"></div>
      <div style="flex:1;min-width:120px">
        <div style="font-family:var(--font-display);font-size:13px;color:var(--text)">${ct.name}</div>
        <div style="font-family:var(--font-mono);font-size:11px;color:var(--text3)">${ct.phone}</div>
      </div>
      <div style="font-family:var(--font-mono);font-size:11px;color:#4b5563;flex:1;min-width:80px">
        key: ${ct.apikey_masked || '—'}
      </div>
      <div style="display:flex;gap:6px;flex-shrink:0">
        <button class="btn" onclick="waTestContact(${ct.id})" style="font-size:11px;padding:4px 10px;background:rgba(37,211,102,0.15);color:#25d366;border:1px solid rgba(37,211,102,0.3)" title="Trimite mesaj test">📤 Test</button>
        <button class="btn" onclick="waEditContact(${ct.id})" style="font-size:11px;padding:4px 10px" title="Editează">✎</button>
        <button class="btn" onclick="waToggleContact(${ct.id},${ct.enabled})" style="font-size:11px;padding:4px 10px;background:${ct.enabled ? 'rgba(239,68,68,0.1)' : 'rgba(34,197,94,0.1)'};color:${ct.enabled ? '#ef4444' : '#22c55e'}" title="${ct.enabled ? 'Dezactivează' : 'Activează'}">${ct.enabled ? '⏸' : '▶'}</button>
        <button class="btn" onclick="waDeleteContact(${ct.id})" style="font-size:11px;padding:4px 10px;background:rgba(239,68,68,0.1);color:#ef4444" title="Șterge">🗑</button>
      </div>
    </div>
  `).join('');
}

async function waSaveContact() {
  const name   = (document.getElementById('wa-new-name').value   || '').trim();
  const phone  = (document.getElementById('wa-new-phone').value  || '').trim();
  const apikey = (document.getElementById('wa-new-apikey').value || '').trim();
  const respEl = document.getElementById('wa-form-resp');
  if (!name || !phone) {
    waShowResp('Completează Nume și Telefon.', 'var(--danger)'); return;
  }
  try {
    let r, d;
    if (_waEditId !== null) {
      r = await fetch('/api/whatsapp/contacts/' + _waEditId, {
        method: 'PUT', headers: {'Content-Type':'application/json'},
        body: JSON.stringify({name, phone, apikey, enabled: 1})
      });
    } else {
      r = await fetch('/api/whatsapp/contacts', {
        method: 'POST', headers: {'Content-Type':'application/json'},
        body: JSON.stringify({name, phone, apikey})
      });
    }
    d = await r.json();
    if (d.ok) {
      waShowResp(_waEditId !== null ? '✓ Contact actualizat' : '✓ Contact adăugat', '#25d366');
      waCancelEdit();
      await waLoadContacts();
    } else {
      waShowResp('✗ ' + (d.error || 'Eroare'), 'var(--danger)');
    }
  } catch(e) { waShowResp('✗ Eroare rețea', 'var(--danger)'); }
}

function waEditContact(id) {
  const ct = _waContacts.find(c => c.id === id);
  if (!ct) return;
  _waEditId = id;
  document.getElementById('wa-new-name').value   = ct.name;
  document.getElementById('wa-new-phone').value  = ct.phone;
  document.getElementById('wa-new-apikey').value = ct.apikey_masked || '';
  document.getElementById('wa-form-title').textContent = '✎ EDITARE CONTACT';
  document.getElementById('wa-cancel-btn').style.display = 'inline-block';
  document.getElementById('wa-add-form').scrollIntoView({behavior:'smooth'});
}

function waCancelEdit() {
  _waEditId = null;
  document.getElementById('wa-new-name').value   = '';
  document.getElementById('wa-new-phone').value  = '';
  document.getElementById('wa-new-apikey').value = '';
  document.getElementById('wa-form-title').textContent = '+ ADAUGĂ CONTACT';
  document.getElementById('wa-cancel-btn').style.display = 'none';
  const r = document.getElementById('wa-form-resp');
  if (r) r.style.display = 'none';
}

async function waToggleContact(id, currentEnabled) {
  const ct = _waContacts.find(c => c.id === id);
  if (!ct) return;
  try {
    const r = await fetch('/api/whatsapp/contacts/' + id, {
      method: 'PUT', headers: {'Content-Type':'application/json'},
      body: JSON.stringify({name: ct.name, phone: ct.phone, apikey: ct.apikey_masked, enabled: currentEnabled ? 0 : 1})
    });
    const d = await r.json();
    if (d.ok) await waLoadContacts();
  } catch(e) {}
}

async function waDeleteContact(id) {
  if (!confirm('Stergi contactul?')) return;
  try {
    const r = await fetch('/api/whatsapp/contacts/' + id, {method: 'DELETE'});
    const d = await r.json();
    if (d.ok) await waLoadContacts();
    else alert('Eroare: ' + (d.error || 'necunoscuta'));
  } catch(e) {}
}

async function waTestContact(id) {
  const btn = event.currentTarget;
  btn.disabled = true;
  btn.textContent = '⏳';
  try {
    const r = await fetch('/api/whatsapp/test', {
      method: 'POST', headers: {'Content-Type':'application/json'},
      body: JSON.stringify({id})
    });
    const d = await r.json();
    if (d.ok) {
      btn.textContent = '✓';
      btn.style.color = '#25d366';
      setTimeout(() => { btn.textContent = '📤 Test'; btn.disabled = false; btn.style.color = '#25d366'; }, 3000);
    } else {
      btn.textContent = '✗';
      btn.style.color = 'var(--danger)';
      alert('Test eșuat: ' + (d.error || d.body || 'necunoscut'));
      setTimeout(() => { btn.textContent = '📤 Test'; btn.disabled = false; btn.style.color = '#25d366'; }, 3000);
    }
  } catch(e) {
    btn.textContent = '✗';
    btn.style.color = 'var(--danger)';
    setTimeout(() => { btn.textContent = '📤 Test'; btn.disabled = false; btn.style.color = '#25d366'; }, 3000);
  }
}

function waShowResp(msg, color) {
  const el = document.getElementById('wa-form-resp');
  if (!el) return;
  el.textContent = msg;
  el.style.color = color;
  el.style.display = 'inline';
  setTimeout(() => { el.style.display = 'none'; }, 4000);
}
</script>


<!-- AUTOMATIZARI PAGE -->
<div class="page" id="page-auto">

  <div class="control-group">
    <div class="control-group-title">&#129302; Reguli Automatizare</div>
    <div style="color:var(--text2);font-size:12px;font-family:var(--font-mono);margin-bottom:16px;line-height:1.7">
      Regulile sunt evaluate <b style="color:var(--ok)">pe server</b> la fiecare 5 secunde — funcționează chiar dacă browserul este închis.
      Poti seta o regula de program (ora/zile/luni) SAU conditii senzori (pana la 3), si pana la 3 actiuni THEN.
      Log-ul executiilor se actualizeaza din server.
    </div>

    <div style="background:var(--bg2);border:1px solid var(--border);border-radius:10px;padding:16px;margin-bottom:20px">
      <div style="font-family:var(--font-display);font-size:12px;letter-spacing:2px;color:var(--text2);margin-bottom:14px">+ REGULA NOUA</div>

      <div style="font-family:var(--font-display);font-size:11px;letter-spacing:1px;color:var(--solar);margin-bottom:8px">CONDITII (IF)</div>

      <!-- ─── REGULA DE PROGRAM (timp) ─────────────────────────────── -->
      <div id="schedule-rule-block" style="background:var(--bg3);border:1px solid rgba(245,158,11,0.3);border-radius:8px;padding:14px;margin-bottom:12px">
        <div style="display:flex;align-items:center;gap:10px;margin-bottom:10px">
          <input type="checkbox" id="use-schedule" onchange="toggleScheduleBlock()" style="width:16px;height:16px;accent-color:var(--solar)">
          <label for="use-schedule" style="font-family:var(--font-display);font-size:12px;letter-spacing:1px;color:var(--solar);cursor:pointer">
            ⏰ REGULA DE TIP PROGRAM (IF ora + minute + zile + luni + an)
          </label>
        </div>
        <div id="schedule-inputs" style="display:none">
          <div style="display:grid;grid-template-columns:1fr 1fr;gap:10px;margin-bottom:10px">
            <div>
              <div style="font-size:10px;color:var(--text3);margin-bottom:4px">ORA exactă (0-23)</div>
              <input id="sched-hour" type="number" min="0" max="23" value="6" class="input-field" style="width:100%" oninput="schedPreview()">
            </div>
            <div>
              <div style="font-size:10px;color:var(--text3);margin-bottom:4px">MINUTUL exact (0-59)</div>
              <input id="sched-minute" type="number" min="0" max="59" value="30" class="input-field" style="width:100%" oninput="schedPreview()">
            </div>
          </div>
          <div style="margin-bottom:10px">
            <div style="font-size:10px;color:var(--text3);margin-bottom:6px">ZILE SĂPTĂMÂNĂ (nicio bifă = toate zilele)</div>
            <div style="display:flex;flex-wrap:wrap;gap:6px">
              <label style="display:flex;align-items:center;gap:4px;font-size:12px;color:var(--text2);background:var(--bg4);padding:4px 8px;border-radius:5px;cursor:pointer"><input type="checkbox" class="sched-day" value="1" onchange="schedPreview()"> Lun</label>
              <label style="display:flex;align-items:center;gap:4px;font-size:12px;color:var(--text2);background:var(--bg4);padding:4px 8px;border-radius:5px;cursor:pointer"><input type="checkbox" class="sched-day" value="2" onchange="schedPreview()"> Mar</label>
              <label style="display:flex;align-items:center;gap:4px;font-size:12px;color:var(--text2);background:var(--bg4);padding:4px 8px;border-radius:5px;cursor:pointer"><input type="checkbox" class="sched-day" value="3" onchange="schedPreview()"> Mie</label>
              <label style="display:flex;align-items:center;gap:4px;font-size:12px;color:var(--text2);background:var(--bg4);padding:4px 8px;border-radius:5px;cursor:pointer"><input type="checkbox" class="sched-day" value="4" onchange="schedPreview()"> Joi</label>
              <label style="display:flex;align-items:center;gap:4px;font-size:12px;color:var(--text2);background:var(--bg4);padding:4px 8px;border-radius:5px;cursor:pointer"><input type="checkbox" class="sched-day" value="5" onchange="schedPreview()"> Vin</label>
              <label style="display:flex;align-items:center;gap:4px;font-size:12px;color:var(--text2);background:var(--bg4);padding:4px 8px;border-radius:5px;cursor:pointer"><input type="checkbox" class="sched-day" value="6" onchange="schedPreview()"> Sâm</label>
              <label style="display:flex;align-items:center;gap:4px;font-size:12px;color:var(--text2);background:var(--bg4);padding:4px 8px;border-radius:5px;cursor:pointer"><input type="checkbox" class="sched-day" value="7" onchange="schedPreview()"> Dum</label>
            </div>
          </div>
          <div style="margin-bottom:10px">
            <div style="font-size:10px;color:var(--text3);margin-bottom:6px">LUNI (nicio bifă = tot anul)</div>
            <div style="display:flex;flex-wrap:wrap;gap:6px">
              <label style="display:flex;align-items:center;gap:4px;font-size:12px;color:var(--text2);background:var(--bg4);padding:4px 8px;border-radius:5px;cursor:pointer"><input type="checkbox" class="sched-month" value="1" onchange="schedPreview()"> Ian</label>
              <label style="display:flex;align-items:center;gap:4px;font-size:12px;color:var(--text2);background:var(--bg4);padding:4px 8px;border-radius:5px;cursor:pointer"><input type="checkbox" class="sched-month" value="2" onchange="schedPreview()"> Feb</label>
              <label style="display:flex;align-items:center;gap:4px;font-size:12px;color:var(--text2);background:var(--bg4);padding:4px 8px;border-radius:5px;cursor:pointer"><input type="checkbox" class="sched-month" value="3" onchange="schedPreview()"> Mar</label>
              <label style="display:flex;align-items:center;gap:4px;font-size:12px;color:var(--text2);background:var(--bg4);padding:4px 8px;border-radius:5px;cursor:pointer"><input type="checkbox" class="sched-month" value="4" onchange="schedPreview()"> Apr</label>
              <label style="display:flex;align-items:center;gap:4px;font-size:12px;color:var(--text2);background:var(--bg4);padding:4px 8px;border-radius:5px;cursor:pointer"><input type="checkbox" class="sched-month" value="5" onchange="schedPreview()"> Mai</label>
              <label style="display:flex;align-items:center;gap:4px;font-size:12px;color:var(--text2);background:var(--bg4);padding:4px 8px;border-radius:5px;cursor:pointer"><input type="checkbox" class="sched-month" value="6" onchange="schedPreview()"> Iun</label>
              <label style="display:flex;align-items:center;gap:4px;font-size:12px;color:var(--text2);background:var(--bg4);padding:4px 8px;border-radius:5px;cursor:pointer"><input type="checkbox" class="sched-month" value="7" onchange="schedPreview()"> Iul</label>
              <label style="display:flex;align-items:center;gap:4px;font-size:12px;color:var(--text2);background:var(--bg4);padding:4px 8px;border-radius:5px;cursor:pointer"><input type="checkbox" class="sched-month" value="8" onchange="schedPreview()"> Aug</label>
              <label style="display:flex;align-items:center;gap:4px;font-size:12px;color:var(--text2);background:var(--bg4);padding:4px 8px;border-radius:5px;cursor:pointer"><input type="checkbox" class="sched-month" value="9" onchange="schedPreview()"> Sep</label>
              <label style="display:flex;align-items:center;gap:4px;font-size:12px;color:var(--text2);background:var(--bg4);padding:4px 8px;border-radius:5px;cursor:pointer"><input type="checkbox" class="sched-month" value="10" onchange="schedPreview()"> Oct</label>
              <label style="display:flex;align-items:center;gap:4px;font-size:12px;color:var(--text2);background:var(--bg4);padding:4px 8px;border-radius:5px;cursor:pointer"><input type="checkbox" class="sched-month" value="11" onchange="schedPreview()"> Nov</label>
              <label style="display:flex;align-items:center;gap:4px;font-size:12px;color:var(--text2);background:var(--bg4);padding:4px 8px;border-radius:5px;cursor:pointer"><input type="checkbox" class="sched-month" value="12" onchange="schedPreview()"> Dec</label>
            </div>
          </div>
          <div style="display:flex;align-items:center;gap:16px;flex-wrap:wrap">
            <div>
              <div style="font-size:10px;color:var(--text3);margin-bottom:4px">AN (0 = orice an)</div>
              <input id="sched-year" type="number" min="0" max="2099" value="0" class="input-field" style="width:120px" oninput="schedPreview()">
            </div>
            <div style="font-family:var(--font-mono);font-size:11px;color:var(--solar);flex:1;padding-top:16px" id="sched-preview">
              ↑ Completează câmpurile pentru previzualizare
            </div>
          </div>
        </div>
      </div>

      <div style="font-family:var(--font-display);font-size:11px;letter-spacing:1px;color:var(--text3);margin-bottom:6px">+ SAU CONDIȚII SENZORI (IF)</div>
      <div style="display:grid;grid-template-columns:32px 1fr auto 110px;gap:8px;align-items:end;margin-bottom:8px" id="if-row-1">
        <div style="font-family:var(--font-display);font-size:13px;color:var(--text3);padding-bottom:6px;text-align:center">IF</div>
        <div>
          <select id="auto-if-param-1" class="input-field" style="width:100%" onchange="autoUpdateIfUnit(1)">
            <option value="">— Selecteaza parametru senzor —</option>
              <optgroup label="BMS JK">
                <option value="bms.soc">SOC Baterie (%)</option>
                <option value="bms.pack_voltage">Tensiune Pack (V)</option>
                <option value="bms.current">Curent BMS (A) [+=incarcare, -=descarcare]</option>
                <option value="bms.power">Putere BMS (W)</option>
                <option value="bms.cell_min">Tensiune Celula MIN (V)</option>
                <option value="bms.cell_max">Tensiune Celula MAX (V)</option>
                <option value="bms.cell_avg">Tensiune Celula AVG (V)</option>
                <option value="bms.cell_delta">Delta Celule (V)</option>
                <option value="bms.temp1">Temperatura Celule 1 (°C)</option>
                <option value="bms.temp2">Temperatura Celule 2 (°C)</option>
                <option value="bms.temp_mos">Temperatura MOS (°C)</option>
                <option value="bms.temp_avg">Temperatura Medie (°C)</option>
                <option value="bms.capacity_remain">Capacitate Ramasa (Ah)</option>
                <option value="bms.capacity_nominal">Capacitate Nominala (Ah)</option>
                <option value="bms.cycles">Cicluri</option>
                <option value="bms.balancing">Balansare Activa (0/1)</option>
                <option value="bms.balance_current">Curent Balansare (A)</option>
                <option value="bms.charge_switch">Switch Incarcare (0/1)</option>
                <option value="bms.discharge_switch">Switch Descarcare (0/1)</option>
              </optgroup>
              <optgroup label="INVERTOR SUMRY">
                <option value="inv.pv_power">Putere PV1 (W)</option>
                <option value="inv.pv_voltage">Tensiune PV1 (V)</option>
                <option value="inv.pv_current">Curent PV1 (A)</option>
                <option value="inv.pv2_power">Putere PV2 (W)</option>
                <option value="inv.pv2_voltage">Tensiune PV2 (V)</option>
                <option value="inv.pv2_current">Curent PV2 (A)</option>
                <option value="inv.pv_power_total">Putere PV Total (W)</option>
                <option value="inv.grid_voltage">Tensiune Retea (V)</option>
                <option value="inv.grid_freq">Frecventa Retea (Hz)</option>
                <option value="inv.grid_power">Putere Trasa din Retea (W)</option>
                <option value="inv.ac_out_voltage">Tensiune Iesire AC (V)</option>
                <option value="inv.ac_out_active_power">Putere Activa Iesire (W)</option>
                <option value="inv.ac_out_apparent_power">Putere Aparenta Iesire (VA)</option>
                <option value="inv.load_power">Consum Sarcina (W)</option>
                <option value="inv.load_pct">Sarcina Invertor (%)</option>
                <option value="inv.battery_voltage">Tensiune Baterie INV (V)</option>
                <option value="inv.battery_current">Curent Baterie INV (A)</option>
                <option value="inv.battery_capacity">Capacitate Baterie INV (%)</option>
                <option value="inv.battery_discharge_current">Curent Descarcare INV (A)</option>
                <option value="inv.bus_voltage">Tensiune Bus DC (V)</option>
                <option value="inv.inv_temp">Temperatura Invertor (°C)</option>
                <option value="inv.mode">Mod Operare (0-5)</option>
                <option value="inv.charging">Incarcare Activa (0/1)</option>
                <option value="inv.charging_scc">Incarcare SCC (0/1)</option>
                <option value="inv.charging_ac">Incarcare AC (0/1)</option>
                <option value="inv.grid_direction">Directie Retea (1=A+ import, -1=A- export, 0=standby)</option>
                <option value="inv.grid_net_power">Putere Neta Retea (W, negativ=export)</option>
                <option value="inv.float_voltage">Tensiune Float Baterie (V)</option>
                <option value="inv.bulk_voltage">Tensiune Bulk/CV Baterie (V)</option>
              </optgroup>
              <optgroup label="METEO">
                <option value="wx.solar_radiation">Radiație Solară acum (W/m²)</option>
                <option value="wx.temperature">Temperatură aer (°C)</option>
                <option value="wx.cloudcover">Acoperire nori (%)</option>
                <option value="wx.precipitation">Precipitații (mm/h)</option>
              </optgroup>
          </select>
        </div>
        <div>
          <select id="auto-if-op-1" class="input-field" style="width:110px">
            <option value="gt">&gt; mai mare</option>
                <option value="lt">&lt; mai mic</option>
                <option value="gte">&gt;= mai mare/egal</option>
                <option value="lte">&lt;= mai mic/egal</option>
                <option value="eq">= egal</option>
                <option value="neq">!= diferit</option>
          </select>
        </div>
        <div>
          <div style="font-size:10px;color:var(--text3);margin-bottom:3px"><span id="auto-if-unit-1" style="color:var(--solar)"></span></div>
          <input id="auto-if-val-1" type="number" step="any" class="input-field" style="width:100%" placeholder="valoare">
        </div>
      </div>
      <div style="display:grid;grid-template-columns:32px 1fr auto 110px;gap:8px;align-items:end;margin-bottom:8px" id="if-row-2">
        <div style="font-family:var(--font-display);font-size:13px;color:var(--text3);padding-bottom:6px;text-align:center">SI</div>
        <div>
          <div style="font-size:10px;color:var(--text3);margin-bottom:3px">Conditie 2 (optional)</div>
          <select id="auto-if-param-2" class="input-field" style="width:100%" onchange="autoUpdateIfUnit(2)">
            <option value="">— Selecteaza parametru —</option>
              <optgroup label="BMS JK">
                <option value="bms.soc">SOC Baterie (%)</option>
                <option value="bms.pack_voltage">Tensiune Pack (V)</option>
                <option value="bms.current">Curent BMS (A) [+=incarcare, -=descarcare]</option>
                <option value="bms.power">Putere BMS (W)</option>
                <option value="bms.cell_min">Tensiune Celula MIN (V)</option>
                <option value="bms.cell_max">Tensiune Celula MAX (V)</option>
                <option value="bms.cell_avg">Tensiune Celula AVG (V)</option>
                <option value="bms.cell_delta">Delta Celule (V)</option>
                <option value="bms.temp1">Temperatura Celule 1 (°C)</option>
                <option value="bms.temp2">Temperatura Celule 2 (°C)</option>
                <option value="bms.temp_mos">Temperatura MOS (°C)</option>
                <option value="bms.temp_avg">Temperatura Medie (°C)</option>
                <option value="bms.capacity_remain">Capacitate Ramasa (Ah)</option>
                <option value="bms.capacity_nominal">Capacitate Nominala (Ah)</option>
                <option value="bms.cycles">Cicluri</option>
                <option value="bms.balancing">Balansare Activa (0/1)</option>
                <option value="bms.balance_current">Curent Balansare (A)</option>
                <option value="bms.charge_switch">Switch Incarcare (0/1)</option>
                <option value="bms.discharge_switch">Switch Descarcare (0/1)</option>
              </optgroup>
              <optgroup label="INVERTOR SUMRY">
                <option value="inv.pv_power">Putere PV1 (W)</option>
                <option value="inv.pv_voltage">Tensiune PV1 (V)</option>
                <option value="inv.pv_current">Curent PV1 (A)</option>
                <option value="inv.pv2_power">Putere PV2 (W)</option>
                <option value="inv.pv2_voltage">Tensiune PV2 (V)</option>
                <option value="inv.pv2_current">Curent PV2 (A)</option>
                <option value="inv.pv_power_total">Putere PV Total (W)</option>
                <option value="inv.grid_voltage">Tensiune Retea (V)</option>
                <option value="inv.grid_freq">Frecventa Retea (Hz)</option>
                <option value="inv.grid_power">Putere Trasa din Retea (W)</option>
                <option value="inv.ac_out_voltage">Tensiune Iesire AC (V)</option>
                <option value="inv.ac_out_active_power">Putere Activa Iesire (W)</option>
                <option value="inv.ac_out_apparent_power">Putere Aparenta Iesire (VA)</option>
                <option value="inv.load_power">Consum Sarcina (W)</option>
                <option value="inv.load_pct">Sarcina Invertor (%)</option>
                <option value="inv.battery_voltage">Tensiune Baterie INV (V)</option>
                <option value="inv.battery_current">Curent Baterie INV (A)</option>
                <option value="inv.battery_capacity">Capacitate Baterie INV (%)</option>
                <option value="inv.battery_discharge_current">Curent Descarcare INV (A)</option>
                <option value="inv.bus_voltage">Tensiune Bus DC (V)</option>
                <option value="inv.inv_temp">Temperatura Invertor (°C)</option>
                <option value="inv.mode">Mod Operare (0-5)</option>
                <option value="inv.charging">Incarcare Activa (0/1)</option>
                <option value="inv.charging_scc">Incarcare SCC (0/1)</option>
                <option value="inv.charging_ac">Incarcare AC (0/1)</option>
                <option value="inv.grid_direction">Directie Retea (1=A+ import, -1=A- export, 0=standby)</option>
                <option value="inv.grid_net_power">Putere Neta Retea (W, negativ=export)</option>
                <option value="inv.float_voltage">Tensiune Float Baterie (V)</option>
                <option value="inv.bulk_voltage">Tensiune Bulk/CV Baterie (V)</option>
              </optgroup>
              <optgroup label="METEO">
                <option value="wx.solar_radiation">Radiație Solară acum (W/m²)</option>
                <option value="wx.temperature">Temperatură aer (°C)</option>
                <option value="wx.cloudcover">Acoperire nori (%)</option>
                <option value="wx.precipitation">Precipitații (mm/h)</option>
              </optgroup>
          </select>
        </div>
        <div>
          <select id="auto-if-op-2" class="input-field" style="width:110px">
            <option value="gt">&gt; mai mare</option>
                <option value="lt">&lt; mai mic</option>
                <option value="gte">&gt;= mai mare/egal</option>
                <option value="lte">&lt;= mai mic/egal</option>
                <option value="eq">= egal</option>
                <option value="neq">!= diferit</option>
          </select>
        </div>
        <div>
          <div style="font-size:10px;color:var(--text3);margin-bottom:3px"><span id="auto-if-unit-2" style="color:var(--solar)"></span></div>
          <input id="auto-if-val-2" type="number" step="any" class="input-field" style="width:100%" placeholder="valoare">
        </div>
      </div>
      <div style="display:grid;grid-template-columns:32px 1fr auto 110px;gap:8px;align-items:end;margin-bottom:8px" id="if-row-3">
        <div style="font-family:var(--font-display);font-size:13px;color:var(--text3);padding-bottom:6px;text-align:center">SI</div>
        <div>
          <div style="font-size:10px;color:var(--text3);margin-bottom:3px">Conditie 3 (optional)</div>
          <select id="auto-if-param-3" class="input-field" style="width:100%" onchange="autoUpdateIfUnit(3)">
            <option value="">— Selecteaza parametru —</option>
              <optgroup label="BMS JK">
                <option value="bms.soc">SOC Baterie (%)</option>
                <option value="bms.pack_voltage">Tensiune Pack (V)</option>
                <option value="bms.current">Curent BMS (A) [+=incarcare, -=descarcare]</option>
                <option value="bms.power">Putere BMS (W)</option>
                <option value="bms.cell_min">Tensiune Celula MIN (V)</option>
                <option value="bms.cell_max">Tensiune Celula MAX (V)</option>
                <option value="bms.cell_avg">Tensiune Celula AVG (V)</option>
                <option value="bms.cell_delta">Delta Celule (V)</option>
                <option value="bms.temp1">Temperatura Celule 1 (°C)</option>
                <option value="bms.temp2">Temperatura Celule 2 (°C)</option>
                <option value="bms.temp_mos">Temperatura MOS (°C)</option>
                <option value="bms.temp_avg">Temperatura Medie (°C)</option>
                <option value="bms.capacity_remain">Capacitate Ramasa (Ah)</option>
                <option value="bms.capacity_nominal">Capacitate Nominala (Ah)</option>
                <option value="bms.cycles">Cicluri</option>
                <option value="bms.balancing">Balansare Activa (0/1)</option>
                <option value="bms.balance_current">Curent Balansare (A)</option>
                <option value="bms.charge_switch">Switch Incarcare (0/1)</option>
                <option value="bms.discharge_switch">Switch Descarcare (0/1)</option>
              </optgroup>
              <optgroup label="INVERTOR SUMRY">
                <option value="inv.pv_power">Putere PV1 (W)</option>
                <option value="inv.pv_voltage">Tensiune PV1 (V)</option>
                <option value="inv.pv_current">Curent PV1 (A)</option>
                <option value="inv.pv2_power">Putere PV2 (W)</option>
                <option value="inv.pv2_voltage">Tensiune PV2 (V)</option>
                <option value="inv.pv2_current">Curent PV2 (A)</option>
                <option value="inv.pv_power_total">Putere PV Total (W)</option>
                <option value="inv.grid_voltage">Tensiune Retea (V)</option>
                <option value="inv.grid_freq">Frecventa Retea (Hz)</option>
                <option value="inv.grid_power">Putere Trasa din Retea (W)</option>
                <option value="inv.ac_out_voltage">Tensiune Iesire AC (V)</option>
                <option value="inv.ac_out_active_power">Putere Activa Iesire (W)</option>
                <option value="inv.ac_out_apparent_power">Putere Aparenta Iesire (VA)</option>
                <option value="inv.load_power">Consum Sarcina (W)</option>
                <option value="inv.load_pct">Sarcina Invertor (%)</option>
                <option value="inv.battery_voltage">Tensiune Baterie INV (V)</option>
                <option value="inv.battery_current">Curent Baterie INV (A)</option>
                <option value="inv.battery_capacity">Capacitate Baterie INV (%)</option>
                <option value="inv.battery_discharge_current">Curent Descarcare INV (A)</option>
                <option value="inv.bus_voltage">Tensiune Bus DC (V)</option>
                <option value="inv.inv_temp">Temperatura Invertor (°C)</option>
                <option value="inv.mode">Mod Operare (0-5)</option>
                <option value="inv.charging">Incarcare Activa (0/1)</option>
                <option value="inv.charging_scc">Incarcare SCC (0/1)</option>
                <option value="inv.charging_ac">Incarcare AC (0/1)</option>
                <option value="inv.grid_direction">Directie Retea (1=A+ import, -1=A- export, 0=standby)</option>
                <option value="inv.grid_net_power">Putere Neta Retea (W, negativ=export)</option>
                <option value="inv.float_voltage">Tensiune Float Baterie (V)</option>
                <option value="inv.bulk_voltage">Tensiune Bulk/CV Baterie (V)</option>
              </optgroup>
              <optgroup label="METEO">
                <option value="wx.solar_radiation">Radiație Solară acum (W/m²)</option>
                <option value="wx.temperature">Temperatură aer (°C)</option>
                <option value="wx.cloudcover">Acoperire nori (%)</option>
                <option value="wx.precipitation">Precipitații (mm/h)</option>
              </optgroup>
          </select>
        </div>
        <div>
          <select id="auto-if-op-3" class="input-field" style="width:110px">
            <option value="gt">&gt; mai mare</option>
                <option value="lt">&lt; mai mic</option>
                <option value="gte">&gt;= mai mare/egal</option>
                <option value="lte">&lt;= mai mic/egal</option>
                <option value="eq">= egal</option>
                <option value="neq">!= diferit</option>
          </select>
        </div>
        <div>
          <div style="font-size:10px;color:var(--text3);margin-bottom:3px"><span id="auto-if-unit-3" style="color:var(--solar)"></span></div>
          <input id="auto-if-val-3" type="number" step="any" class="input-field" style="width:100%" placeholder="valoare">
        </div>
      </div>

      <div style="font-family:var(--font-display);font-size:11px;letter-spacing:1px;color:var(--bat);margin:12px 0 8px">ACTIUNI (THEN)</div>
      <div style="display:grid;grid-template-columns:32px 1fr 1fr;gap:8px;align-items:end;margin-bottom:8px" id="then-row-1">
        <div style="font-family:var(--font-display);font-size:13px;color:var(--text3);padding-bottom:6px;text-align:center">THEN</div>
        <div>

          <select id="auto-then-action-1" class="input-field" style="width:100%" onchange="autoUpdateThenUI(1)">
            <option value="">— Selecteaza actiune —</option>
              <optgroup label="INVERTOR">
                <option value="inv_cmd_POP00">Prioritate: Utility First (retea)</option>
                <option value="inv_cmd_POP01">Prioritate: Solar First</option>
                <option value="inv_cmd_POP02">Prioritate: SBU</option>
                <option value="inv_cmd_PCP02">Incarcare Baterie: Solar</option>
                <option value="inv_cmd_PCP01">Incarcare Baterie: Solar + Retea</option>
                <option value="inv_cmd_PCP00">Incarcare Baterie: Retea</option>
                <option value="inv_chgcurrent">Seteaza curent incarcare (A)...</option>
                <option value="inv_maxchgcurrent">Seteaza curent max. incarcare totala (A)...</option>
                <option value="inv_pbcv">Seteaza tensiune Back-to-Grid (V)...</option>
                <option value="inv_psdv">Seteaza tensiune Cut-off (V)...</option>
                <option value="inv_floatvoltage">Seteaza tensiune float baterie (V)...</option>
                <option value="inv_bulkvoltage">Seteaza tensiune bulk/CV baterie (V)...</option>
                <option value="inv_cmd_custom">Comanda invertor personalizata...</option>
              </optgroup>
              <optgroup label="BMS JK">
                <option value="bms_charge_on">BMS: Activeaza incarcare</option>
                <option value="bms_charge_off">BMS: Dezactiveaza incarcare</option>
                <option value="bms_discharge_on">BMS: Activeaza descarcare</option>
                <option value="bms_discharge_off">BMS: Dezactiveaza descarcare</option>
                <option value="bms_balance_on">BMS: Activeaza balansare</option>
                <option value="bms_balance_off">BMS: Dezactiveaza balansare</option>
              </optgroup>
              <optgroup label="NOTIFICARE">
                <option value="notify">Notificare browser...</option>
                <option value="whatsapp_notify">📱 Trimite WhatsApp...</option>
              </optgroup>
          </select>
        </div>
        <div id="auto-then-param-wrap-1" style="display:none">
          <div style="font-size:10px;color:var(--text3);margin-bottom:3px">Valoare actiune</div>
          <input id="auto-then-val-1" type="text" class="input-field" style="width:100%" placeholder="ex: 40">
        </div>
      </div>
      <div style="display:grid;grid-template-columns:32px 1fr 1fr;gap:8px;align-items:end;margin-bottom:8px" id="then-row-2">
        <div style="font-family:var(--font-display);font-size:13px;color:var(--text3);padding-bottom:6px;text-align:center">SI</div>
        <div>
          <div style="font-size:10px;color:var(--text3);margin-bottom:3px">Actiune 2 (optional)</div>
          <select id="auto-then-action-2" class="input-field" style="width:100%" onchange="autoUpdateThenUI(2)">
            <option value="">— Selecteaza actiune —</option>
              <optgroup label="INVERTOR">
                <option value="inv_cmd_POP00">Prioritate: Utility First (retea)</option>
                <option value="inv_cmd_POP01">Prioritate: Solar First</option>
                <option value="inv_cmd_POP02">Prioritate: SBU</option>
                <option value="inv_cmd_PCP02">Incarcare Baterie: Solar</option>
                <option value="inv_cmd_PCP01">Incarcare Baterie: Solar + Retea</option>
                <option value="inv_cmd_PCP00">Incarcare Baterie: Retea</option>
                <option value="inv_chgcurrent">Seteaza curent incarcare (A)...</option>
                <option value="inv_maxchgcurrent">Seteaza curent max. incarcare totala (A)...</option>
                <option value="inv_pbcv">Seteaza tensiune Back-to-Grid (V)...</option>
                <option value="inv_psdv">Seteaza tensiune Cut-off (V)...</option>
                <option value="inv_floatvoltage">Seteaza tensiune float baterie (V)...</option>
                <option value="inv_bulkvoltage">Seteaza tensiune bulk/CV baterie (V)...</option>
                <option value="inv_cmd_custom">Comanda invertor personalizata...</option>
              </optgroup>
              <optgroup label="BMS JK">
                <option value="bms_charge_on">BMS: Activeaza incarcare</option>
                <option value="bms_charge_off">BMS: Dezactiveaza incarcare</option>
                <option value="bms_discharge_on">BMS: Activeaza descarcare</option>
                <option value="bms_discharge_off">BMS: Dezactiveaza descarcare</option>
                <option value="bms_balance_on">BMS: Activeaza balansare</option>
                <option value="bms_balance_off">BMS: Dezactiveaza balansare</option>
              </optgroup>
              <optgroup label="NOTIFICARE">
                <option value="notify">Notificare browser...</option>
                <option value="whatsapp_notify">📱 Trimite WhatsApp...</option>
              </optgroup>
          </select>
        </div>
        <div id="auto-then-param-wrap-2" style="display:none">
          <div style="font-size:10px;color:var(--text3);margin-bottom:3px">Valoare actiune</div>
          <input id="auto-then-val-2" type="text" class="input-field" style="width:100%" placeholder="ex: 40">
        </div>
      </div>
      <div style="display:grid;grid-template-columns:32px 1fr 1fr;gap:8px;align-items:end;margin-bottom:8px" id="then-row-3">
        <div style="font-family:var(--font-display);font-size:13px;color:var(--text3);padding-bottom:6px;text-align:center">SI</div>
        <div>
          <div style="font-size:10px;color:var(--text3);margin-bottom:3px">Actiune 3 (optional)</div>
          <select id="auto-then-action-3" class="input-field" style="width:100%" onchange="autoUpdateThenUI(3)">
            <option value="">— Selecteaza actiune —</option>
              <optgroup label="INVERTOR">
                <option value="inv_cmd_POP00">Prioritate: Utility First (retea)</option>
                <option value="inv_cmd_POP01">Prioritate: Solar First</option>
                <option value="inv_cmd_POP02">Prioritate: SBU</option>
                <option value="inv_cmd_PCP02">Incarcare Baterie: Solar</option>
                <option value="inv_cmd_PCP01">Incarcare Baterie: Solar + Retea</option>
                <option value="inv_cmd_PCP00">Incarcare Baterie: Retea</option>
                <option value="inv_chgcurrent">Seteaza curent incarcare (A)...</option>
                <option value="inv_maxchgcurrent">Seteaza curent max. incarcare totala (A)...</option>
                <option value="inv_pbcv">Seteaza tensiune Back-to-Grid (V)...</option>
                <option value="inv_psdv">Seteaza tensiune Cut-off (V)...</option>
                <option value="inv_floatvoltage">Seteaza tensiune float baterie (V)...</option>
                <option value="inv_bulkvoltage">Seteaza tensiune bulk/CV baterie (V)...</option>
                <option value="inv_cmd_custom">Comanda invertor personalizata...</option>
              </optgroup>
              <optgroup label="BMS JK">
                <option value="bms_charge_on">BMS: Activeaza incarcare</option>
                <option value="bms_charge_off">BMS: Dezactiveaza incarcare</option>
                <option value="bms_discharge_on">BMS: Activeaza descarcare</option>
                <option value="bms_discharge_off">BMS: Dezactiveaza descarcare</option>
                <option value="bms_balance_on">BMS: Activeaza balansare</option>
                <option value="bms_balance_off">BMS: Dezactiveaza balansare</option>
              </optgroup>
              <optgroup label="NOTIFICARE">
                <option value="notify">Notificare browser...</option>
                <option value="whatsapp_notify">📱 Trimite WhatsApp...</option>
              </optgroup>
          </select>
        </div>
        <div id="auto-then-param-wrap-3" style="display:none">
          <div style="font-size:10px;color:var(--text3);margin-bottom:3px">Valoare actiune</div>
          <input id="auto-then-val-3" type="text" class="input-field" style="width:100%" placeholder="ex: 40">
        </div>
      </div>

      <div style="display:grid;grid-template-columns:1fr 110px auto;gap:10px;align-items:end;margin-top:12px">
        <div>
          <div style="font-size:11px;color:var(--text3);font-family:var(--font-mono);margin-bottom:4px">DESCRIERE (optional)</div>
          <input id="auto-desc" type="text" class="input-field" style="width:100%" placeholder="ex: Trece pe Solar cand bateria e plina">
        </div>
        <div>
          <div style="font-size:11px;color:var(--text3);font-family:var(--font-mono);margin-bottom:4px">TIMP SUSTINUT (sec)</div>
          <input id="auto-sustain" type="number" min="0" max="3600" value="0" class="input-field" style="width:100%" title="0 = executie imediata. >0 = conditia trebuie sa fie adevarata continuu X secunde. Daca devine falsa, cronometrul se reseteaza.">
          <div style="font-size:10px;color:var(--text3);margin-top:3px">0=imediat, ex: 600=10 min</div>
        </div>
        <div>
          <div style="font-size:11px;color:var(--text3);font-family:var(--font-mono);margin-bottom:4px">COOLDOWN dupa reset (sec)</div>
          <input id="auto-cooldown" type="number" min="10" max="86400" value="60" class="input-field" style="width:100%" title="Dupa ce conditia devine falsa si se reseteaza, cat timp sa astepte inainte sa poata trage din nou">
        </div>
        <button class="btn btn-solar" onclick="autoAddRule()" style="margin-bottom:1px" id="btn-auto-add">+ Adauga</button>
        <button class="btn" onclick="autoResetEditMode()" style="margin-bottom:1px;display:none;background:var(--bg4);color:var(--text2)" id="btn-auto-cancel-edit">&#10005; Anuleaza Edit</button>
      </div>
    </div>

    <div id="auto-rules-list">
      <div style="text-align:center;color:var(--text3);font-family:var(--font-mono);font-size:12px;padding:20px">
        Nicio regula adaugata inca.
      </div>
    </div>
  </div>

  <div class="control-group" style="margin-top:16px">
    <div class="control-group-title">Log Executii Automatizari</div>
    <div id="auto-log" style="font-family:var(--font-mono);font-size:11px;color:var(--text2);max-height:220px;overflow-y:auto;background:var(--bg2);border:1px solid var(--border);border-radius:8px;padding:10px;line-height:1.9">
      <span style="color:var(--text3)">Nicio actiune executata inca.</span>
    </div>
    <div style="margin-top:8px;text-align:right">
      <button class="btn" onclick="autoClearLog()">Sterge log</button>
    </div>
  </div>

</div>

</main>

<script>
// ─── State ───────────────────────────────────────────────────
let lastBms = {};
let lastInv = {};
let lastTodayEnergy = { inject_kwh: 0, import_kwh: 0 };
let devEnabled = { bms: true, inverter: true };
let liveChart, cellsChart;
let histCharts = {};
const liveBuffer = { labels:[], pv:[], load:[], bat_p:[] };
const MAX_LIVE = 60;

// ─── Page Navigation ─────────────────────────────────────────
function showPage(name) {
  document.querySelectorAll('.page').forEach(p => p.classList.remove('active'));
  document.querySelectorAll('.nav-tab').forEach(t => t.classList.remove('active'));
  document.getElementById('page-' + name).classList.add('active');
  event.currentTarget.classList.add('active');
  if (name === 'charts') loadHistoryCharts();
  if (name === 'productie') { loadProductieData(); loadEnergyTables(); }
  if (name === 'controls') { waLoadContacts(); loadInverterParams(); pvInitMap(); }
  if (name === 'setari') loadInverterParams();
}

// ─── Connect / Disconnect ────────────────────────────────────
async function toggleDevice(dev) {
  const enabled = devEnabled[dev];
  try {
    const r = await fetch('/api/' + dev + '/' + (enabled ? 'disconnect' : 'connect'), { method: 'POST' });
    const d = await r.json();
    devEnabled[dev] = d.enabled;
    updateConnBtns();
    showCmdResp((d.enabled ? '▶ ' : '⏹ ') + (dev === 'bms' ? 'JK BMS' : 'SUMRY Invertor') + (d.enabled ? ' conectat' : ' deconectat'), d.enabled ? 'ok' : '');
  } catch(e) {
    showCmdResp('✗ Eroare: ' + e, 'err');
  }
}

function updateConnBtns() {
  updateOneBtn('ctrl-btn-bms',  devEnabled.bms,      'BMS');
  updateOneBtn('ctrl-btn-inv',  devEnabled.inverter,  'INV');
}

function updateOneBtn(id, enabled, label) {
  const btn = document.getElementById(id);
  if (!btn) return;
  if (enabled) {
    btn.textContent = 'Deconectează';
    btn.className = btn.className.replace(/\bbtn(-\w+)?\b/g, '').trim();
    btn.classList.add('btn', 'btn-danger');
  } else {
    btn.textContent = 'Conectează';
    btn.className = btn.className.replace(/\bbtn(-\w+)?\b/g, '').trim();
    btn.classList.add('btn', 'btn-ok');
  }
}

// ─── Bluetooth BMS (JK BMS peste BLE) ─────────────────────────
let bleState = { step: 'scan', devices: [], selected: null, pollTimer: null, error: '', statusText: '', connectedName: '' };

function openBleModal() {
  bleState.step = 'scan';
  bleState.devices = [];
  bleState.selected = null;
  document.getElementById('ble-modal-overlay').classList.add('open');
  renderBleModal();
  bleScan();
}

function closeBleModal() {
  document.getElementById('ble-modal-overlay').classList.remove('open');
  if (bleState.pollTimer) { clearInterval(bleState.pollTimer); bleState.pollTimer = null; }
}

async function bleScan() {
  bleState.step = 'scanning';
  renderBleModal();
  try {
    const r = await fetch('/api/bms/ble/scan', { method: 'POST' });
    const d = await r.json();
    if (d.error) { bleState.step = 'scan-error'; bleState.error = d.error; }
    else { bleState.devices = d.devices || []; bleState.step = 'scan'; }
  } catch (e) {
    bleState.step = 'scan-error'; bleState.error = String(e);
  }
  renderBleModal();
}

function bleSelectDevice(address, name) {
  bleState.selected = { address, name };
  bleState.step = 'password';
  renderBleModal();
}

function bleBackToScan() {
  bleState.step = 'scan';
  bleState.selected = null;
  renderBleModal();
}

async function bleDoConnect() {
  const pwInput = document.getElementById('ble-pw-input');
  const password = pwInput ? pwInput.value : '';
  bleState.step = 'connecting';
  bleState.statusText = 'Se conectează…';
  renderBleModal();
  try {
    const r = await fetch('/api/bms/ble/connect', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ address: bleState.selected.address, name: bleState.selected.name, password })
    });
    const d = await r.json();
    if (d.error) { bleState.step = 'connect-error'; bleState.error = d.error; renderBleModal(); return; }
    blePollStatus();
    bleState.pollTimer = setInterval(blePollStatus, 800);
  } catch (e) {
    bleState.step = 'connect-error'; bleState.error = String(e); renderBleModal();
  }
}

async function blePollStatus() {
  try {
    const r = await fetch('/api/bms/ble/status');
    const d = await r.json();
    if (d.status === 'connected') {
      bleState.step = 'connected';
      bleState.connectedName = d.name || (bleState.selected && bleState.selected.name) || d.address || '';
      if (bleState.pollTimer) { clearInterval(bleState.pollTimer); bleState.pollTimer = null; }
    } else if (d.status === 'error') {
      bleState.step = 'connect-error';
      bleState.error = d.error || 'Eroare conectare Bluetooth';
      if (bleState.pollTimer) { clearInterval(bleState.pollTimer); bleState.pollTimer = null; }
    } else {
      bleState.step = 'connecting';
      bleState.statusText = d.status === 'authenticating' ? 'Se autentifică cu parola…' : 'Se conectează…';
    }
    renderBleModal();
  } catch (e) { /* ignorăm — reîncercăm la următorul poll */ }
}

async function bleDisconnectFromModal() {
  try { await fetch('/api/bms/ble/disconnect', { method: 'POST' }); } catch(e) {}
  bleState.step = 'scan';
  bleState.selected = null;
  renderBleModal();
}

function renderBleModal() {
  const body = document.getElementById('ble-modal-body');
  if (!body) return;

  if (bleState.step === 'scanning') {
    body.innerHTML = `<div class="ble-spinner"></div><div class="ble-status-line">Se scanează dispozitive Bluetooth…</div>`;

  } else if (bleState.step === 'scan-error') {
    body.innerHTML = `<div class="ble-empty">✗ ${bleState.error || 'Eroare la scanare'}</div>
      <div class="control-row" style="justify-content:center;border:none">
        <button class="btn btn-ble" onclick="bleScan()">↺ Reîncearcă</button>
      </div>`;

  } else if (bleState.step === 'scan') {
    if (!bleState.devices.length) {
      body.innerHTML = `<div class="ble-empty">Niciun dispozitiv găsit</div>
        <div class="control-row" style="justify-content:center;border:none">
          <button class="btn btn-ble" onclick="bleScan()">↺ Rescanează</button>
        </div>`;
    } else {
      body.innerHTML = `<div class="ble-device-list">` +
        bleState.devices.map(dv => `
          <div class="ble-device-row" onclick="bleSelectDevice('${dv.address}', '${(dv.name||'').replace(/'/g,"\\'")}')">
            <div>
              <div class="ble-device-name">${dv.name || '(fără nume)'}</div>
              <div class="ble-device-addr">${dv.address}</div>
            </div>
            <div class="ble-device-rssi">${dv.rssi != null ? dv.rssi + ' dBm' : ''}</div>
          </div>`).join('') +
        `</div>
        <div class="control-row" style="justify-content:center;border:none;margin-top:10px">
          <button class="btn" onclick="bleScan()">↺ Rescanează</button>
        </div>`;
    }

  } else if (bleState.step === 'password') {
    body.innerHTML = `
      <div class="control-desc" style="margin-bottom:10px">
        Conectare la <b style="color:var(--text)">${bleState.selected.name || bleState.selected.address}</b><br>
        <span style="font-family:var(--font-mono);font-size:10px">${bleState.selected.address}</span>
      </div>
      <div class="control-row" style="border:none">
        <div style="flex:1">
          <div class="control-label">Parolă JK BMS</div>
          <div class="control-desc">Aceeași parolă folosită și pentru RS485</div>
        </div>
      </div>
      <input class="input-field" id="ble-pw-input" type="password" placeholder="Parolă BMS" style="width:100%;margin:8px 0">
      <div class="control-row" style="justify-content:flex-end;border:none;gap:8px">
        <button class="btn" onclick="bleBackToScan()">← Înapoi</button>
        <button class="btn btn-ble" onclick="bleDoConnect()">Conectează</button>
      </div>`;

  } else if (bleState.step === 'connecting') {
    body.innerHTML = `<div class="ble-spinner"></div>
      <div class="ble-status-line">${bleState.statusText || 'Se conectează…'}</div>`;

  } else if (bleState.step === 'connect-error') {
    body.innerHTML = `<div class="ble-empty">✗ ${bleState.error || 'Eroare conectare'}</div>
      <div class="control-row" style="justify-content:center;border:none;gap:8px">
        <button class="btn" onclick="bleBackToScan()">← Înapoi</button>
      </div>`;

  } else if (bleState.step === 'connected') {
    body.innerHTML = `<div class="ble-status-line" style="color:var(--ok);font-size:14px">✓ Conectat</div>
      <div class="control-desc" style="text-align:center;margin-bottom:14px">${bleState.connectedName || ''}</div>
      <div class="control-row" style="justify-content:center;border:none">
        <button class="btn btn-danger" onclick="bleDisconnectFromModal()">Deconectează</button>
      </div>`;
  }
}

// ─── WiFi Provisioning ───────────────────────────────────────
let wifiState = { step: 'scan', networks: [], selected: null, error: '', statusText: '' };

function openWifiModal() {
  wifiState.step = 'scan';
  wifiState.networks = [];
  wifiState.selected = null;
  document.getElementById('wifi-modal-overlay').classList.add('open');
  renderWifiModal();
  wifiScan();
}

function closeWifiModal() {
  document.getElementById('wifi-modal-overlay').classList.remove('open');
}

async function wifiScan() {
  wifiState.step = 'scanning';
  renderWifiModal();
  try {
    const r = await fetch('/api/wifi/scan', { method: 'POST' });
    const d = await r.json();
    if (d.error) { wifiState.step = 'scan-error'; wifiState.error = d.error; }
    else { wifiState.networks = d.networks || []; wifiState.step = 'scan'; }
  } catch (e) {
    wifiState.step = 'scan-error'; wifiState.error = String(e);
  }
  renderWifiModal();
}

function wifiSelectNetwork(ssid, secured) {
  wifiState.selected = { ssid, secured };
  wifiState.step = secured ? 'password' : 'confirm-open';
  renderWifiModal();
}

function wifiBackToScan() {
  wifiState.step = 'scan';
  wifiState.selected = null;
  renderWifiModal();
}

async function wifiDoConnect() {
  const pwInput = document.getElementById('wifi-pw-input');
  const password = pwInput ? pwInput.value : '';
  wifiState.step = 'connecting';
  wifiState.statusText = 'Se conectează la „' + wifiState.selected.ssid + '”… (poate dura până la 30s)';
  renderWifiModal();
  try {
    const r = await fetch('/api/wifi/connect', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ ssid: wifiState.selected.ssid, password })
    });
    const d = await r.json();
    if (!d.ok) { wifiState.step = 'connect-error'; wifiState.error = d.error || 'Eroare conectare'; renderWifiModal(); return; }
    wifiState.step = 'connected';
    wifiState.connectedInfo = d;
    renderWifiModal();
    refreshWifiStatus();
  } catch (e) {
    wifiState.step = 'connect-error'; wifiState.error = String(e); renderWifiModal();
  }
}

async function wifiDisconnect() {
  try {
    const btn = document.getElementById('ctrl-btn-wifi-disc');
    if (btn) { btn.disabled = true; btn.textContent = 'Se deconectează…'; }
    await fetch('/api/wifi/disconnect', { method: 'POST' });
  } catch (e) { /* ignorăm — starea se resincronizează la refresh */ }
  await refreshWifiStatus();
  const btn = document.getElementById('ctrl-btn-wifi-disc');
  if (btn) { btn.disabled = false; btn.textContent = 'Deconectare'; }
  closeWifiModal();
}

function renderWifiModal() {
  const body = document.getElementById('wifi-modal-body');
  if (!body) return;

  if (wifiState.step === 'scanning') {
    body.innerHTML = `<div class="ble-spinner"></div><div class="ble-status-line">Se scanează rețele WiFi…</div>`;

  } else if (wifiState.step === 'scan-error') {
    body.innerHTML = `<div class="ble-empty">✗ ${wifiState.error || 'Eroare la scanare'}</div>
      <div class="control-row" style="justify-content:center;border:none">
        <button class="btn btn-ble" onclick="wifiScan()">↺ Reîncearcă</button>
      </div>`;

  } else if (wifiState.step === 'scan') {
    if (!wifiState.networks.length) {
      body.innerHTML = `<div class="ble-empty">Nicio rețea găsită</div>
        <div class="control-row" style="justify-content:center;border:none">
          <button class="btn btn-ble" onclick="wifiScan()">↺ Rescanează</button>
        </div>`;
    } else {
      body.innerHTML = `<div class="ble-device-list">` +
        wifiState.networks.map(nw => `
          <div class="ble-device-row" onclick="wifiSelectNetwork('${nw.ssid.replace(/'/g,"\\'")}', ${nw.secured})">
            <div>
              <div class="ble-device-name">${nw.ssid}${nw.in_use ? ' <span style="color:var(--ok);font-size:10px">(activă)</span>' : ''}</div>
              <div class="ble-device-addr">${nw.secured ? '🔒 Securizată' : '🔓 Deschisă'}</div>
            </div>
            <div class="ble-device-rssi">${nw.signal}%</div>
          </div>`).join('') +
        `</div>
        <div class="control-row" style="justify-content:center;border:none;margin-top:10px">
          <button class="btn" onclick="wifiScan()">↺ Rescanează</button>
        </div>`;
    }

  } else if (wifiState.step === 'password') {
    body.innerHTML = `
      <div class="control-desc" style="margin-bottom:10px">
        Conectare la <b style="color:var(--text)">${wifiState.selected.ssid}</b>
      </div>
      <div class="control-row" style="border:none">
        <div style="flex:1">
          <div class="control-label">Parolă WiFi</div>
          <div class="control-desc">Parola rețelei de acasă</div>
        </div>
      </div>
      <input class="input-field" id="wifi-pw-input" type="password" placeholder="Parolă WiFi" style="width:100%;margin:8px 0" onkeydown="if(event.key==='Enter'){event.preventDefault();wifiDoConnect();}">
      <div class="control-row" style="justify-content:flex-end;border:none;gap:8px">
        <button class="btn" onclick="wifiBackToScan()">← Înapoi</button>
        <button class="btn btn-ble" onclick="wifiDoConnect()">Conectează</button>
      </div>`;

  } else if (wifiState.step === 'confirm-open') {
    body.innerHTML = `
      <div class="control-desc" style="margin-bottom:14px;text-align:center">
        Conectare la rețeaua deschisă <b style="color:var(--text)">${wifiState.selected.ssid}</b> (fără parolă)?
      </div>
      <div class="control-row" style="justify-content:center;border:none;gap:8px">
        <button class="btn" onclick="wifiBackToScan()">← Înapoi</button>
        <button class="btn btn-ble" onclick="wifiDoConnect()">Conectează</button>
      </div>`;

  } else if (wifiState.step === 'connecting') {
    body.innerHTML = `<div class="ble-spinner"></div>
      <div class="ble-status-line">${wifiState.statusText || 'Se conectează…'}</div>`;

  } else if (wifiState.step === 'connect-error') {
    body.innerHTML = `<div class="ble-empty">✗ ${wifiState.error || 'Eroare conectare'}</div>
      <div class="control-row" style="justify-content:center;border:none;gap:8px">
        <button class="btn" onclick="wifiBackToScan()">← Înapoi</button>
      </div>`;

  } else if (wifiState.step === 'connected') {
    body.innerHTML = `<div class="ble-status-line" style="color:var(--ok);font-size:14px">✓ Conectat</div>
      <div class="control-desc" style="text-align:center;margin-bottom:14px">
        ${wifiState.connectedInfo && wifiState.connectedInfo.ssid ? wifiState.connectedInfo.ssid : ''}
        ${wifiState.connectedInfo && wifiState.connectedInfo.ip ? '<br>IP: ' + wifiState.connectedInfo.ip : ''}
      </div>
      <div class="control-row" style="justify-content:center;border:none">
        <button class="btn" onclick="closeWifiModal()">Închide</button>
      </div>`;
  }
}

async function refreshWifiStatus() {
  try {
    const r = await fetch('/api/wifi/status');
    const d = await r.json();
    const label = document.getElementById('wifi-status-label');
    const desc  = document.getElementById('wifi-status-desc');
    const disc  = document.getElementById('ctrl-btn-wifi-disc');
    if (!label || !desc) return;
    if (d.mode === 'client') {
      label.textContent = 'Conectat la „' + d.ssid + '”';
      desc.textContent = 'IP: ' + (d.ip || '—');
      if (disc) disc.style.display = 'inline-flex';
    } else if (d.mode === 'ap') {
      label.textContent = 'Hotspot activ — „solardash” (fără parolă)';
      desc.textContent = 'Conectează telefonul la „solardash” apoi accesează 192.168.1.1';
      if (disc) disc.style.display = 'none';
    } else {
      label.textContent = 'Deconectat';
      desc.textContent = 'Niciun WiFi activ pe Raspberry Pi';
      if (disc) disc.style.display = 'none';
    }
  } catch (e) { /* ignorăm — reîncercăm la următorul refresh */ }
}

// ─── Fetch & Update ──────────────────────────────────────────
async function fetchStatus() {
  try {
    const r = await fetch('/api/status');
    const d = await r.json();
    lastBms = d.bms || {};
    lastInv = d.inverter || {};
    // Energie zilnică din status — actualizată la fiecare fetchStatus (3s)
    if (d.today_energy) {
      lastTodayEnergy = d.today_energy;
      const injKwh = parseFloat(d.today_energy.inject_kwh || 0);
      const impKwh = parseFloat(d.today_energy.import_kwh || 0);
      const injEl = document.getElementById("kpi-grid-inj-kwh");
      const impEl = document.getElementById("kpi-grid-imp-kwh");
      if (injEl) injEl.textContent = injKwh.toFixed(2);
      if (impEl) impEl.textContent = impKwh.toFixed(2);
      // Colorare portocaliu daca injectam azi, altfel normal
      const injSpan = injEl ? injEl.parentElement : null;
      if (injSpan) injSpan.style.opacity = injKwh > 0.001 ? "1" : "0.4";
      const impSpan = impEl ? impEl.parentElement : null;
      if (impSpan) impSpan.style.opacity = impKwh > 0.001 ? "1" : "0.4";
    }

    devEnabled.bms      = d.bms_enabled;
    devEnabled.inverter = d.inverter_enabled;
    updateConnBtns();

    // dot-bms / dot-inv sunt acum doar în pagina Setări
    setDot('dot-bms-ctrl', d.bms_connected, d.bms_enabled);
    setDot('dot-inv-ctrl', d.inverter_connected, d.inverter_enabled);

    if (d.server_time) {
      document.getElementById('server-time').textContent = d.server_time.substring(11, 19);
    }

    updateDashboard(lastBms, lastInv);
    updateSchema(lastBms, lastInv);
    updateBMSPage(lastBms);
    updateInverterPage(lastInv);
    updateLiveChart(lastBms, lastInv);
    updateControls(lastBms, lastInv);
    // Pagina Producție: baterie 3D + stâlp live
    updateBat3D(lastBms, lastInv);
    updateTowerLive(lastInv, lastBms);
    // Actualizare tower cu kWh zilnic live (la fiecare fetchStatus, nu doar la 15s)
    // Formula: A- + totalInjectat(cumulat DB) - A+ - totalImportat(cumulat DB)
    // NU se mai folosesc todayInj/todayImp (se resetează la miezul nopții).
    if (lastTodayEnergy && document.getElementById("page-productie")?.classList.contains("active")) {
      const aMinus = _prodSettings.index_aminus || 0;
      const aPlus  = _prodSettings.index_aplus  || 0;
      const dynamicNet = aMinus + _prodTotalInject - aPlus - _prodTotalImport;
      updateTowerFromEnergy(lastTodayEnergy, null, dynamicNet);
    }
    // Regulile sunt evaluate EXCLUSIV pe server (automation_engine_thread).
    // Browserul doar citeste starea — nu mai executa autoEvalAll() local.

    // Update error descriptions
    const bmsErr = document.getElementById('bms-err-desc');
    if (bmsErr && d.bms_error) bmsErr.textContent = 'Eroare: ' + d.bms_error;
    const invErr = document.getElementById('inv-err-desc');
    if (invErr && d.inverter_error) invErr.textContent = 'Eroare: ' + d.inverter_error;

    // Transport BMS (RS485 / Bluetooth) — actualizat din /api/status
    const bmsLabelEl = document.getElementById('bms-conn-label');
    if (bmsLabelEl) {
      bmsLabelEl.textContent = (d.bms_transport === 'ble')
        ? 'JK BMS — Bluetooth' + (d.bms_ble_name ? ' (' + d.bms_ble_name + ')' : '')
        : 'JK BMS — /dev/ttyUSB1 @ 115200 baud';
    }
    if (bmsErr && d.bms_transport === 'ble' && !d.bms_error) {
      bmsErr.textContent = 'BLE · Protocol JK v19 READALL (identic cu RS485)';
    }

    // Status labels in controls
    const ctrlBmsStatus = document.getElementById('ctrl-bms-status');
    if (ctrlBmsStatus) {
      ctrlBmsStatus.innerHTML = d.bms_connected
        ? '<span style="color:var(--ok)">● Online</span>'
        : (d.bms_enabled ? '<span style="color:var(--danger)">● Eroare</span>' : '<span style="color:var(--text3)">● Oprit</span>');
    }
    const ctrlInvStatus = document.getElementById('ctrl-inv-status');
    if (ctrlInvStatus) {
      ctrlInvStatus.innerHTML = d.inverter_connected
        ? '<span style="color:var(--ok)">● Online</span>'
        : (d.inverter_enabled ? '<span style="color:var(--danger)">● Eroare</span>' : '<span style="color:var(--text3)">● Oprit</span>');
    }

    // MQTT dot in header
    const dotMqtt = document.getElementById('dot-mqtt');
    const mqttLbl = document.getElementById('mqtt-status-label');
    if (dotMqtt) {
      if (d.mqtt_connected) {
        dotMqtt.className = 'dot ok';
        if (mqttLbl) mqttLbl.style.color = 'var(--ok)';
      } else {
        dotMqtt.className = 'dot err';
        if (mqttLbl) mqttLbl.style.color = 'var(--danger)';
      }
      if (mqttLbl && d.mqtt_broker) mqttLbl.title = 'MQTT: ' + d.mqtt_broker + (d.mqtt_error ? ' — ' + d.mqtt_error : '');
    }

    document.getElementById('loading').classList.add('hidden');
  } catch(e) {
    console.warn('Fetch error:', e);
  }
}

function setDot(id, connected, enabled) {
  const d = document.getElementById(id);
  if (!enabled) {
    d.className = 'dot off';
  } else {
    d.classList.remove('off');
    d.classList.toggle('ok',  !!connected);
    d.classList.toggle('err', !connected);
  }
}

// ─── Dashboard ───────────────────────────────────────────────
function updateDashboard(b, inv) {
  setText('kpi-pv', fmt(inv.pv_power_total || inv.pv_power, 0));
  const pv2on = (inv.pv2_power || 0) > 0;
  if (pv2on) {
    setText('kpi-pv-v', 'S1:' + fmt(inv.pv_voltage,0) + 'V S2:' + fmt(inv.pv2_voltage,0) + 'V');
    setText('kpi-pv-a', 'S1:' + fmt(inv.pv_current,1) + 'A S2:' + fmt(inv.pv2_current,1) + 'A');
    setText('badge-pv-pct', fmt(inv.pv_power,0) + '+' + fmt(inv.pv2_power,0) + 'W');
  } else {
    setText('kpi-pv-v', fmt(inv.pv_voltage, 1) + 'V');
    setText('kpi-pv-a', fmt(inv.pv_current, 1) + 'A');
    setText('badge-pv-pct', fmt(inv.load_pct, 0) + '% inv');
  }

  // Retea: wattaj mare, voltaj mic
  // Aceeasi logica ca schema flux — Battery mode = 0W din retea
  const gridVolt    = inv.grid_voltage || 0;
  const gridOk      = gridVolt > 200 && gridVolt < 260;
  const _isBatMode  = inv.mode_raw === 'B';
  const _pvPowD     = inv.pv_power_total || inv.pv_power || 0;
  const _loadPowD   = inv.load_power || 0;
  // Puterea consumata de incarcarea bateriei (din BMS: curent pozitiv = incarcare)
  const _batCurD    = b.current || 0;
  const _batChgPwD  = _batCurD > 1 ? Math.abs((b.pack_voltage || inv.battery_voltage || 48) * _batCurD) : 0;
  const _canInjectD = gridOk && !_isBatMode && _pvPowD > _loadPowD + _batChgPwD + 100;
  // Injectie = Productie PV - Consum casa - Consum incarcare baterie
  const _injectD    = _canInjectD ? Math.max(0, Math.round(_pvPowD - _loadPowD - _batChgPwD)) : 0;
  // Putere afisata in card: valoare absoluta, directia prin sageata separata
  let gridPwrKpi = 0;
  let gridArrow  = '';        // '↑' export / '↓' import / ''
  let gridArrowColor = '';
  if (!gridOk)         { gridPwrKpi = 0; gridArrow = ''; }
  else if (_isBatMode) { gridPwrKpi = 0; gridArrow = ''; }
  else if (_injectD)   { gridPwrKpi = _injectD;           gridArrow = '↑'; gridArrowColor = '#f97316'; }
  else                 { gridPwrKpi = Math.max(0, Math.round(_loadPowD + _batChgPwD - _pvPowD)); gridArrow = gridPwrKpi > 10 ? '↓' : ''; gridArrowColor = 'var(--grid2)'; }
  setText('kpi-grid', fmt(gridPwrKpi, 0));
  setText('kpi-grid-v', fmt(gridVolt, 1));
  setText('badge-grid-freq', fmt(inv.grid_freq, 1) + 'Hz');
  // Sageata directie retea
  const arrowEl = document.getElementById('kpi-grid-arrow');
  if (arrowEl) { arrowEl.textContent = gridArrow; arrowEl.style.color = gridArrowColor; }
  // Status: arata directia fluxului
  const _gridStatus = !gridOk ? '✗ Fără rețea'
                    : _isBatMode ? '— standby'
                    : _injectD   ? '↑ A- export'
                    : gridPwrKpi > 10 ? '↓ A+ import'
                    : '— standby';
  setText('kpi-grid-status', _gridStatus);
  // Culoare cifra retea + W copie culoarea
  const gridNumColor = !gridOk ? 'var(--danger)' : _injectD ? '#f97316' : 'var(--grid2)';
  document.getElementById('kpi-grid').style.color = gridNumColor;
  const gridUnitEl = document.getElementById('kpi-grid-unit');
  if (gridUnitEl) gridUnitEl.style.color = gridNumColor;

  const batV = b.pack_voltage || inv.battery_voltage;
  const batA = b.current;
  const batP = b.power;
  // Baterie: wattaj mare, voltaj mic
  setText('kpi-bat', fmt(batP, 0));
  setText('kpi-bat-v', fmt(batV, 2) + 'V');
  setText('kpi-bat-a', fmt(batA, 1) + 'A');
  // W baterie copiaza culoarea cifrei (bat2 = verde)
  { const batUnitEl = document.getElementById('kpi-bat-unit');
    if (batUnitEl) batUnitEl.style.color = 'var(--bat2)'; }

  const soc = b.soc || inv.battery_capacity || 0;
  setText('badge-soc', soc + '%');
  updateSocRing(soc);
  setText('soc-pct', soc + '%');
  document.getElementById('soc-pct').style.color = socColor(soc);

  setText('bms-voltage-d', fmt(batV, 2) + ' V');
  setText('bms-current-d', fmt(batA, 2) + ' A');
  setText('bms-power-d',   fmt(batP, 0) + ' W');
  setText('bms-cap-d',     fmt(b.capacity_remain, 1) + ' Ah');
  setText('bms-delta-d',   fmt(b.cell_delta, 3) + ' V');
  setText('bms-cycles-d',  b.cycles || '—');

  setText('kpi-load', fmt(inv.load_power, 0));
  setText('badge-load-pct', fmt(inv.load_pct, 0) + '%');
  setText('kpi-mode-str', inv.mode_str || '—');
  // W load + W PV copiaza culoarea cifrei
  { const loadUnitEl = document.getElementById('kpi-load-unit');
    if (loadUnitEl) loadUnitEl.style.color = 'var(--load2)'; }
  { const pvUnitEl = document.getElementById('kpi-pv-unit');
    if (pvUnitEl) pvUnitEl.style.color = 'var(--solar)'; }

  setTemp('tb-1',   'tv-1',   b.temp1);
  setTemp('tb-2',   'tv-2',   b.temp2);
  setTemp('tb-mos', 'tv-mos', b.temp_mos);
  setTemp('tb-inv', 'tv-inv', inv.inv_temp);

  const alarms = (b.alarms || []).concat(inv.warnings || []);
  const alarmList = document.getElementById('alarm-list');
  document.getElementById('alarm-count').textContent = alarms.length;
  if (alarms.length === 0) {
    alarmList.innerHTML = '<div class="no-alarms">✓ Sistem OK — Nicio alarmă</div>';
  } else {
    alarmList.innerHTML = alarms.map(a =>
      `<div class="alarm-item"><span class="alarm-icon">⚠</span>${a}</div>`
    ).join('');
  }

  setText('s-mode', inv.mode_str || '—');
  setYN('s-chg-scc', inv.charging_scc);
  setYN('s-chg-ac',  inv.charging_ac);
  setYN('s-balance', b.balancing);
  setYN('s-chsw',    b.charge_switch);
  setYN('s-disw',    b.discharge_switch);
}

// ─── Schema Flux ─────────────────────────────────────────────
function updateSchema(b, inv) {
  // ── Texte noduri ──────────────────────────────────────────
  setText('schema-pv-power', fmt(inv.pv_power_total || inv.pv_power, 0) + ' W');
  setText('schema-pv-vi',    'S1:' + fmt(inv.pv_voltage, 1) + 'V/' + fmt(inv.pv_current, 1) + 'A');
  if ((inv.pv2_power || 0) > 0)
    setText('schema-pv2-label', 'S2: ' + fmt(inv.pv2_voltage,1) + 'V/' + fmt(inv.pv2_current,1) + 'A ' + fmt(inv.pv2_power,0) + 'W');
  else
    setText('schema-pv2-label', '');

  // Grid: putere si directie (A+ consum / A- injectie)
  setText('schema-grid-v',   fmt(inv.grid_voltage, 1) + ' V');
  setText('schema-grid-freq',fmt(inv.grid_freq, 2) + ' Hz');

  setText('schema-soc',     (b.soc != null ? b.soc : '—') + '%');
  setText('schema-bat-v',   fmt(b.pack_voltage || inv.battery_voltage, 2) + ' V');
  setText('schema-bat-a',   fmt(b.current, 1) + ' A');
  setText('schema-bat-rem', fmt(b.capacity_remain, 1) + ' Ah rămași');

  setText('schema-inv-mode', inv.mode_str || 'SUMRY');
  setText('schema-inv-temp', fmt(inv.inv_temp, 0) + '°C');
  setText('schema-bus-v',    'BUS: ' + fmt(inv.bus_voltage, 0) + 'V');
  setText('schema-inv-mode-lcd', inv.mode_str || 'SOLAR FIRST');
  setText('schema-bus-v-lcd', fmt(inv.battery_voltage || inv.bus_voltage, 1) + 'V');
  setText('schema-inv-temp-lcd', fmt(inv.inv_temp, 0) + '°C');

  // Bara SOC baterie
  const socPct = b.soc != null ? b.soc : 0;
  const socBar = document.getElementById('bat-soc-bar-schema');
  const cellBar = document.getElementById('bat-cell-bar-schema');
  const socPctEl = document.getElementById('schema-soc-pct');
  if (socBar) socBar.setAttribute('width', Math.round(socPct * 130 / 100));
  if (cellBar) cellBar.setAttribute('width', Math.round(socPct * 130 / 100));
  if (socPctEl) socPctEl.textContent = (b.soc != null ? b.soc : '—') + '%';

  setText('schema-load-w',   fmt(inv.load_power, 0) + ' W');
  setText('schema-load-pct', fmt(inv.load_pct, 0) + '%');
  setText('schema-ac-out',   fmt(inv.ac_out_voltage, 1) + 'V AC');
  setText('schema-load-va',  fmt(inv.ac_out_apparent_power, 0) + ' VA');

  // badge mod
  const badge = document.getElementById('schema-mode-badge');
  if (badge) badge.textContent = inv.mode_str || '—';

  // ── Logică fluxuri ─────────────────────────────────────────
  const pvOn       = (inv.pv_power_total || inv.pv_power || 0) > 20;
  const gridV      = inv.grid_voltage || 0;
  const gridPresent= gridV > 180;
  const batCurrent = b.current || 0;
  const discharging= batCurrent < -1;    // BMS: negativ = descărcare
  const charging   = batCurrent > 1;     // BMS: pozitiv = încărcare
  const batPower   = Math.abs((b.pack_voltage || inv.battery_voltage || 48) * batCurrent);

  const loadPow    = inv.load_power || 0;
  const pvPow      = inv.pv_power_total || inv.pv_power || 0;
  const isBatteryMode = inv.mode_raw === 'B';
  const batChgPow  = charging ? batPower : 0;
  const canInject  = gridPresent && !isBatteryMode && pvOn && pvPow > loadPow + batChgPow + 100;
  const injectPow  = canInject ? Math.max(0, Math.round(pvPow - loadPow - batChgPow)) : 0;
  const gridConsum = (!isBatteryMode && gridPresent && !injectPow)
                     ? Math.max(0, Math.round(loadPow + batChgPow - pvPow)) : 0;

  // ── Aplică fluxuri cu săgeți direcționate ─────────────────
  // PV → INV (săgeata merge SPRE INV = flow-active merge de la PV la INV)
  setFlow('fd-pv-inv',   null,  pvOn,           fmt(pvPow,0)+'W');
  // BAT → INV (descărcare: săgeata SPRE INV)
  setFlow('fd-bat-inv',  null,  discharging,    fmt(batPower,0)+'W');
  // INV → BAT (încărcare: săgeata SPRE BAT)
  setFlow('fd-inv-bat',  null,  charging,       fmt(batPower,0)+'W');
  // REȚEA → INV (import: săgeata SPRE INV)
  setFlow('fd-grid-inv', null,  gridConsum > 0, fmt(gridConsum,0)+'W');
  // INV → REȚEA (injecție: săgeata SPRE REȚEA)
  setFlow('fd-inv-grid', null,  injectPow > 0,  '↑ '+fmt(injectPow,0)+'W');
  // INV → CONSUM (consum: săgeata SPRE CONSUM)
  setFlow('fd-inv-load', null,  loadPow > 10,   fmt(loadPow,0)+'W');

  // ── Colorare nod REȚEA ────────────────────────────────────
  const gridRect   = document.getElementById('grid-node-rect');
  const gridBar    = document.getElementById('grid-node-bar');
  const gridLbl    = document.getElementById('schema-grid-label');
  const gridPwrEl  = document.getElementById('schema-grid-power');
  const gridDirEl  = document.getElementById('schema-grid-direction');

  if (injectPow > 0) {
    if (gridRect) { gridRect.setAttribute('fill','rgba(249,115,22,0.1)'); gridRect.setAttribute('stroke','#f97316'); }
    if (gridBar)  gridBar.setAttribute('fill','#f97316');
    if (gridLbl)  { gridLbl.setAttribute('fill','#fb923c'); gridLbl.textContent = '↑ REȚEA'; }
    if (gridPwrEl) { gridPwrEl.textContent = fmt(injectPow,0) + ' W'; gridPwrEl.setAttribute('fill','#f97316'); }
    if (gridDirEl) { gridDirEl.textContent = '↑ A- injectat'; gridDirEl.setAttribute('fill','#fb923c'); }
  } else if (gridPresent && gridConsum > 10) {
    if (gridRect) { gridRect.setAttribute('fill','rgba(59,130,246,0.08)'); gridRect.setAttribute('stroke','#3b82f6'); }
    if (gridBar)  gridBar.setAttribute('fill','#3b82f6');
    if (gridLbl)  { gridLbl.setAttribute('fill','#60a5fa'); gridLbl.textContent = '↑ REȚEA'; }
    if (gridPwrEl) { gridPwrEl.textContent = fmt(gridConsum,0) + ' W'; gridPwrEl.setAttribute('fill','#60a5fa'); }
    if (gridDirEl) { gridDirEl.textContent = '↓ A+ consum'; gridDirEl.setAttribute('fill','#94a3b8'); }
  } else if (gridPresent) {
    if (gridRect) { gridRect.setAttribute('fill','rgba(59,130,246,0.08)'); gridRect.setAttribute('stroke','#3b82f6'); }
    if (gridBar)  gridBar.setAttribute('fill','#3b82f6');
    if (gridLbl)  { gridLbl.setAttribute('fill','#60a5fa'); gridLbl.textContent = '↑ REȚEA'; }
    if (gridPwrEl) { gridPwrEl.textContent = '0 W'; gridPwrEl.setAttribute('fill','#60a5fa'); }
    if (gridDirEl) { gridDirEl.textContent = 'standby'; gridDirEl.setAttribute('fill','#4b5563'); }
  } else {
    if (gridRect) { gridRect.setAttribute('fill','rgba(30,30,30,0.4)'); gridRect.setAttribute('stroke','#374151'); }
    if (gridBar)  gridBar.setAttribute('fill','#374151');
    if (gridLbl)  { gridLbl.setAttribute('fill','#6b7280'); gridLbl.textContent = '↑ REȚEA'; }
    if (gridPwrEl) { gridPwrEl.textContent = 'absent'; gridPwrEl.setAttribute('fill','#4b5563'); }
    if (gridDirEl) { gridDirEl.textContent = ''; gridDirEl.setAttribute('fill','#4b5563'); }
  }

  // ── Colorare nod BATERIE ──────────────────────────────────
  const batRect = document.getElementById('bat-node-rect');
  const batBar  = document.getElementById('bat-node-bar');
  if (discharging) {
    if (batRect) batRect.setAttribute('stroke','#34d399');
    if (batBar)  batBar.setAttribute('fill','#34d399');
  } else if (charging) {
    if (batRect) batRect.setAttribute('stroke','#10b981');
    if (batBar)  batBar.setAttribute('fill','#10b981');
  } else {
    if (batRect) batRect.setAttribute('stroke','#374151');
    if (batBar)  batBar.setAttribute('fill','#374151');
  }
}

function setFlow(lineId, labelId, active, labelText) {
  const el = document.getElementById(lineId);
  if (el) {
    el.classList.remove('flow-active', 'flow-off');
    if (active) el.classList.add('flow-active');
    else        el.classList.add('flow-off');
    el.style.opacity = active ? '0.9' : '0';
  }
  // labelId ignorat — schema fara indicatoare (Fix 4)
}

function setFlowLine(lineId, labelId, visible, labelText) {
  setFlow(lineId, labelId, visible, labelText);
}

// ─── BMS Page ────────────────────────────────────────────────
function updateBMSPage(b) {
  if (!b.pack_voltage) return;
  setText('bms-ts', (b.timestamp||'').substring(11,19));
  setText('b-voltage', fmt(b.pack_voltage, 2) + ' V');
  setText('b-current', colorVal(fmt(b.current, 2) + ' A', b.current > 0 ? 'var(--bat2)' : b.current < 0 ? 'var(--solar)' : 'var(--text)'));
  setText('b-power',   fmt(b.power, 0) + ' W');
  setText('b-soc',     (b.soc || '—') + ' %');
  setText('b-cap-rem', fmt(b.capacity_remain, 1) + ' Ah');
  setText('b-cap-nom', fmt(b.capacity_nominal, 1) + ' Ah');
  setText('b-cycles',  b.cycles || '—');
  setText('b-cycle-cap', fmt(b.cycle_capacity, 1) + ' kAh');
  setText('b-t1',   fmt(b.temp1,    1) + '°C');
  setText('b-t2',   fmt(b.temp2,    1) + '°C');
  setText('b-tmos', fmt(b.temp_mos, 1) + '°C');
  setYN('b-bal', b.balancing);
  setText('b-bal-cur', fmt(b.balance_current, 3) + ' A');
  setText('b-ovp', fmt(b.ovp, 3) + ' V');
  setText('b-uvp', fmt(b.uvp, 3) + ' V');

  setText('cell-min',   fmt(b.cell_min,   3));
  setText('cell-avg',   fmt(b.cell_avg,   3));
  setText('cell-max',   fmt(b.cell_max,   3));
  setText('cell-delta', fmt(b.cell_delta, 3));

  if (b.cells && b.cells.length > 0) {
    updateCellsGrid(b.cells, b.cell_min, b.cell_max);
    updateCellsChart(b.cells);
  }
}

function updateCellsGrid(cells, cmin, cmax) {
  const grid = document.getElementById('cells-grid');
  grid.innerHTML = cells.map((v, i) => {
    const warn   = v < 3.0 || v > 3.65;
    const danger = v < 2.8 || v > 3.70;
    return `<div class="cell-item ${danger?'danger':warn?'warn':''}">
      <span class="cell-num">C${String(i+1).padStart(2,'0')}</span>
      <span class="cell-voltage">${v.toFixed(3)}</span>
    </div>`;
  }).join('');
}

// ─── Inverter Page ───────────────────────────────────────────
function updateInverterPage(inv) {
  if (!inv.pv_voltage && !inv.grid_voltage) return;
  // Putere totală PV
  setText('i-pv-w',    fmt(inv.pv_power_total || inv.pv_power, 0) + ' W');
  // MPPT1
  setText('i-pv-v',    fmt(inv.pv_voltage, 1)  + ' V');
  setText('i-pv-a',    fmt(inv.pv_current, 1)  + ' A');
  setText('i-pv1-w',   fmt(inv.pv_power, 0)    + ' W');
  // MPPT2
  setText('i-pv2-v',   fmt(inv.pv2_voltage, 1) + ' V');
  setText('i-pv2-a',   fmt(inv.pv2_current, 1) + ' A');
  setText('i-pv2-w',   fmt(inv.pv2_power, 0)   + ' W');
  setText('i-scc-v',   fmt(inv.battery_voltage_scc,2) + ' V');
  setText('i-grid-v',  fmt(inv.grid_voltage, 1)       + ' V');
  setText('i-grid-f',  fmt(inv.grid_freq, 2)          + ' Hz');
  setText('i-out-v',   fmt(inv.ac_out_voltage, 1)     + ' V');
  setText('i-out-f',   fmt(inv.ac_out_freq, 2)        + ' Hz');
  setText('i-bus-v',   fmt(inv.bus_voltage, 0)        + ' V');
  setText('i-load-w',  fmt(inv.ac_out_active_power,0) + ' W');
  setText('i-load-va', fmt(inv.ac_out_apparent_power,0)+ ' VA');
  setText('i-load-pct',fmt(inv.load_pct, 0)           + ' %');
  setText('i-temp',    fmt(inv.inv_temp, 0)           + ' °C');
  setText('i-mode',    inv.mode_str || '—');
  setText('i-bat-v',   fmt(inv.battery_voltage, 2)    + ' V');
  setText('i-bat-chg', fmt(inv.battery_current, 0)    + ' A');
  setText('i-bat-dis', fmt(inv.battery_discharge_current, 0) + ' A');
  setText('i-bat-cap', fmt(inv.battery_capacity, 0)  + ' %');
  setYN('i-chg-scc', inv.charging_scc);
  setYN('i-chg-ac',  inv.charging_ac);

  const warnList = document.getElementById('inv-warnings-list');
  const warns = inv.warnings || [];
  if (warns.length === 0) {
    warnList.innerHTML = '<div class="no-alarms">✓ Nicio avertizare</div>';
  } else {
    warnList.innerHTML = warns.map(w =>
      `<div class="alarm-item"><span class="alarm-icon">⚠</span>${w}</div>`
    ).join('');
  }
}

// ─── Controls ────────────────────────────────────────────────
function updateControls(b, inv) {
  const chSw  = document.getElementById('sw-charge');
  const diSw  = document.getElementById('sw-discharge');
  const balSw = document.getElementById('sw-balance');
  if (b.charge_switch    !== undefined) chSw.checked  = !!b.charge_switch;
  if (b.discharge_switch !== undefined) diSw.checked  = !!b.discharge_switch;
  if (b.balance_switch   !== undefined) balSw.checked = !!b.balance_switch;
}

async function loadInverterParams() {
  try {
    const r = await fetch('/api/inverter/params');
    const d = await r.json();
    if (!d.ok) { console.warn('loadInverterParams:', d.error); return; }

    // PBCV — revenire la rețea (idx 8, confirmat diagnostic PBCV test)
    const pbcvLive = document.getElementById('pbcv-live');
    if (pbcvLive && d.pbcv != null) pbcvLive.textContent = d.pbcv.toFixed(1);
    const pbcvEl = document.getElementById('pbcv-val');
    if (pbcvEl && d.pbcv != null) pbcvEl.value = d.pbcv.toFixed(1);

    // PSDV — cut-off (idx 9, confirmat diagnostic)
    const psdvLive = document.getElementById('psdv-live');
    if (psdvLive && d.psdv != null) psdvLive.textContent = d.psdv.toFixed(1);
    const psdvEl = document.getElementById('psdv-val');
    if (psdvEl && d.psdv != null) psdvEl.value = d.psdv.toFixed(1);

    // PBFT (float) — idx 11, confirmat diagnostic — PBFT setează idx 11
    const pcvvLive = document.getElementById('pcvv-live');
    if (pcvvLive && d.pcvv != null) pcvvLive.textContent = d.pcvv.toFixed(1);
    const pcvvEl = document.getElementById('pcvv-val');
    if (pcvvEl && d.pcvv != null) pcvvEl.value = d.pcvv.toFixed(1);

    // Bulk — idx 10, read-only, doar afișăm
    const pbftLive = document.getElementById('pbft-live');
    if (pbftLive && d.pbft != null) pbftLive.textContent = d.pbft.toFixed(1);
    const pbftEl = document.getElementById('pbft-val');
    if (pbftEl && d.pbft != null) pbftEl.value = d.pbft.toFixed(1);

    // Curenți
    const mnEl = document.getElementById('mnchgc-val');
    if (mnEl && d.mnchgc != null) mnEl.value = d.mnchgc;
    const muEl = document.getElementById('muchgc-val');
    if (muEl && d.muchgc != null) muEl.value = d.muchgc;

    console.log('QPIRI params:', d);
  } catch(e) {
    console.warn('loadInverterParams error:', e);
  }
}

async function sendInvCmd(cmd) {
  showCmdResp('⏳ Trimitere: ' + cmd + ' …', '');
  try {
    const r = await fetch('/api/inverter/cmd', {
      method:'POST', headers:{'Content-Type':'application/json'},
      body: JSON.stringify({cmd})
    });
    const d = await r.json();
    if (d.ok) {
      showCmdResp('✓ ACK — ' + cmd + ' acceptat', 'ok');
      // Reîncărcăm valorile după 1s ca invertorul să salveze și să verificăm
      setTimeout(async () => {
        await loadInverterParams();
        showCmdResp('✓ ' + cmd + ' confirmat din invertor', 'ok');
      }, 1000);
    } else {
      showCmdResp('✗ ' + cmd + ' refuzat: ' + (d.response || d.error || 'NAK'), 'err');
    }
  } catch(e) {
    showCmdResp('✗ Eroare rețea: ' + e, 'err');
  }
}

function sendInvCmdInput(prefix, inputId, digits) {
  const v = parseInt(document.getElementById(inputId).value);
  sendInvCmd(prefix + String(v).padStart(digits, '0'));
}

function sendInvCmdFloat(prefix, inputId) {
  const v = parseFloat(document.getElementById(inputId).value).toFixed(1);
  sendInvCmd(prefix + v);
}

function sendInvCmdFloatValidated(prefix, inputId, minVal, maxVal) {
  const v = parseFloat(document.getElementById(inputId).value);
  if (isNaN(v)) { showCmdResp('✗ Valoare invalidă', 'err'); return; }
  if (v < minVal || v > maxVal) {
    showCmdResp(`✗ Valoare ${v}V în afara limitei acceptate de invertor (${minVal}–${maxVal}V)`, 'err');
    return;
  }
  sendInvCmd(prefix + v.toFixed(1));
}

async function bmsSwitchWrite(tag, value) {
  showCmdResp('Scriere BMS ' + tag + ' = ' + value + ' …', '');
  try {
    const r = await fetch('/api/bms/write', {
      method:'POST', headers:{'Content-Type':'application/json'},
      body: JSON.stringify({tag, value})
    });
    const d = await r.json();
    if (d.written) showCmdResp('✓ BMS ' + d.written + ' = ' + d.value, 'ok');
    else showCmdResp('✗ ' + (d.error || 'Eroare necunoscută'), 'err');
  } catch(e) {
    showCmdResp('✗ Eroare: ' + e, 'err');
  }
}

function showCmdResp(msg, cls) {
  const el = document.getElementById('cmd-response');
  el.textContent = msg;
  el.className = cls || '';
  el.style.display = 'block';
  if (cls) setTimeout(() => el.style.display = 'none', 4000);
}

// ─── Charts ──────────────────────────────────────────────────
const chartDefaults = {
  responsive: true, maintainAspectRatio: true,
  animation: { duration: 300 },
  plugins: {
    legend: { labels: { color: '#94a3b8', font: { family: 'JetBrains Mono', size: 11 }, boxWidth: 12 } }
  },
  scales: {
    x: { ticks: { color: '#475569', font: { family: 'JetBrains Mono', size: 10 }, maxTicksLimit: 8 },
         grid: { color: 'rgba(255,255,255,0.04)' } },
    y: { ticks: { color: '#475569', font: { family: 'JetBrains Mono', size: 10 } },
         grid: { color: 'rgba(255,255,255,0.04)' } }
  }
};

function initLiveChart() {
  const ctx = document.getElementById('chart-live-power').getContext('2d');
  liveChart = new Chart(ctx, {
    type: 'line',
    data: {
      labels: [],
      datasets: [
        { label: 'PV (W)',    data: [], borderColor: '#f59e0b', backgroundColor: 'rgba(245,158,11,0.1)', tension: 0.3, pointRadius: 0 },
        { label: 'Consum (W)',data: [], borderColor: '#8b5cf6', backgroundColor: 'rgba(139,92,246,0.1)', tension: 0.3, pointRadius: 0 },
        { label: 'Bat. (W)',  data: [], borderColor: '#10b981', backgroundColor: 'rgba(16,185,129,0.05)',tension: 0.3, pointRadius: 0 },
      ]
    },
    options: { ...chartDefaults, animation: { duration: 0 } }
  });
}

function updateLiveChart(b, inv) {
  if (!liveChart) return;
  const now = new Date().toLocaleTimeString('ro', { hour:'2-digit', minute:'2-digit', second:'2-digit' });
  liveBuffer.labels.push(now);
  liveBuffer.pv.push(inv.pv_power_total || inv.pv_power || 0);
  liveBuffer.load.push(inv.load_power || 0);
  liveBuffer.bat_p.push(b.power || 0);
  if (liveBuffer.labels.length > MAX_LIVE) {
    liveBuffer.labels.shift(); liveBuffer.pv.shift();
    liveBuffer.load.shift();   liveBuffer.bat_p.shift();
  }
  liveChart.data.labels          = [...liveBuffer.labels];
  liveChart.data.datasets[0].data = [...liveBuffer.pv];
  liveChart.data.datasets[1].data = [...liveBuffer.load];
  liveChart.data.datasets[2].data = [...liveBuffer.bat_p];
  liveChart.update('none');
}

function initCellsChart() {
  const ctx = document.getElementById('chart-cells').getContext('2d');
  cellsChart = new Chart(ctx, {
    type: 'bar',
    data: { labels: [], datasets: [
      { label: 'Tensiune (V)', data: [], backgroundColor: 'rgba(16,185,129,0.5)', borderColor: '#10b981', borderWidth: 1 }
    ]},
    options: { ...chartDefaults, scales: { ...chartDefaults.scales, y: { ...chartDefaults.scales.y, min: 2.8, max: 3.8 } } }
  });
}

function updateCellsChart(cells) {
  if (!cellsChart) return;
  cellsChart.data.labels = cells.map((_,i) => 'C' + (i+1));
  cellsChart.data.datasets[0].data = cells;
  cellsChart.data.datasets[0].backgroundColor = cells.map(v =>
    v < 3.0 || v > 3.65 ? 'rgba(239,68,68,0.6)' : 'rgba(16,185,129,0.5)'
  );
  cellsChart.update('none');
}

async function loadHistoryCharts() {
  const hours = document.getElementById('chart-hours').value;
  const [bmsRows, invRows] = await Promise.all([
    fetch('/api/history/bms?hours=' + hours).then(r => r.json()),
    fetch('/api/history/inverter?hours=' + hours).then(r => r.json())
  ]);
  const fmtTs = ts => {
    const d = new Date(ts * 1000);
    return d.toLocaleTimeString('ro', {hour:'2-digit', minute:'2-digit'});
  };
  const bmsLabels = bmsRows.map(r => fmtTs(r.ts));
  const invLabels = invRows.map(r => fmtTs(r.ts));

  makeOrUpdateChart('chart-pv-load', 'line', invLabels, [
    { label:'PV (W)',     data: invRows.map(r => r.pv_power),   borderColor:'#f59e0b', tension:0.3, pointRadius:0 },
    { label:'Consum (W)', data: invRows.map(r => r.load_power), borderColor:'#8b5cf6', tension:0.3, pointRadius:0 },
  ]);
  makeOrUpdateChart('chart-soc', 'line', bmsLabels, [
    { label:'SOC (%)', data: bmsRows.map(r => r.soc), borderColor:'#10b981', backgroundColor:'rgba(16,185,129,0.15)', fill:true, tension:0.3, pointRadius:0 },
  ]);
  makeOrUpdateChart('chart-bat-vi', 'line', bmsLabels, [
    { label:'Tensiune (V)', data: bmsRows.map(r => r.voltage), borderColor:'#34d399', tension:0.3, pointRadius:0 },
    { label:'Curent (A)',   data: bmsRows.map(r => r.current), borderColor:'#f59e0b', tension:0.3, pointRadius:0, yAxisID:'y2' },
  ], { y2: { position:'right', grid:{display:false}, ticks:{color:'#475569', font:{family:'JetBrains Mono',size:10}} } });
  makeOrUpdateChart('chart-temps', 'line', bmsLabels, [
    { label:'Celule (°C)',  data: bmsRows.map(r => r.temp_cells), borderColor:'#60a5fa', tension:0.3, pointRadius:0 },
    { label:'MOS (°C)',     data: bmsRows.map(r => r.temp_mos),   borderColor:'#f97316', tension:0.3, pointRadius:0 },
    { label:'Invertor (°C)',data: invRows.map(r => r.inv_temp),   borderColor:'#c084fc', tension:0.3, pointRadius:0 },
  ]);
  makeOrUpdateChart('chart-grid', 'line', invLabels, [
    { label:'Tensiune Rețea (V)', data: invRows.map(r => r.grid_voltage), borderColor:'#3b82f6', tension:0.3, pointRadius:0 },
    { label:'Frecvență (Hz)',     data: invRows.map(r => r.grid_freq),    borderColor:'#94a3b8', tension:0.3, pointRadius:0, yAxisID:'y2' },
  ], { y2: { position:'right', grid:{display:false}, min:49, max:51, ticks:{color:'#475569', font:{family:'JetBrains Mono',size:10}} } });
}

function makeOrUpdateChart(id, type, labels, datasets, extraScales) {
  if (histCharts[id]) {
    histCharts[id].data.labels = labels;
    histCharts[id].data.datasets = datasets;
    histCharts[id].update();
    return;
  }
  const ctx = document.getElementById(id).getContext('2d');
  const opts = JSON.parse(JSON.stringify(chartDefaults));
  if (extraScales) Object.assign(opts.scales, extraScales);
  histCharts[id] = new Chart(ctx, { type, data: { labels, datasets }, options: opts });
}

// ─────────────────────────────────────────────────────────────
// PRODUCȚIE – Baterie 3D + Stâlp 3D + Grafic energie zilnică
// ─────────────────────────────────────────────────────────────
let _energyChart = null;
let _prodSettings = { index_aplus: 0, index_aminus: 0, pret_kwh: 0.85 };
let _prodTotalInject  = 0; // kWh total injectat pe viata
let _prodTotalImport  = 0; // kWh total importat pe viata
let _prodTotalNet     = 0; // kWh net pe viata (inject - import)
let _prodTotalBatChg  = 0; // kWh total incarcat baterie pe viata
let _prodTotalBatDis  = 0; // kWh total descarcat baterie pe viata

async function loadProductieData() {
  const days = parseInt(document.getElementById('prod-days')?.value || 30);
  try {
    const resp = await fetch('/api/energy?days=' + days);
    const data = await resp.json();
    // Actualizăm setările locale din API
    if (data.settings) {
      _prodSettings.index_aplus  = parseFloat(data.settings.index_aplus  || 0);
      _prodSettings.index_aminus = parseFloat(data.settings.index_aminus || 0);
      _prodSettings.pret_kwh     = parseFloat(data.settings.pret_kwh     || 0.85);
      _prodSettings.billing_day  = parseInt(data.settings.billing_day    || 1);
    }
    _prodTotalInject = parseFloat(data.total_inject_kwh  || 0);
    _prodTotalImport = parseFloat(data.total_import_kwh  || 0);
    _prodTotalNet    = parseFloat(data.total_net_kwh     || 0);
    _prodTotalBatChg = parseFloat(data.total_bat_charge_kwh || 0);
    _prodTotalBatDis = parseFloat(data.total_bat_discharge_kwh || 0);

    // Total injectat disponibil:
    // A- (index contor injectat) + total_inject_kwh (acumulat zi de zi în DB)
    //   - A+ (index contor importat) - import_kwh_total (acumulat zi de zi în DB)
    // NU mai folosim todayInj/todayImp (se resetează la miezul nopții).
    // inject_kwh_total și import_kwh_total includ deja ziua de azi → nu se pierd la reset.
    const aMinus   = _prodSettings.index_aminus;
    const aPlus    = _prodSettings.index_aplus;
    const dynamicNet = Math.max(0, aMinus + _prodTotalInject - aPlus - _prodTotalImport);

    updateTowerFromEnergy(data.today, data.history, dynamicNet);
    renderEnergyChart(data.history);
  } catch(e) {
    console.warn('loadProductieData error:', e);
  }
}

// Salvare index setări din pagina Controls
async function saveIndexSettings() {
  const aplus  = parseFloat(document.getElementById('idx-aplus')?.value  || 0);
  const aminus = parseFloat(document.getElementById('idx-aminus')?.value || 0);
  const pret   = parseFloat(document.getElementById('idx-pret')?.value   || 0.85);
  const bilDay = parseInt(document.getElementById('idx-billing-day')?.value || 1);
  const respEl = document.getElementById('idx-save-resp');
  try {
    const r = await fetch('/api/settings', {
      method: 'POST',
      headers: {'Content-Type':'application/json'},
      body: JSON.stringify({ index_aplus: aplus, index_aminus: aminus, pret_kwh: pret, billing_day: bilDay })
    });
    const d = await r.json();
    if (d.ok) {
      _prodSettings = { index_aplus: aplus, index_aminus: aminus, pret_kwh: pret, billing_day: bilDay };
      if (respEl) { respEl.style.display='inline'; respEl.textContent='✓ Salvat'; respEl.style.color='var(--ok)'; setTimeout(()=>{ respEl.style.display='none'; },3000); }
      loadProductieData();
    }
  } catch(e) {
    if (respEl) { respEl.style.display='inline'; respEl.textContent='✗ Eroare'; respEl.style.color='var(--danger)'; }
  }
}

// Încarcă setările în câmpurile din Controls
async function loadIndexSettings() {
  try {
    const r = await fetch('/api/settings');
    const d = await r.json();
    const aEl = document.getElementById('idx-aplus');
    const bEl = document.getElementById('idx-aminus');
    const pEl = document.getElementById('idx-pret');
    if (aEl) aEl.value = parseFloat(d.index_aplus  || 0).toFixed(3);
    if (bEl) bEl.value = parseFloat(d.index_aminus || 0).toFixed(3);
    if (pEl) pEl.value = parseFloat(d.pret_kwh     || 0.85).toFixed(2);
    const bdEl = document.getElementById('idx-billing-day');
    if (bdEl) bdEl.value = parseInt(d.billing_day || 1);
    _prodSettings.index_aplus  = parseFloat(d.index_aplus  || 0);
    _prodSettings.index_aminus = parseFloat(d.index_aminus || 0);
    _prodSettings.pret_kwh     = parseFloat(d.pret_kwh     || 0.85);
    _prodSettings.billing_day  = parseInt(d.billing_day    || 1);
  } catch(e) {}
}

async function resetInjectatDisponibil() {
  const respEl = document.getElementById('idx-reset-resp');
  if (!confirm('Resetezi contorul intern SolarDash (inject_kwh_total și import_kwh_total la 0).\nDupă reset, "Injectat Disponibil" va fi calculat din nou pornind de la indicii A+/A- introduși manual.\n\nContinui?')) return;
  try {
    const r = await fetch('/api/energy/inject/reset', { method: 'POST' });
    const d = await r.json();
    if (d.ok) {
      _prodTotalInject = 0;
      _prodTotalImport = 0;
      _prodTotalNet    = 0;
      if (respEl) { respEl.style.display='inline'; respEl.textContent='✓ Reset efectuat'; respEl.style.color='var(--ok)'; setTimeout(()=>{ respEl.style.display='none'; },4000); }
      // Reîncarcă datele pentru a reflecta noul total
      loadProductieData();
    } else {
      if (respEl) { respEl.style.display='inline'; respEl.textContent='✗ Eroare reset'; respEl.style.color='var(--danger)'; }
    }
  } catch(e) {
    if (respEl) { respEl.style.display='inline'; respEl.textContent='✗ Eroare: ' + e.message; respEl.style.color='var(--danger)'; }
  }
}

// ─── Setări Sistem Solar ──────────────────────────────────────
const AZ_LABELS = {
  0:'N', 22:'NNE', 45:'NE', 67:'ENE', 90:'E', 112:'ESE',
  135:'SE', 157:'SSE', 180:'S', 202:'SSV', 225:'SV',
  247:'VSV', 270:'V', 292:'VNV', 315:'NV', 337:'NNV', 360:'N'
};
function azLabel(deg) {
  let closest = 0, minDiff = 999;
  for (const k of Object.keys(AZ_LABELS)) {
    const diff = Math.abs(deg - +k);
    if (diff < minDiff) { minDiff = diff; closest = k; }
  }
  return AZ_LABELS[closest];
}

function updatePvBadges() {
  const tilt = parseFloat(document.getElementById('pv-tilt')?.value || 30);
  const az   = parseFloat(document.getElementById('pv-azimuth')?.value || 180);
  const tb = document.getElementById('pv-tilt-badge');
  const ab = document.getElementById('pv-azimuth-badge');
  if (tb) {
    if      (tilt < 10)  tb.textContent = 'aproape plat';
    else if (tilt < 25)  tb.textContent = 'putin inclinat';
    else if (tilt < 40)  tb.textContent = '\u2713 optim';
    else if (tilt < 60)  tb.textContent = 'abrupt';
    else                 tb.textContent = 'foarte abrupt';
  }
  if (ab) ab.textContent = azLabel(az);
  updatePvPreview();
}

function updatePvPreview() {
  const kwp  = parseFloat(document.getElementById('pv-kwp')?.value  || 5.0);
  const eff  = parseFloat(document.getElementById('pv-eff')?.value  || 80) / 100;
  const tilt = parseFloat(document.getElementById('pv-tilt')?.value || 30);
  const az   = parseFloat(document.getElementById('pv-azimuth')?.value || 180);
  const prev = document.getElementById('pv-calc-preview');
  if (!prev) return;
  prev.style.display = 'block';
  const oldCfg = {..._pvCfg};
  _pvCfg.kwp = kwp; _pvCfg.efficiency = eff; _pvCfg.tilt = tilt; _pvCfg.azimuth = az;
  const curRadEl = document.getElementById('wx-solar-now');
  const curRad   = parseFloat(curRadEl?.textContent || '0') || 0;
  const nowW     = pvEstimatePowerW(curRad);
  const typDayRad = 5.5;
  const dayEst   = pvEstimateFromRadiation(typDayRad);
  Object.assign(_pvCfg, oldCfg);
  const r1 = document.getElementById('pv-preview-rad');
  const r2 = document.getElementById('pv-preview-now');
  const r3 = document.getElementById('pv-preview-kwh-day');
  if (r1) r1.textContent = curRad;
  if (r2) r2.textContent = nowW + ' W';
  if (r3) r3.textContent = dayEst + ' kWh';
}

// ─── Locație instalare: hartă + căutare adresă ──────────────
let _pvMap = null, _pvMarker = null;

function pvInitMap() {
  const mapEl = document.getElementById('pv-map');
  if (!mapEl || typeof L === 'undefined') return;
  if (_pvMap) { setTimeout(() => _pvMap.invalidateSize(), 100); return; }
  const lat = parseFloat(document.getElementById('pv-lat')?.value) || 44.494;
  const lon = parseFloat(document.getElementById('pv-lon')?.value) || 24.331;
  _pvMap = L.map('pv-map').setView([lat, lon], 12);
  L.tileLayer('https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png', {
    maxZoom: 19,
    attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a>'
  }).addTo(_pvMap);
  _pvMarker = L.marker([lat, lon], { draggable: true }).addTo(_pvMap);
  _pvMarker.on('dragend', () => {
    const p = _pvMarker.getLatLng();
    pvSetLatLon(p.lat, p.lng);
    pvReverseGeocode(p.lat, p.lng);
  });
  _pvMap.on('click', (e) => {
    _pvMarker.setLatLng(e.latlng);
    pvSetLatLon(e.latlng.lat, e.latlng.lng);
    pvReverseGeocode(e.latlng.lat, e.latlng.lng);
  });
  setTimeout(() => _pvMap.invalidateSize(), 150);
}

function pvSetLatLon(lat, lon) {
  const latEl = document.getElementById('pv-lat');
  const lonEl = document.getElementById('pv-lon');
  if (latEl) latEl.value = lat.toFixed(4);
  if (lonEl) lonEl.value = lon.toFixed(4);
}

function pvSyncMapFromInputs() {
  const lat = parseFloat(document.getElementById('pv-lat')?.value);
  const lon = parseFloat(document.getElementById('pv-lon')?.value);
  if (isNaN(lat) || isNaN(lon) || !_pvMap || !_pvMarker) return;
  _pvMarker.setLatLng([lat, lon]);
  _pvMap.setView([lat, lon], _pvMap.getZoom());
}

function pvOnManualLatLonChange() {
  const lat = parseFloat(document.getElementById('pv-lat')?.value);
  const lon = parseFloat(document.getElementById('pv-lon')?.value);
  if (isNaN(lat) || isNaN(lon)) return;
  pvSyncMapFromInputs();
  pvReverseGeocode(lat, lon);
}

// Construiește un nume scurt "Localitate, Județ" dintr-un obiect address Nominatim
function pvBuildLocationLabel(addr, fallbackDisplayName) {
  if (addr) {
    const settlement = addr.city || addr.town || addr.village || addr.municipality || addr.suburb || '';
    let region = addr.county || addr.state || '';
    region = region.replace(/^Jude[țt]ul\s+/i, '').trim();
    if (settlement && region && region !== settlement) return settlement + ', ' + region;
    if (settlement) return settlement;
    if (region) return region;
  }
  if (fallbackDisplayName) return fallbackDisplayName.split(',').slice(0, 2).join(',').trim();
  return '';
}

function pvUpdateWeatherTitle(name) {
  const el = document.getElementById('wx-location-name');
  if (el && name) el.textContent = name;
}

async function pvReverseGeocode(lat, lon) {
  if (isNaN(lat) || isNaN(lon)) return;
  const nameEl = document.getElementById('pv-location-name');
  const statusEl = document.getElementById('pv-addr-status');
  try {
    const url = `https://nominatim.openstreetmap.org/reverse?format=json&lat=${lat}&lon=${lon}&zoom=12&addressdetails=1`;
    const r = await fetch(url, { headers: { 'Accept-Language': 'ro' } });
    const res = await r.json();
    const label = pvBuildLocationLabel(res.address, res.display_name);
    if (label) {
      if (nameEl) nameEl.value = label;
      pvUpdateWeatherTitle(label);
      if (statusEl) statusEl.textContent = '✓ Locație detectată: ' + label;
    }
  } catch(e) {
    console.warn('pvReverseGeocode error:', e);
  }
}

async function pvSearchAddress() {
  const q = document.getElementById('pv-addr-search')?.value.trim();
  const statusEl = document.getElementById('pv-addr-status');
  const resEl = document.getElementById('pv-addr-results');
  if (!q) { if (statusEl) statusEl.textContent = 'Introdu o adresă de căutat (țară, județ, oraș, stradă).'; return; }
  if (statusEl) statusEl.textContent = '⏳ Căutare...';
  if (resEl) { resEl.style.display = 'none'; resEl.innerHTML = ''; }
  try {
    const url = 'https://nominatim.openstreetmap.org/search?format=json&addressdetails=1&limit=6&q=' + encodeURIComponent(q);
    const r = await fetch(url, { headers: { 'Accept-Language': 'ro' } });
    const results = await r.json();
    if (!results.length) {
      if (statusEl) statusEl.textContent = '✗ Nicio adresă găsită. Încearcă o formulare mai simplă.';
      return;
    }
    if (statusEl) statusEl.textContent = results.length + ' rezultate — selectează adresa corectă:';
    if (resEl) {
      resEl.innerHTML = '';
      results.forEach(res => {
        const item = document.createElement('div');
        item.style.cssText = 'padding:8px 10px;cursor:pointer;border-bottom:1px solid var(--border);font-family:var(--font-mono);font-size:11px;color:var(--text2)';
        item.textContent = res.display_name;
        item.onmouseover = () => item.style.background = 'var(--bg4)';
        item.onmouseout  = () => item.style.background = 'transparent';
        item.onclick = () => pvSelectAddrResult(res);
        resEl.appendChild(item);
      });
      resEl.style.display = 'block';
    }
  } catch(e) {
    if (statusEl) statusEl.textContent = '✗ Eroare căutare: ' + e;
  }
}

function pvSelectAddrResult(res) {
  const lat = parseFloat(res.lat);
  const lon = parseFloat(res.lon);
  pvSetLatLon(lat, lon);
  pvInitMap();
  pvSyncMapFromInputs();
  if (_pvMap) _pvMap.setView([lat, lon], 15);
  const label = pvBuildLocationLabel(res.address, res.display_name);
  const nameEl = document.getElementById('pv-location-name');
  if (nameEl && label) nameEl.value = label;
  pvUpdateWeatherTitle(label);
  const resEl = document.getElementById('pv-addr-results');
  const statusEl = document.getElementById('pv-addr-status');
  if (resEl) { resEl.style.display = 'none'; resEl.innerHTML = ''; }
  if (statusEl) statusEl.textContent = '✓ Locație setată: ' + res.display_name;
  updatePvPreview();
}

async function savePvSettings() {
  const lat  = parseFloat(document.getElementById('pv-lat')?.value);
  const lon  = parseFloat(document.getElementById('pv-lon')?.value);
  const tilt = parseFloat(document.getElementById('pv-tilt')?.value);
  const az   = parseFloat(document.getElementById('pv-azimuth')?.value);
  const kwp  = parseFloat(document.getElementById('pv-kwp')?.value);
  const eff  = parseFloat(document.getElementById('pv-eff')?.value) / 100;
  const locName = document.getElementById('pv-location-name')?.value.trim() || '';
  if ([lat, lon, tilt, az, kwp, eff].some(v => isNaN(v))) {
    alert('Completati toate campurile cu valori numerice valide.'); return;
  }
  try {
    const resp = await fetch('/api/settings', {
      method: 'POST',
      headers: {'Content-Type':'application/json'},
      body: JSON.stringify({ pv_lat: lat, pv_lon: lon, pv_tilt: tilt,
                             pv_azimuth: az, pv_kwp: kwp, pv_efficiency: eff,
                             pv_location_name: locName })
    });
    const d = await resp.json();
    if (d.ok) {
      _pvCfg = { lat, lon, tilt, azimuth: az, kwp, efficiency: eff };
      _wxData = null; _wxLastFetch = 0;
      fetchWeather();
      pvUpdateWeatherTitle(locName);
      const el = document.getElementById('pv-save-resp');
      if (el) { el.textContent = '\u2713 Salvat'; el.style.display = 'inline'; setTimeout(() => el.style.display='none', 2500); }
    }
  } catch(e) { alert('Eroare salvare: ' + e); }
}

async function loadPvSettings() {
  try {
    const resp = await fetch('/api/settings');
    const d = await resp.json();
    const set = (id, val) => { const el = document.getElementById(id); if (el) el.value = val; };
    set('pv-lat',     parseFloat(d.pv_lat        || 44.494).toFixed(4));
    set('pv-lon',     parseFloat(d.pv_lon        || 24.331).toFixed(4));
    set('pv-tilt',    parseFloat(d.pv_tilt       || 30).toFixed(0));
    set('pv-azimuth', parseFloat(d.pv_azimuth    || 180).toFixed(0));
    set('pv-kwp',     parseFloat(d.pv_kwp        || 5.0).toFixed(1));
    set('pv-eff',     Math.round(parseFloat(d.pv_efficiency || 0.80) * 100));
    const locName = d.pv_location_name || 'Curtișoara, Olt';
    set('pv-location-name', locName);
    pvUpdateWeatherTitle(locName);
    _pvCfg = {
      lat:        parseFloat(d.pv_lat        || 44.494),
      lon:        parseFloat(d.pv_lon        || 24.331),
      tilt:       parseFloat(d.pv_tilt       || 30),
      azimuth:    parseFloat(d.pv_azimuth    || 180),
      kwp:        parseFloat(d.pv_kwp        || 5.0),
      efficiency: parseFloat(d.pv_efficiency || 0.80),
    };
    updatePvBadges();
    pvSyncMapFromInputs();
  } catch(e) { console.warn('loadPvSettings error:', e); }
}


function updateBat3D(b, inv) {
  if (!document.getElementById('page-productie').classList.contains('active')) return;
  const soc = b.soc ?? 0;
  const batV = b.pack_voltage || inv.battery_voltage || 48;
  const batA = b.current || 0;
  const capNom = b.capacity_nominal || 0;
  const capRem = b.capacity_remain || 0;
  // kWh rămași: capacity_remain(Ah) × tensiune / 1000
  const kwhRem = capRem > 0 ? (capRem * batV / 1000.0) : (soc / 100 * capNom * batV / 1000.0);

  // ── SOC fill pe față: rect clipat de jos în sus ──
  const BAT_TOP = 60, BAT_H = 198;
  const fillH   = Math.max(0, Math.min(BAT_H, BAT_H * soc / 100));
  const fillY   = BAT_TOP + BAT_H - fillH;
  const clipRect = document.getElementById('bat-fill-rect');
  if (clipRect) { clipRect.setAttribute('y', fillY); clipRect.setAttribute('height', fillH); }

  // ── Bara laterala ──
  const sideBar = document.getElementById('bat3d-side-bar');
  if (sideBar) {
    sideBar.setAttribute('y',      (258 - fillH).toString());
    sideBar.setAttribute('height', fillH.toString());
  }

  // ── Culoare fill în funcție de SOC ──
  const fillElem = document.getElementById('bat-soc-fill');
  if (fillElem) {
    fillElem.setAttribute('fill',
      soc > 60 ? 'url(#bg-bat-fill)' :
      soc > 30 ? '#d97706' : '#dc2626'
    );
  }

  // ── Texte ──
  const socEl  = document.getElementById('bat3d-soc-pct');
  const kwhEl  = document.getElementById('bat3d-kwh');
  if (socEl) socEl.textContent  = (soc !== undefined ? soc.toFixed(0) : '—') + '%';
  if (kwhEl) kwhEl.textContent  = (kwhRem > 0 ? kwhRem.toFixed(2) : '—') + ' kWh';

  // ── Glow dacă încarcă ──
  const charging = batA > 1;
  const glowEl = document.getElementById('bat3d-charge-glow');
  if (glowEl) {
    glowEl.setAttribute('stroke-width', charging ? '2.5' : '0');
    glowEl.setAttribute('opacity',      charging ? '0.6'  : '0');
  }

  // ── Info sub svg ──
  const el = id => document.getElementById(id);
  if (el('bat3d-v'))      el('bat3d-v').textContent      = fmt(batV,2) + ' V';
  if (el('bat3d-a'))      el('bat3d-a').textContent      = fmt(batA,1) + ' A';
  if (el('bat3d-nom'))    el('bat3d-nom').textContent    = fmt(capNom,1) + ' Ah';
  if (el('bat3d-status')) {
    const st = batA > 1 ? '⚡ Încărcare' : batA < -1 ? '↓ Descărcare' : '— Standby';
    const co = batA > 1 ? '#34d399' : batA < -1 ? '#f59e0b' : 'var(--text3)';
    el('bat3d-status').textContent  = st;
    el('bat3d-status').style.color  = co;
  }
}

function updateTowerFromEnergy(today, history, dynamicNet) {
  const todayInj = today?.inject_kwh ?? 0;
  const todayImp = today?.import_kwh ?? 0;
  const todayPv  = today?.pv_kwh     ?? 0;
  const todayBatChg = today?.bat_charge_kwh    ?? 0;
  const todayBatDis = today?.bat_discharge_kwh ?? 0;

  // Total injectat disponibil — nu scade sub 0
  const totalNetDisp = Math.max(0, (dynamicNet != null) ? dynamicNet : 0);

  const pret = _prodSettings.pret_kwh || 0.85;
  const bilDay = _prodSettings.billing_day || 1;
  const ronTodayInj = todayInj * pret;
  const ronTodayImp = todayImp * pret;

  // TOTAL CONS. = import din perioada de facturare curentă (de la ultima scadență până azi)
  const now = new Date();
  let bilStart;
  if (now.getDate() >= bilDay) {
    bilStart = new Date(now.getFullYear(), now.getMonth(), bilDay);
  } else {
    // Suntem înainte de ziua de facturare — perioada a început luna trecută
    bilStart = new Date(now.getFullYear(), now.getMonth() - 1, bilDay);
  }
  const bilStartStr = bilStart.toISOString().slice(0, 10);
  const totalImpBilling = history
    ? history.filter(r => r.date >= bilStartStr).reduce((s, r) => s + (r.import_kwh || 0), 0)
    : 0;
  // Adăugăm și importul de azi dacă nu e deja în history
  const todayStr = new Date().toISOString().slice(0, 10);
  const todayInHistory = history ? history.some(r => r.date === todayStr) : false;
  const totalImpMonth = todayInHistory ? totalImpBilling : totalImpBilling + todayImp;
  const ronTotalImp = totalImpMonth * pret;
  const ronTotalDisp = Math.abs(totalNetDisp) * pret;

  const el = id => document.getElementById(id);

  // Bula mare: azi injectat + total disponibil
  if (el('twr-kwh-today-ext')) el('twr-kwh-today-ext').textContent = todayInj.toFixed(2) + ' kWh';
  if (el('twr-kwh-total-ext')) {
    el('twr-kwh-total-ext').textContent = (totalNetDisp >= 0 ? '+' : '') + totalNetDisp.toFixed(2) + ' kWh';
    el('twr-kwh-total-ext').style.color = totalNetDisp >= 0 ? 'rgba(251,146,60,0.8)' : 'var(--danger)';
  }

  // Info sub stâlp
  if (el('twr3d-today'))  el('twr3d-today').textContent  = todayInj.toFixed(2) + ' kWh';
  if (el('twr3d-import')) el('twr3d-import').textContent = todayImp.toFixed(2) + ' kWh';
  if (el('twr3d-pv'))     el('twr3d-pv').textContent     = todayPv.toFixed(2)  + ' kWh';
  if (el('twr3d-total')) {
    el('twr3d-total').textContent = (totalNetDisp >= 0 ? '+' : '') + totalNetDisp.toFixed(2) + ' kWh';
    el('twr3d-total').style.color = totalNetDisp >= 0 ? '#fb923c' : 'var(--danger)';
  }

  // RON casete
  if (el('twr3d-ron-today-inj')) el('twr3d-ron-today-inj').textContent = ronTodayInj.toFixed(2) + ' RON';
  if (el('twr3d-ron-today-imp')) el('twr3d-ron-today-imp').textContent = ronTodayImp.toFixed(2) + ' RON';
  if (el('twr3d-ron-total-inj')) el('twr3d-ron-total-inj').textContent = ronTotalDisp.toFixed(2) + ' RON';
  if (el('twr3d-ron-total-imp')) el('twr3d-ron-total-imp').textContent = ronTotalImp.toFixed(2) + ' RON';

  // Stats baterie
  if (el('bat-kwh-today-chg-ext')) el('bat-kwh-today-chg-ext').textContent = todayBatChg.toFixed(2) + ' kWh';
  if (el('bat-kwh-total-chg-ext')) el('bat-kwh-total-chg-ext').textContent = _prodTotalBatChg.toFixed(2) + ' kWh';
  if (el('bat3d-chg-today'))  el('bat3d-chg-today').textContent  = todayBatChg.toFixed(2) + ' kWh';
  if (el('bat3d-dis-today'))  el('bat3d-dis-today').textContent  = todayBatDis.toFixed(2) + ' kWh';
  if (el('bat3d-chg-total'))  el('bat3d-chg-total').textContent  = _prodTotalBatChg.toFixed(2) + ' kWh';
  if (el('bat3d-dis-total'))  el('bat3d-dis-total').textContent  = _prodTotalBatDis.toFixed(2) + ' kWh';

  // Moneda stâlp proportional cu totalNetDisp
  const twrCoinEl = document.getElementById('svg-coin-twr');
  if (twrCoinEl) {
    const coinPx = Math.max(30, Math.min(60, 30 + Math.abs(totalNetDisp) / 20));
    twrCoinEl.style.width  = coinPx + 'px';
    twrCoinEl.style.height = coinPx + 'px';
  }
}

function updateTowerLive(inv, b) {
  if (!document.getElementById('page-productie')?.classList.contains('active')) return;
  // Putere injectata live
  const pvPow  = inv.pv_power_total || inv.pv_power || 0;
  const load   = inv.load_power || 0;
  const batV   = b.pack_voltage || inv.battery_voltage || 48;
  const batA   = b.current || 0;
  const chgW   = batA > 1 ? Math.abs(batA * batV) : 0;
  const gridV  = inv.grid_voltage || 0;
  const isBat  = inv.mode_raw === 'B';
  const canInj = gridV > 180 && !isBat && pvPow > load + chgW + 100;
  const injW   = canInj ? Math.max(0, Math.round(pvPow - load - chgW)) : 0;

  // Text putere injectată live — AFARA SVG
  const wExt = document.getElementById('twr-inject-w-ext');
  if (wExt) {
    if (injW > 0) {
      wExt.textContent = '↑ ' + fmt(injW,0) + ' W injectat';
      wExt.style.display = 'inline';
    } else {
      wExt.style.display = 'none';
    }
  }
  // Animă particulele pe fire când injectăm
  const pEl = document.getElementById('twr-particles');
  if (pEl) pEl.setAttribute('opacity', injW > 50 ? '1' : '0');

  // Monedă baterie: proporțional cu SOC
  const soc = b.soc ?? 0;
  const batCoinEl = document.getElementById('bat-coin-circle');
  if (batCoinEl) {
    const rVal = Math.max(14, Math.min(22, 10 + soc * 0.12));
    batCoinEl.setAttribute('r', rVal);
  }
  const batKwhExtEl = document.getElementById('bat3d-kwh-rem-ext');
  if (batKwhExtEl) {
    const capRem = b.capacity_remain || 0;
    const kwhRem = capRem > 0 ? (capRem * batV / 1000) : (soc / 100 * (b.capacity_nominal||0) * batV / 1000);
    batKwhExtEl.textContent = kwhRem > 0 ? kwhRem.toFixed(2) + ' kWh răm.' : '—';
  }

  // ── Total injectat disponibil live: A- + azi_injectat - A+ - azi_importat ──
  // Nota: azi_injectat si azi_importat nu se pot citi live direct, dar _prodTotalNet
  // (inject_total - import_total de server) combinate cu indicii din contor dau valoarea corecta.
  // Formula exacta: A- + todayInj - A+ - todayImp  (actualizata de loadProductieData la fiecare poll)
  // Live updatam doar puterea W injectata momentan; kWh-urile zilnice vin din loadProductieData (la fiecare fetch).
  const el = id => document.getElementById(id);
}

function renderEnergyChart(history) {
  const labels = history.map(r => r.date.slice(5)); // MM-DD
  const inj  = history.map(r => +(r.inject_kwh || 0).toFixed(3));
  const imp  = history.map(r => +(r.import_kwh || 0).toFixed(3));
  const pv   = history.map(r => +(r.pv_kwh     || 0).toFixed(3));

  const ctx = document.getElementById('chart-energy-daily');
  if (!ctx) return;

  // Gradient portocaliu pentru injecție
  const ctxRef = ctx.getContext('2d');
  const gradInj = ctxRef.createLinearGradient(0,0,0,300);
  gradInj.addColorStop(0, 'rgba(249,115,22,0.95)');
  gradInj.addColorStop(1, 'rgba(249,115,22,0.45)');
  const gradImp = ctxRef.createLinearGradient(0,0,0,300);
  gradImp.addColorStop(0, 'rgba(59,130,246,0.85)');
  gradImp.addColorStop(1, 'rgba(59,130,246,0.35)');
  const gradPv = ctxRef.createLinearGradient(0,0,0,300);
  gradPv.addColorStop(0, 'rgba(245,158,11,0.70)');
  gradPv.addColorStop(1, 'rgba(245,158,11,0.20)');

  const opts = JSON.parse(JSON.stringify(chartDefaults));
  opts.scales.x.stacked = false;
  opts.plugins = opts.plugins || {};
  opts.plugins.legend = { display: true, labels: { color: '#94a3b8', font: { family: 'JetBrains Mono', size: 11 }, boxWidth: 14, padding: 16 } };
  opts.plugins.tooltip = {
    callbacks: {
      label: ctx => ` ${ctx.dataset.label}: ${ctx.parsed.y.toFixed(3)} kWh`
    }
  };
  opts.animation = { duration: 600, easing: 'easeOutQuart' };

  if (_energyChart) {
    _energyChart.data.labels   = labels;
    _energyChart.data.datasets[0].data = inj;
    _energyChart.data.datasets[1].data = imp;
    _energyChart.data.datasets[2].data = pv;
    _energyChart.data.datasets[0].backgroundColor = gradInj;
    _energyChart.data.datasets[1].backgroundColor = gradImp;
    _energyChart.data.datasets[2].backgroundColor = gradPv;
    _energyChart.update();
    return;
  }
  _energyChart = new Chart(ctxRef, {
    type: 'bar',
    data: {
      labels,
      datasets: [
        {
          label: 'Injecție (kWh)',
          data: inj,
          backgroundColor: gradInj,
          borderColor: '#f97316',
          borderWidth: 1.5,
          borderRadius: { topLeft: 5, topRight: 5, bottomLeft: 0, bottomRight: 0 },
          borderSkipped: 'bottom',
          hoverBackgroundColor: 'rgba(249,115,22,1)',
        },
        {
          label: 'Import (kWh)',
          data: imp,
          backgroundColor: gradImp,
          borderColor: '#3b82f6',
          borderWidth: 1.5,
          borderRadius: { topLeft: 5, topRight: 5, bottomLeft: 0, bottomRight: 0 },
          borderSkipped: 'bottom',
          hoverBackgroundColor: 'rgba(59,130,246,1)',
        },
        {
          label: 'PV Total (kWh)',
          data: pv,
          backgroundColor: gradPv,
          borderColor: '#f59e0b',
          borderWidth: 1.5,
          borderRadius: { topLeft: 5, topRight: 5, bottomLeft: 0, bottomRight: 0 },
          borderSkipped: 'bottom',
          hoverBackgroundColor: 'rgba(245,158,11,1)',
        },
      ],
    },
    options: opts,
  });
}



// ─── Tabele Energie Zilnic / Lunar ───────────────────────────
const _MONTH_RO = ['Ian','Feb','Mar','Apr','Mai','Iun','Iul','Aug','Sep','Oct','Nov','Dec'];
let _allDailyRows  = [];   // toate zilele din DB (730 max)
let _allMonthKeys  = [];   // lista lunilor disponibile ['2026-06', '2026-05', ...]
let _tblDailyCurIdx = 0;  // index în _allMonthKeys pentru luna afișată (0 = cea mai recentă)

function _fkwh(v) {
  const n = parseFloat(v) || 0;
  if (n === 0) return '<span style="color:var(--text3)">0 kWh</span>';
  return (n < 10 ? n.toFixed(1) : Math.round(n)) + ' kWh';
}

function _monthLabel(ym) {
  if (!ym) return '—';
  const [yr, mo] = ym.split('-');
  return _MONTH_RO[parseInt(mo)-1] + ' ' + yr;
}

function _renderDailyForMonth(ym) {
  const tbody = document.getElementById('tbl-daily-body');
  const label = document.getElementById('tbl-daily-month-label');
  if (!tbody) return;
  if (label) label.textContent = _monthLabel(ym);
  if (!ym) { tbody.innerHTML = '<tr><td colspan="7" style="padding:16px;text-align:center;color:var(--text3)">—</td></tr>'; return; }

  // Index zilele cu date din DB
  const byDate = {};
  for (const r of _allDailyRows) {
    if (r.date.slice(0,7) === ym) byDate[r.date] = r;
  }

  // Construim toate zilele lunii de la 1 la ultimul zi
  const [yr, mo] = ym.split('-').map(Number);
  const today = new Date();
  const todayStr = today.toISOString().slice(0,10);
  // Ultima zi afișată: dacă e luna curentă → azi, altfel sfârșitul lunii
  const isCurrentMonth = (yr === today.getFullYear() && mo === today.getMonth() + 1);
  const lastDay = isCurrentMonth ? today.getDate() : new Date(yr, mo, 0).getDate();

  const rows = [];
  for (let d = 1; d <= lastDay; d++) {
    const dateStr = `${yr}-${String(mo).padStart(2,'0')}-${String(d).padStart(2,'0')}`;
    rows.push(byDate[dateStr] || { date: dateStr, load_kwh:0, pv_kwh:0, bat_charge_kwh:0, bat_discharge_kwh:0, import_kwh:0, inject_kwh:0 });
  }

  tbody.innerHTML = rows.map((r, i) => {
    const d = new Date(r.date + 'T00:00:00');
    const zi = String(d.getDate()).padStart(2,'0');
    const luna = _MONTH_RO[d.getMonth()];
    const isToday = r.date === todayStr;
    const bg = isToday ? 'background:rgba(249,115,22,0.08)' : (i % 2 === 0 ? 'background:rgba(255,255,255,0.02)' : '');
    const todayMark = isToday ? ' ●' : '';
    return `<tr style="border-bottom:1px solid rgba(255,255,255,0.04);${bg}">
      <td style="padding:5px 8px;color:${isToday ? '#f97316' : 'var(--text2)'};font-weight:600;white-space:nowrap">${luna} ${zi}${todayMark}</td>
      <td style="padding:5px 8px;text-align:right">${_fkwh(r.load_kwh)}</td>
      <td style="padding:5px 8px;text-align:right;color:#f59e0b">${_fkwh(r.pv_kwh)}</td>
      <td style="padding:5px 8px;text-align:right;color:#10b981">${_fkwh(r.bat_charge_kwh)}</td>
      <td style="padding:5px 8px;text-align:right;color:#6366f1">${_fkwh(r.bat_discharge_kwh)}</td>
      <td style="padding:5px 8px;text-align:right;color:#3b82f6">${_fkwh(r.import_kwh)}</td>
      <td style="padding:5px 8px;text-align:right;color:#f97316">${_fkwh(r.inject_kwh)}</td>
    </tr>`;
  }).join('');
}

function tblDailyPrevMonth() {
  if (_allMonthKeys.length === 0) return;
  // _allMonthKeys e descrescător: [2026-06, 2026-05, ...] → prev = idx+1 (mai vechi)
  if (_tblDailyCurIdx < _allMonthKeys.length - 1) {
    _tblDailyCurIdx++;
    _renderDailyForMonth(_allMonthKeys[_tblDailyCurIdx]);
  }
}

function tblDailyNextMonth() {
  if (_allMonthKeys.length === 0) return;
  // next = idx-1 (mai recent)
  if (_tblDailyCurIdx > 0) {
    _tblDailyCurIdx--;
    _renderDailyForMonth(_allMonthKeys[_tblDailyCurIdx]);
  }
}

function renderEnergyTables(daily, monthly) {
  _allDailyRows = daily || [];

  // Extrage lunile unice din zilele disponibile
  const seen = new Set();
  _allMonthKeys = [];
  for (const r of _allDailyRows) {
    const ym = r.date.slice(0,7);
    if (!seen.has(ym)) { seen.add(ym); _allMonthKeys.push(ym); }
  }
  // Asigurăm că luna curentă e mereu prezentă (chiar dacă nu are date)
  const nowYM = new Date().toISOString().slice(0,7);
  if (!seen.has(nowYM)) _allMonthKeys.unshift(nowYM);
  // Sortăm descrescător: [2026-06, 2026-05, ...]
  _allMonthKeys.sort((a,b) => b.localeCompare(a));

  // Pornim pe luna curentă (index 0)
  _tblDailyCurIdx = 0;
  _renderDailyForMonth(_allMonthKeys[0]);

  // ── Tabel lunar — ordine crescătoare (cel mai vechi sus, cel mai nou jos) ──
  const mbody = document.getElementById('tbl-monthly-body');
  if (mbody) {
    if (!monthly || monthly.length === 0) {
      mbody.innerHTML = '<tr><td colspan="7" style="padding:16px;text-align:center;color:var(--text3)">Nu există date.</td></tr>';
    } else {
      // Ordine crescătoare pentru tabelul lunar
      const sorted = [...monthly].sort((a,b) => a.month.localeCompare(b.month));
      mbody.innerHTML = sorted.map((r, i) => {
        const label = _monthLabel(r.month);
        const isCurrentMo = r.month === nowYM;
        const bg = isCurrentMo ? 'background:rgba(249,115,22,0.08)' : (i % 2 === 0 ? 'background:rgba(255,255,255,0.02)' : '');
        return `<tr style="border-bottom:1px solid rgba(255,255,255,0.04);${bg}">
          <td style="padding:6px 8px;color:${isCurrentMo ? '#f97316' : 'var(--text2)'};font-weight:700;white-space:nowrap">${label}${isCurrentMo ? ' ●' : ''}</td>
          <td style="padding:6px 8px;text-align:right">${_fkwh(r.load_kwh)}</td>
          <td style="padding:6px 8px;text-align:right;color:#f59e0b">${_fkwh(r.pv_kwh)}</td>
          <td style="padding:6px 8px;text-align:right;color:#10b981">${_fkwh(r.bat_charge_kwh)}</td>
          <td style="padding:6px 8px;text-align:right;color:#6366f1">${_fkwh(r.bat_discharge_kwh)}</td>
          <td style="padding:6px 8px;text-align:right;color:#3b82f6">${_fkwh(r.import_kwh)}</td>
          <td style="padding:6px 8px;text-align:right;color:#f97316">${_fkwh(r.inject_kwh)}</td>
        </tr>`;
      }).join('');
      // Scroll automat la luna curentă
      setTimeout(() => {
        const mbodyEl = document.getElementById('tbl-monthly-body');
        const curRow = mbodyEl?.querySelector('tr[style*="rgba(249,115,22"]');
        if (curRow) curRow.scrollIntoView({ block: 'nearest' });
      }, 50);
    }
  }
}

async function loadEnergyTables() {
  try {
    const resp = await fetch('/api/energy/tables');
    const data = await resp.json();
    renderEnergyTables(data.daily || [], data.monthly || []);
  } catch(e) {
    console.warn('loadEnergyTables error:', e);
  }
}

// ─── SOC Ring ────────────────────────────────────────────────
function updateSocRing(soc) {
  const ring = document.getElementById('soc-ring');
  const circ = 2 * Math.PI * 65;
  ring.style.strokeDashoffset = circ * (1 - soc / 100);
  ring.style.stroke = socColor(soc);
}
function socColor(soc) {
  if (soc > 60) return '#10b981';
  if (soc > 30) return '#f59e0b';
  return '#ef4444';
}

// ─── Gauge ───────────────────────────────────────────────────

// ─── Helpers ─────────────────────────────────────────────────
function fmt(v, dec) {
  if (v === undefined || v === null || isNaN(v)) return '—';
  return parseFloat(v).toFixed(dec);
}
function setText(id, html) {
  const el = document.getElementById(id);
  if (el) el.innerHTML = html;
}
function colorVal(html, color) {
  return `<span style="color:${color}">${html}</span>`;
}
function setYN(id, val) {
  const el = document.getElementById(id);
  if (!el) return;
  if (val === undefined || val === null) { el.innerHTML = '—'; return; }
  el.innerHTML = val
    ? '<span style="color:var(--ok)">✓ DA</span>'
    : '<span style="color:var(--text3)">✗ NU</span>';
}
function setTemp(barId, valId, temp) {
  if (temp === undefined || temp === null) return;
  const pct = Math.min(100, Math.max(0, ((temp - 15) / (70 - 15)) * 100));
  const bar = document.getElementById(barId);
  if (bar) bar.style.width = pct + '%';
  setText(valId, fmt(temp, 1) + '°C');
}

// ─── AUTOMATIZARI ENGINE ─────────────────────────────────────
let autoRules = [];
let autoLog   = [];
const AUTO_LOG_MAX = 100;
let autoRulesLoaded = false;  // gardă: nu salva înainte de primul load

// ─── Schedule UI helpers ─────────────────────────────────────
function toggleScheduleBlock() {
  const cb  = document.getElementById('use-schedule');
  const inp = document.getElementById('schedule-inputs');
  if (inp) inp.style.display = cb.checked ? 'block' : 'none';
  schedPreview();
}

function schedPreview() {
  const el = document.getElementById('sched-preview');
  if (!el) return;
  const cb = document.getElementById('use-schedule');
  if (!cb || !cb.checked) { el.textContent = ''; return; }

  const hr  = parseInt(document.getElementById('sched-hour').value || '0');
  const min = parseInt(document.getElementById('sched-minute').value || '0');
  const year= parseInt(document.getElementById('sched-year').value || '0');

  const dayNames = ['','Lun','Mar','Mie','Joi','Vin','Sâm','Dum'];
  const monNames = ['','Ian','Feb','Mar','Apr','Mai','Iun','Iul','Aug','Sep','Oct','Nov','Dec'];

  const days   = [...document.querySelectorAll('.sched-day:checked')].map(e => dayNames[+e.value]);
  const months = [...document.querySelectorAll('.sched-month:checked')].map(e => monNames[+e.value]);

  const daysStr   = days.length   ? days.join(', ')   : 'orice zi';
  const monthsStr = months.length ? months.join(', ')  : 'orice lună';
  const yearStr   = year > 0      ? String(year)       : 'orice an';

  el.textContent = `⏰ La ora ${String(hr).padStart(2,'0')}:${String(min).padStart(2,'0')} | Zile: ${daysStr} | Luni: ${monthsStr} | An: ${yearStr}`;
}

function schedBuildConditions() {
  /* Construiește condițiile IF din blocul de programare */
  const hr   = parseInt(document.getElementById('sched-hour').value  || '0');
  const min  = parseInt(document.getElementById('sched-minute').value || '0');
  const year = parseInt(document.getElementById('sched-year').value  || '0');
  const selDays   = [...document.querySelectorAll('.sched-day:checked')].map(e => +e.value);
  const selMonths = [...document.querySelectorAll('.sched-month:checked')].map(e => +e.value);

  const conds = [];

  // Ora exactă
  conds.push({ param: 'time.hour',   op: 'eq', ifVal: hr });
  // Minut ≤ (fereastră de 1 minut: minut == sched-minute)
  conds.push({ param: 'time.minute', op: 'eq', ifVal: min });

  // Zile săptămână (doar dacă sunt selectate)
  selDays.forEach(d => {
    // Adăugăm ca condiție OR simulată prin multiplicare de reguli — dar avem doar AND
    // Soluție: dacă user vrea multiple zile, generăm o condiție per zi grupată cu weekday IN
    // Stocare specială: { param:'time.weekday', op:'in', ifVal: [1,2,3] }
    // Motorul server recunoaște op:'in'
  });
  if (selDays.length > 0 && selDays.length < 7) {
    conds.push({ param: 'time.weekday', op: 'in', ifVal: selDays });
  }

  // Luni (similar)
  if (selMonths.length > 0 && selMonths.length < 12) {
    conds.push({ param: 'time.month', op: 'in', ifVal: selMonths });
  }

  // An
  if (year > 0) {
    conds.push({ param: 'time.year', op: 'eq', ifVal: year });
  }

  return conds;
}

function schedReset() {
  const cb = document.getElementById('use-schedule');
  if (cb) { cb.checked = false; toggleScheduleBlock(); }
  document.querySelectorAll('.sched-day').forEach(e => e.checked = false);
  document.querySelectorAll('.sched-month').forEach(e => e.checked = false);
  const h = document.getElementById('sched-hour');   if (h) h.value = '6';
  const m = document.getElementById('sched-minute'); if (m) m.value = '30';
  const y = document.getElementById('sched-year');   if (y) y.value = '0';
}

// Unitate afisata in UI pentru fiecare parametru
const AUTO_UNITS = {
  // BMS JK – toti parametrii
  'bms.soc':'%','bms.pack_voltage':'V','bms.current':'A','bms.power':'W',
  'bms.cell_min':'V','bms.cell_max':'V','bms.cell_avg':'V','bms.cell_delta':'V',
  'bms.temp1':'°C','bms.temp2':'°C','bms.temp_mos':'°C','bms.temp_avg':'°C','bms.temp_max':'°C',
  'bms.capacity_remain':'Ah','bms.capacity_nominal':'Ah','bms.cycles':'',
  'bms.balancing':'0/1','bms.balance_current':'A',
  'bms.charge_switch':'0/1','bms.discharge_switch':'0/1','bms.balance_switch':'0/1',
  // Invertor SUMRY – toti parametrii
  'inv.pv_power':'W','inv.pv_voltage':'V','inv.pv_current':'A',
  'inv.pv2_power':'W','inv.pv2_voltage':'V','inv.pv2_current':'A',
  'inv.pv_power_total':'W',
  'inv.grid_voltage':'V','inv.grid_freq':'Hz',
  'inv.grid_power':'W',
  'inv.ac_out_voltage':'V','inv.ac_out_freq':'Hz',
  'inv.ac_out_active_power':'W','inv.ac_out_apparent_power':'VA',
  'inv.load_power':'W','inv.load_pct':'%',
  'inv.battery_voltage':'V','inv.battery_current':'A',
  'inv.battery_capacity':'%','inv.battery_discharge_current':'A',
  'inv.bus_voltage':'V',
  'inv.inv_temp':'°C','inv.mode':'0-5',
  'inv.charging':'0/1','inv.charging_scc':'0/1','inv.charging_ac':'0/1',
  'inv.grid_direction':'1/0/-1','inv.grid_net_power':'W',
  // Data / Ora
  'time.hour':'0-23','time.minute':'0-59','time.weekday':'0-6',
  'time.day':'1-31','time.month':'1-12','time.year':'',
  // Meteo Open-Meteo
  'wx.solar_radiation':'W/m²','wx.temperature':'°C','wx.cloudcover':'%','wx.precipitation':'mm/h',
};

const AUTO_ACTION_LABELS = {
  inv_cmd_POP00:'Prioritate Utility First',inv_cmd_POP01:'Prioritate Solar First',
  inv_cmd_POP02:'Prioritate SBU',
  inv_cmd_PCP02:'Incarcare Baterie: Solar',inv_cmd_PCP01:'Incarcare Baterie: Solar + Retea',
  inv_cmd_PCP00:'Incarcare Baterie: Retea',
  inv_chgcurrent:'Curent incarcare total (A)',inv_pbcv:'Tensiune back-to-grid (V)',
  inv_psdv:'Tensiune cut-off (V)',inv_floatvoltage:'Tensiune float baterie (V)',
  inv_maxchgcurrent:'Curent max. incarcare totala (A)',
  inv_cmd_custom:'Comanda personalizata',
  bms_charge_on:'BMS incarcare ON',bms_charge_off:'BMS incarcare OFF',
  bms_discharge_on:'BMS descarcare ON',bms_discharge_off:'BMS descarcare OFF',
  bms_balance_on:'BMS balansare ON',bms_balance_off:'BMS balansare OFF',
  notify:'Notificare browser',
  whatsapp_notify:'📱 Trimite WhatsApp',
};

const AUTO_NEEDS_VAL = new Set([
  'inv_chgcurrent','inv_pbcv','inv_psdv','inv_floatvoltage','inv_maxchgcurrent','inv_cmd_custom','notify','whatsapp_notify'
]);

function autoUpdateIfUnit(n) {
  n = n || 1;
  const param = document.getElementById('auto-if-param-' + n);
  const el    = document.getElementById('auto-if-unit-' + n);
  if (!param || !el) return;
  el.textContent = AUTO_UNITS[param.value] || '';
}

function autoUpdateThenUI(n) {
  n = n || 1;
  const action = document.getElementById('auto-then-action-' + n);
  const wrap   = document.getElementById('auto-then-param-wrap-' + n);
  const inp    = document.getElementById('auto-then-val-' + n);
  if (!action || !wrap) return;
  const a = action.value;
  if (AUTO_NEEDS_VAL.has(a)) {
    wrap.style.display = 'block';
    if (!inp) return;
    if (a === 'inv_chgcurrent') inp.placeholder = 'ex: 40 (A)';
    else if (a === 'inv_pbcv')  inp.placeholder = 'ex: 44.0 (V)';
    else if (a === 'inv_psdv')  inp.placeholder = 'ex: 42.0 (V)';
    else if (a === 'inv_floatvoltage')    inp.placeholder = 'ex: 54.4 (V)';
    else if (a === 'inv_maxchgcurrent')   inp.placeholder = 'ex: 60 (A)';
    else if (a === 'inv_cmd_custom') inp.placeholder = 'ex: POP01';
    else if (a === 'notify')    inp.placeholder = 'Mesaj notificare...';
    else if (a === 'whatsapp_notify') {
      inp.placeholder = 'ex: 🔆 SOC: {soc}% | PV: {pv_w}W | Consum: {load_w}W | {time}';
      // Afișăm info despre variabile template dacă nu există deja
      const helpId = 'wa-tpl-help-' + n;
      if (!document.getElementById(helpId)) {
        const helpDiv = document.createElement('div');
        helpDiv.id = helpId;
        helpDiv.style.cssText = 'font-size:10px;color:#6b7280;margin-top:4px;line-height:1.6;background:var(--bg3);border-radius:6px;padding:6px 8px;border:1px solid var(--border)';
        helpDiv.innerHTML = '<span style="color:var(--solar)">Variabile disponibile:</span> {soc} {pack_v} {current} {power} {temp_avg} {temp_mos} {pv_w} {pv_v} {load_w} {load_pct} {grid_v} {bat_v} {inv_temp} {mode} {time}'
          + '<br><span style="color:#4b5563">Mesajul se trimite la toate contactele active din Setări → WhatsApp.</span>';
        wrap.appendChild(helpDiv);
      }
    }
  } else {
    wrap.style.display = 'none';
    // Curățăm ajutorul template dacă există
    const helpId = 'wa-tpl-help-' + n;
    const helpEl = document.getElementById(helpId);
    if (helpEl) helpEl.remove();
  }
}

function autoAddRule() {
  // Condiții din blocul de programare (schedule)
  const useSchedule = document.getElementById('use-schedule');
  const schedConds  = (useSchedule && useSchedule.checked) ? schedBuildConditions() : [];

  // Colecteaza conditii senzori (pana la 3)
  const conditions = [...schedConds];
  for (let n = 1; n <= 3; n++) {
    const paramEl = document.getElementById('auto-if-param-' + n);
    const opEl    = document.getElementById('auto-if-op-' + n);
    const valEl   = document.getElementById('auto-if-val-' + n);
    if (!paramEl || !paramEl.value) continue;
    const ifVal = parseFloat(valEl ? valEl.value : '');
    if (isNaN(ifVal)) { alert('Conditia ' + n + ': introdu o valoare numerica.'); return; }
    conditions.push({ param: paramEl.value, op: opEl.value, ifVal });
  }
  if (conditions.length === 0) { alert('Selecteaza cel putin o conditie IF sau activeaza o regula de program.'); return; }

  // Colecteaza actiuni (pana la 3)
  const actions = [];
  for (let n = 1; n <= 3; n++) {
    const actEl = document.getElementById('auto-then-action-' + n);
    const valEl = document.getElementById('auto-then-val-' + n);
    if (!actEl || !actEl.value) continue;
    const thenVal = valEl ? (valEl.value || '').trim() : '';
    if (AUTO_NEEDS_VAL.has(actEl.value) && !thenVal) {
      alert('Actiunea ' + n + ' necesita o valoare.'); return;
    }
    actions.push({ action: actEl.value, thenVal });
  }
  if (actions.length === 0) { alert('Selecteaza cel putin o actiune THEN.'); return; }

  const cooldown   = parseInt(document.getElementById('auto-cooldown').value) || 60;
  const sustainEl  = document.getElementById('auto-sustain');
  const sustainSec = parseInt(sustainEl ? sustainEl.value : '0') || 0;
  const descEl     = document.getElementById('auto-desc');
  const desc       = descEl ? descEl.value.trim() : '';
  const sustainStr = sustainSec > 0 ? ' [sustinut ' + sustainSec + 's]' : '';
  const autoDesc   = desc || conditions.map(c => c.param + ' ' + c.op + ' ' + c.ifVal).join(' && ') + sustainStr + ' => ' + actions.map(a => a.action).join(', ');

  const rule = {
    id: Date.now(),
    enabled: true,
    conditions, actions, cooldown, sustainSec,
    desc: autoDesc,
    // legacy compat
    param: conditions[0].param, op: conditions[0].op, ifVal: conditions[0].ifVal,
    action: actions[0].action, thenVal: actions[0].thenVal,
    lastFired: 0, fireCount: 0,
  };
  autoRules.push(rule);
  autoSaveRules();
  autoRenderRules();

  // Reset form
  for (let n = 1; n <= 3; n++) {
    const v = document.getElementById('auto-if-val-' + n);
    const p = document.getElementById('auto-if-param-' + n);
    const tv= document.getElementById('auto-then-val-' + n);
    const ta= document.getElementById('auto-then-action-' + n);
    if (v) v.value = '';
    if (p) p.value = '';
    if (tv) tv.value = '';
    if (ta) ta.value = '';
    autoUpdateThenUI(n);
  }
  const d = document.getElementById('auto-desc');
  if (d) d.value = '';
  const s = document.getElementById('auto-sustain');
  if (s) s.value = '0';
  const cd = document.getElementById('auto-cooldown');
  if (cd) cd.value = '60';
  schedReset();
}

async function autoDeleteRule(id) {
  if (!confirm('Stergi definitiv aceasta regula?')) return;
  try {
    const r = await fetch('/api/auto/rules/' + id, { method: 'DELETE' });
    const d = await r.json();
    if (d.ok) {
      autoRules = autoRules.filter(r => r.id !== id);
      autoRenderRules();
    } else {
      alert('Eroare: ' + (d.error || 'necunoscuta'));
    }
  } catch(e) { alert('Eroare retea: ' + e); }
}

async function autoToggleRule(id) {
  const r = autoRules.find(rx => rx.id === id);
  if (!r) return;
  r.enabled = !r.enabled;
  autoRenderRules();
  // Salveaza doar aceasta regula prin PUT — nu suprascrie intregul array
  try {
    await fetch('/api/auto/rules/' + id, {
      method: 'PUT', headers: {'Content-Type':'application/json'},
      body: JSON.stringify(r)
    });
  } catch(e) { console.warn('autoToggleRule save error:', e); }
}

// ─── EDIT regula: pre-populeaza formularul cu datele existente ────
let _editingRuleId = null;  // null = adaugare noua, number = edit existent

function autoEditRule(id) {
  const rule = autoRules.find(r => r.id === id);
  if (!rule) return;
  _editingRuleId = id;

  // Reseteaza formularul
  schedReset();
  for (let n = 1; n <= 3; n++) {
    const p = document.getElementById('auto-if-param-' + n);
    const o = document.getElementById('auto-if-op-' + n);
    const v = document.getElementById('auto-if-val-' + n);
    const ta = document.getElementById('auto-then-action-' + n);
    const tv = document.getElementById('auto-then-val-' + n);
    if (p) p.value = '';
    if (o) o.value = 'gt';
    if (v) v.value = '';
    if (ta) ta.value = '';
    if (tv) tv.value = '';
    autoUpdateThenUI(n);
  }

  // Populeaza conditiile (separand cele time.* de senzori)
  const conds = rule.conditions && rule.conditions.length
    ? rule.conditions
    : [{param: rule.param, op: rule.op, ifVal: rule.ifVal}];

  let timeHour = null, timeMin = null, timeYear = 0;
  const selDays = [], selMonths = [];
  let sensorCondIdx = 0;

  conds.forEach(c => {
    if (c.param === 'time.hour')    { timeHour = c.ifVal; }
    else if (c.param === 'time.minute') { timeMin  = c.ifVal; }
    else if (c.param === 'time.year')   { timeYear = c.ifVal; }
    else if (c.param === 'time.weekday' && c.op === 'in' && Array.isArray(c.ifVal)) {
      c.ifVal.forEach(d => selDays.push(d));
    }
    else if (c.param === 'time.month' && c.op === 'in' && Array.isArray(c.ifVal)) {
      c.ifVal.forEach(m => selMonths.push(m));
    }
    else {
      // Conditie senzor
      sensorCondIdx++;
      if (sensorCondIdx <= 3) {
        const p = document.getElementById('auto-if-param-' + sensorCondIdx);
        const o = document.getElementById('auto-if-op-' + sensorCondIdx);
        const v = document.getElementById('auto-if-val-' + sensorCondIdx);
        if (p) { p.value = c.param; autoUpdateIfUnit(sensorCondIdx); }
        if (o) o.value = c.op;
        if (v) v.value = Array.isArray(c.ifVal) ? c.ifVal.join(',') : c.ifVal;
      }
    }
  });

  // Daca avem conditii de timp, activeaza sectiunea program
  if (timeHour !== null || timeMin !== null || selDays.length || selMonths.length) {
    const cb = document.getElementById('use-schedule');
    if (cb) { cb.checked = true; toggleScheduleBlock(); }
    if (timeHour !== null) { const h = document.getElementById('sched-hour'); if (h) h.value = timeHour; }
    if (timeMin  !== null) { const m = document.getElementById('sched-minute'); if (m) m.value = timeMin; }
    const y = document.getElementById('sched-year'); if (y) y.value = timeYear || 0;
    selDays.forEach(d => {
      const el = document.querySelector('.sched-day[value="' + d + '"]');
      if (el) el.checked = true;
    });
    selMonths.forEach(m => {
      const el = document.querySelector('.sched-month[value="' + m + '"]');
      if (el) el.checked = true;
    });
    schedPreview();
  }

  // Populeaza actiunile
  const acts = rule.actions && rule.actions.length
    ? rule.actions
    : [{action: rule.action, thenVal: rule.thenVal}];
  acts.forEach((a, i) => {
    const n = i + 1;
    if (n > 3) return;
    const ta = document.getElementById('auto-then-action-' + n);
    const tv = document.getElementById('auto-then-val-' + n);
    if (ta) ta.value = a.action || '';
    autoUpdateThenUI(n);
    if (tv) tv.value = a.thenVal || '';
  });

  // Populeaza campurile auxiliare
  const desc = document.getElementById('auto-desc');
  if (desc) desc.value = rule.desc || '';
  const sus = document.getElementById('auto-sustain');
  if (sus) sus.value = rule.sustainSec || 0;
  const cd = document.getElementById('auto-cooldown');
  if (cd) cd.value = rule.cooldown || 60;

  // Schimba butonul din + Adauga in Salveaza modificarile
  const btn = document.getElementById('btn-auto-add');
  if (btn) {
    btn.textContent = '✎ Salveaza modificarile';
    btn.setAttribute('onclick', 'autoSaveEditedRule()');
    btn.style.background = 'var(--solar)';
    btn.style.color = '#000';
  }
  const cancelBtn = document.getElementById('btn-auto-cancel-edit');
  if (cancelBtn) cancelBtn.style.display = 'inline-block';

  // Scroll la formular
  const form = document.querySelector('#page-auto .control-group');
  if (form) form.scrollIntoView({behavior:'smooth'});
}

async function autoSaveEditedRule() {
  if (_editingRuleId === null) { autoAddRule(); return; }

  // Reconstruieste regula exact ca la adaugare
  const useSchedule = document.getElementById('use-schedule');
  const schedConds  = (useSchedule && useSchedule.checked) ? schedBuildConditions() : [];
  const conditions  = [...schedConds];
  for (let n = 1; n <= 3; n++) {
    const paramEl = document.getElementById('auto-if-param-' + n);
    const opEl    = document.getElementById('auto-if-op-' + n);
    const valEl   = document.getElementById('auto-if-val-' + n);
    if (!paramEl || !paramEl.value) continue;
    const ifVal = parseFloat(valEl ? valEl.value : '');
    if (isNaN(ifVal)) { alert('Conditia ' + n + ': introdu o valoare numerica.'); return; }
    conditions.push({ param: paramEl.value, op: opEl.value, ifVal });
  }
  if (conditions.length === 0) { alert('Selecteaza cel putin o conditie IF.'); return; }

  const actions = [];
  for (let n = 1; n <= 3; n++) {
    const actEl = document.getElementById('auto-then-action-' + n);
    const valEl = document.getElementById('auto-then-val-' + n);
    if (!actEl || !actEl.value) continue;
    const thenVal = valEl ? (valEl.value || '').trim() : '';
    if (AUTO_NEEDS_VAL.has(actEl.value) && !thenVal) { alert('Actiunea ' + n + ' necesita o valoare.'); return; }
    actions.push({ action: actEl.value, thenVal });
  }
  if (actions.length === 0) { alert('Selecteaza cel putin o actiune THEN.'); return; }

  const cooldown   = parseInt(document.getElementById('auto-cooldown').value) || 60;
  const sustainSec = parseInt(document.getElementById('auto-sustain').value) || 0;
  const desc       = document.getElementById('auto-desc').value.trim();
  const autoDesc   = desc || conditions.map(c => c.param + ' ' + c.op + ' ' + c.ifVal).join(' && ') + ' => ' + actions.map(a => a.action).join(', ');

  const existing = autoRules.find(r => r.id === _editingRuleId);
  const updated  = {
    id: _editingRuleId,
    enabled: existing ? existing.enabled : true,
    conditions, actions, cooldown, sustainSec, desc: autoDesc,
    param: conditions[0].param, op: conditions[0].op, ifVal: conditions[0].ifVal,
    action: actions[0].action, thenVal: actions[0].thenVal,
    // Pastram contorele
    lastFired: existing ? (existing.lastFired || 0) : 0,
    fireCount: existing ? (existing.fireCount || 0) : 0,
  };

  try {
    const r = await fetch('/api/auto/rules/' + _editingRuleId, {
      method: 'PUT', headers: {'Content-Type':'application/json'},
      body: JSON.stringify(updated)
    });
    const d = await r.json();
    if (d.ok) {
      const idx = autoRules.findIndex(r => r.id === _editingRuleId);
      if (idx >= 0) autoRules[idx] = updated;
      autoRenderRules();
      autoResetEditMode();
    } else {
      alert('Eroare la salvare: ' + (d.error || 'necunoscuta'));
    }
  } catch(e) { alert('Eroare retea: ' + e); }
}

function autoResetEditMode() {
  _editingRuleId = null;
  const btn = document.getElementById('btn-auto-add');
  if (btn) {
    btn.textContent = '+ Adauga';
    btn.setAttribute('onclick', 'autoAddRule()');
    btn.style.background = '';
    btn.style.color = '';
  }
  const cancelBtn = document.getElementById('btn-auto-cancel-edit');
  if (cancelBtn) cancelBtn.style.display = 'none';
  // Reseteaza formularul
  for (let n = 1; n <= 3; n++) {
    const p = document.getElementById('auto-if-param-' + n);
    const o = document.getElementById('auto-if-op-' + n);
    const v = document.getElementById('auto-if-val-' + n);
    const ta = document.getElementById('auto-then-action-' + n);
    const tv = document.getElementById('auto-then-val-' + n);
    if (p) p.value = '';
    if (o) o.value = 'gt';
    if (v) v.value = '';
    if (ta) ta.value = '';
    if (tv) tv.value = '';
    autoUpdateThenUI(n);
  }
  const d = document.getElementById('auto-desc'); if (d) d.value = '';
  const s = document.getElementById('auto-sustain'); if (s) s.value = '0';
  const cd = document.getElementById('auto-cooldown'); if (cd) cd.value = '60';
  schedReset();
}

function autoRenderRules() {
  const container = document.getElementById('auto-rules-list');
  if (!container) return;
  if (autoRules.length === 0) {
    container.innerHTML = '<div style="text-align:center;color:var(--text3);font-family:var(--font-mono);font-size:12px;padding:20px">Nicio regula adaugata inca.</div>';
    return;
  }

  const opLabel = {gt:'>',lt:'<',gte:'>=',lte:'<=',eq:'=',neq:'!='};
  container.innerHTML = autoRules.map(r => {
    // Build conditions display
    const conds = r.conditions && r.conditions.length
      ? r.conditions
      : [{param: r.param, op: r.op, ifVal: r.ifVal}];
    const condsHtml = conds.map((c,i) => {
      const unit = AUTO_UNITS[c.param] || '';
      return `<span style="color:var(--text3)">${i===0?'IF':'SI'}</span> `
           + `<span style="color:var(--solar)">${c.param}</span> `
           + `<span style="color:var(--text)">${opLabel[c.op]||c.op}</span> `
           + `<span style="color:var(--bat2)">${c.ifVal}${unit}</span>`;
    }).join(' &nbsp; ');
    // Build actions display
    const acts = r.actions && r.actions.length
      ? r.actions
      : [{action: r.action, thenVal: r.thenVal}];
    const actsHtml = acts.map((a,i) => {
      const lbl = AUTO_ACTION_LABELS[a.action] || a.action;
      return `<span style="color:var(--text3)">${i===0?'THEN':'SI'}</span> `
           + `<span style="color:var(--bat)">${lbl}${a.thenVal?' = '+a.thenVal:''}</span>`;
    }).join(' &nbsp; ');
    const lastFiredStr = r.lastFired > 0
      ? 'Ultima executie: ' + new Date(r.lastFired).toLocaleTimeString('ro-RO') + ' &nbsp;|&nbsp; Executii: ' + r.fireCount
      : 'Neexecutata inca';
    const stateColor = r.enabled ? 'var(--ok)' : 'var(--text3)';
    return `
    <div style="background:var(--bg2);border:1px solid ${r.enabled ? 'var(--border)' : 'var(--bg4)'};
         border-left:3px solid ${stateColor};
         border-radius:8px;padding:12px 16px;margin-bottom:10px;
         opacity:${r.enabled ? '1' : '0.55'}">
      <div style="display:flex;justify-content:space-between;align-items:flex-start;gap:8px">
        <div style="flex:1">
          <div style="font-family:var(--font-display);font-size:13px;color:var(--text);margin-bottom:6px">
            ${r.desc}
          </div>
          <div style="font-family:var(--font-mono);font-size:11px;line-height:2">
            ${condsHtml}
            &nbsp;&nbsp; ${actsHtml}
            &nbsp;&nbsp;<span style="color:var(--text3)">sustinut: ${r.sustainSec||0}s | cooldown: ${r.cooldown}s</span>
          </div>
          <div style="font-family:var(--font-mono);font-size:10px;color:var(--text3);margin-top:4px">
            ${lastFiredStr}
          </div>
        </div>
        <div style="display:flex;gap:6px;flex-shrink:0;align-items:center">
          <button class="btn" style="font-size:11px;padding:4px 10px"
                  onclick="autoToggleRule(${r.id})">
            ${r.enabled ? 'Pauza' : 'Activeaza'}
          </button>
          <button class="btn" style="font-size:11px;padding:4px 10px;background:var(--solar);color:#000"
                  onclick="autoEditRule(${r.id})">&#9998; Edit</button>
          <button class="btn btn-danger" style="font-size:11px;padding:4px 10px"
                  onclick="autoDeleteRule(${r.id})">&#128465; Sterge</button>
        </div>
      </div>
    </div>`;
  }).join('');
}

function autoLogEntry(msg, color) {
  const ts = new Date().toLocaleTimeString('ro-RO');
  autoLog.unshift({ ts, msg, color: color || 'var(--text)' });
  if (autoLog.length > AUTO_LOG_MAX) autoLog = autoLog.slice(0, AUTO_LOG_MAX);
  const el = document.getElementById('auto-log');
  if (el) {
    el.innerHTML = autoLog.map(e =>
      `<div><span style="color:var(--text3)">[${e.ts}]</span> <span style="color:${e.color}">${e.msg}</span></div>`
    ).join('');
  }
}

function autoClearLog() {
  autoLog = [];
  const el = document.getElementById('auto-log');
  if (el) el.innerHTML = '<span style="color:var(--text3)">Log golit.</span>';
}

async function autoSaveRules() {
  if (!autoRulesLoaded) return;  // nu suprascriem DB înainte de primul load
  try {
    await fetch('/api/auto/rules', {
      method:'POST', headers:{'Content-Type':'application/json'},
      body: JSON.stringify(autoRules)
    });
  } catch(e) { console.warn('autoSaveRules error:', e); }
}

async function autoLoadRules() {
  try {
    const r = await fetch('/api/auto/rules');
    const data = await r.json();
    // Preserve lastFired/fireCount from in-memory rules
    autoRules = data.map(sr => {
      const existing = autoRules.find(r => r.id === sr.id);
      return existing ? {...sr, lastFired: existing.lastFired||sr.lastFired||0, fireCount: existing.fireCount||sr.fireCount||0} : sr;
    });
    autoRulesLoaded = true;  // marcăm că s-a făcut primul load
    autoRenderRules();
  } catch(e) { console.warn('autoLoadRules error:', e); }
}

function autoGetValue(param, bms, inv) {
  const [src, key] = param.split('.');
  if (src === 'time') {
    const now = new Date();
    const map = {
      hour: now.getHours(), minute: now.getMinutes(),
      weekday: now.getDay(), day: now.getDate(),
      month: now.getMonth()+1, year: now.getFullYear()
    };
    const v = map[key];
    return (v === undefined) ? null : v;
  }
  const obj = src === 'bms' ? bms : inv;
  const v = obj ? obj[key] : undefined;
  return (v === undefined || v === null) ? null : parseFloat(v);
}

function autoEval(rule, val) {
  const v = val, t = rule.ifVal;
  switch(rule.op) {
    case 'gt':  return v >  t;
    case 'lt':  return v <  t;
    case 'gte': return v >= t;
    case 'lte': return v <= t;
    case 'eq':  return v === t;
    case 'neq': return v !== t;
    case 'in':  return Array.isArray(t) ? t.map(Number).includes(Math.round(v)) : v === Number(t);
  }
  return false;
}

async function autoExecuteAction(rule) {
  const a = rule.action;
  const v = rule.thenVal;

  try {
    // Comenzi invertor directe
    if (a.startsWith('inv_cmd_')) {
      const cmd = a === 'inv_cmd_custom' ? v : a.replace('inv_cmd_','');
      await fetch('/api/inverter/cmd', {
        method:'POST', headers:{'Content-Type':'application/json'},
        body: JSON.stringify({cmd})
      });
      autoLogEntry('Executat: ' + (AUTO_ACTION_LABELS[a]||a) + (v?' = '+v:''), 'var(--solar)');
    }
    else if (a === 'inv_chgcurrent') {
      // MUCHGC = Max Utility Charge Current (AC grid only), format: MUCHGC0nn (2 digits)
      const val = String(parseInt(v)||0).padStart(2,'0');
      await fetch('/api/inverter/cmd', {
        method:'POST', headers:{'Content-Type':'application/json'},
        body: JSON.stringify({cmd:'MUCHGC0'+val})
      });
      autoLogEntry('Executat: Curent incarcare (AC) = ' + v + 'A', 'var(--solar)');
    }
    else if (a === 'inv_maxchgcurrent') {
      // MNCHGC = Max Total Charge Current (Solar+AC), format: MNCHGCnnn (3 digits, no leading 0 prefix)
      const val = String(parseInt(v)||0).padStart(3,'0');
      await fetch('/api/inverter/cmd', {
        method:'POST', headers:{'Content-Type':'application/json'},
        body: JSON.stringify({cmd:'MNCHGC'+val})
      });
      autoLogEntry('Executat: Curent max. incarcare totala = ' + v + 'A', 'var(--solar)');
    }
    else if (a === 'inv_floatvoltage') {
      const val = parseFloat(v).toFixed(1);
      await fetch('/api/inverter/cmd', {
        method:'POST', headers:{'Content-Type':'application/json'},
        body: JSON.stringify({cmd:'PCVV'+val})
      });
      autoLogEntry('Executat: Tensiune float = ' + v + 'V', 'var(--bat2)');
    }
    else if (a === 'inv_pbcv') {
      const val = parseFloat(v).toFixed(1).replace('.','').padStart(3,'0');
      await fetch('/api/inverter/cmd', {
        method:'POST', headers:{'Content-Type':'application/json'},
        body: JSON.stringify({cmd:'PBCV'+val})
      });
      autoLogEntry('Executat: Back-to-grid = ' + v + 'V', 'var(--solar)');
    }
    else if (a === 'inv_psdv') {
      const val = parseFloat(v).toFixed(1).replace('.','').padStart(3,'0');
      await fetch('/api/inverter/cmd', {
        method:'POST', headers:{'Content-Type':'application/json'},
        body: JSON.stringify({cmd:'PSDV'+val})
      });
      autoLogEntry('Executat: Cut-off = ' + v + 'V', 'var(--solar)');
    }
    else if (a === 'bms_charge_on')     { await bmsSwitchWrite('DA', 1); autoLogEntry('BMS: incarcare ACTIVATA', 'var(--bat2)'); }
    else if (a === 'bms_charge_off')    { await bmsSwitchWrite('DA', 0); autoLogEntry('BMS: incarcare DEZACTIVATA', 'var(--warn)'); }
    else if (a === 'bms_discharge_on')  { await bmsSwitchWrite('DB', 1); autoLogEntry('BMS: descarcare ACTIVATA', 'var(--bat2)'); }
    else if (a === 'bms_discharge_off') { await bmsSwitchWrite('DB', 0); autoLogEntry('BMS: descarcare DEZACTIVATA', 'var(--warn)'); }
    else if (a === 'bms_balance_on')    { await bmsSwitchWrite('DC', 1); autoLogEntry('BMS: balansare ACTIVATA', 'var(--bat2)'); }
    else if (a === 'bms_balance_off')   { await bmsSwitchWrite('DC', 0); autoLogEntry('BMS: balansare DEZACTIVATA', 'var(--warn)'); }
    else if (a === 'notify') {
      const msg = v || ('Regula: ' + rule.desc);
      if (Notification && Notification.permission === 'granted') {
        new Notification('SolarDash', { body: msg, icon: '/favicon.ico' });
      } else if (Notification && Notification.permission !== 'denied') {
        Notification.requestPermission().then(p => {
          if (p === 'granted') new Notification('SolarDash', { body: msg });
        });
      }
      autoLogEntry('Notificare: ' + msg, 'var(--grid2)');
    }
  } catch(err) {
    autoLogEntry('EROARE la actiunea "' + a + '": ' + err.message, 'var(--danger)');
  }
}

// ─── Sustained condition state (in-memory, per rule id) ─────
// { ruleId: { condTrueAt: timestamp|null, fired: bool } }
const _autoSustainState = {};

function autoEvalConditions(rule, bms, inv) {
  const conditions = rule.conditions && rule.conditions.length > 0
    ? rule.conditions
    : [{ param: rule.param, op: rule.op, ifVal: rule.ifVal }];
  return conditions.every(c => {
    if (!c.param || c.ifVal === undefined || c.ifVal === null) return true;
    const val = autoGetValue(c.param, bms, inv);
    if (val === null) return false;
    return autoEval({ op: c.op, ifVal: parseFloat(c.ifVal) }, val);
  });
}

function autoEvalAll(bms, inv) {
  const now = Date.now();
  let anyChanged = false;

  autoRules.forEach(rule => {
    if (!rule.enabled) return;

    // Initializeaza starea sustinuta pentru regula aceasta
    if (!_autoSustainState[rule.id]) {
      _autoSustainState[rule.id] = { condTrueAt: null, fired: false };
    }
    const st = _autoSustainState[rule.id];

    const condMet = autoEvalConditions(rule, bms, inv);
    const sustainSec = parseInt(rule.sustainSec) || 0;  // 0 = fara sustinere

    if (!condMet) {
      // Conditia e falsa — reseteaza cronometrul si starea "fired"
      if (st.condTrueAt !== null || st.fired) {
        if (st.condTrueAt !== null) {
          autoLogEntry('⏱ Reset cronometru: ' + rule.desc, 'var(--text3)');
        }
        st.condTrueAt = null;
        st.fired = false;
        anyChanged = true;
      }
      return;
    }

    // Conditia e adevarata
    if (st.condTrueAt === null) {
      // Tocmai a devenit adevarata — porneste cronometrul
      st.condTrueAt = now;
      if (sustainSec > 0) {
        autoLogEntry('⏱ Start cronometru ' + sustainSec + 's: ' + rule.desc, 'var(--text3)');
      }
      anyChanged = true;
    }

    // Daca regula a tras deja (once) si conditia inca e adevarata — nu mai face nimic
    if (st.fired) return;

    // Verifica daca s-a scurs timpul de sustinere
    const elapsed = (now - st.condTrueAt) / 1000;
    if (sustainSec > 0 && elapsed < sustainSec) return;  // nu inca

    // Executa actiunile (o singura data cat timp conditia e adevarata)
    st.fired = true;
    rule.lastFired = now;
    rule.fireCount = (rule.fireCount || 0) + 1;
    anyChanged = true;

    const actions = rule.actions && rule.actions.length > 0
      ? rule.actions
      : [{ action: rule.action, thenVal: rule.thenVal }];
    actions.forEach(a => {
      if (a.action) autoExecuteAction({ action: a.action, thenVal: a.thenVal });
    });
  });

  if (anyChanged) { autoSaveRules(); autoRenderRules(); }
}

// ─── Sys Config ──────────────────────────────────────────────
async function loadConfig() {
  try {
    const r = await fetch('/api/config');
    const d = await r.json();
    const el = document.getElementById('sys-config');
    if (el) el.innerHTML = Object.entries(d).map(([k,v]) =>
      `<span style="color:var(--text2)">${k}:</span> <span style="color:var(--text)">${v}</span><br>`
    ).join('');
  } catch(e) {}
}

// ─── Init ────────────────────────────────────────────────────
// ─── Dată & Oră Sistem ───────────────────────────────────────
// Lista completă de fusuri orare comune + căutare
const TZ_LIST = [
  "Europe/Bucharest","Europe/London","Europe/Paris","Europe/Berlin","Europe/Rome",
  "Europe/Madrid","Europe/Amsterdam","Europe/Brussels","Europe/Vienna","Europe/Warsaw",
  "Europe/Prague","Europe/Budapest","Europe/Athens","Europe/Helsinki","Europe/Stockholm",
  "Europe/Oslo","Europe/Copenhagen","Europe/Zurich","Europe/Lisbon","Europe/Dublin",
  "Europe/Kiev","Europe/Moscow","Europe/Istanbul","Europe/Sofia","Europe/Belgrade",
  "Europe/Zagreb","Europe/Sarajevo","Europe/Skopje","Europe/Ljubljana","Europe/Vilnius",
  "Europe/Riga","Europe/Tallinn","Europe/Minsk","Europe/Chisinau","Europe/Nicosia",
  "Europe/Luxembourg","Europe/Monaco","Europe/Vaduz","Europe/San_Marino","Europe/Andorra",
  "Africa/Cairo","Africa/Johannesburg","Africa/Lagos","Africa/Nairobi","Africa/Casablanca",
  "America/New_York","America/Chicago","America/Denver","America/Los_Angeles",
  "America/Toronto","America/Vancouver","America/Sao_Paulo","America/Argentina/Buenos_Aires",
  "America/Mexico_City","America/Bogota","America/Lima","America/Santiago",
  "Asia/Dubai","Asia/Riyadh","Asia/Tehran","Asia/Karachi","Asia/Kolkata",
  "Asia/Dhaka","Asia/Bangkok","Asia/Singapore","Asia/Shanghai","Asia/Tokyo",
  "Asia/Seoul","Asia/Jakarta","Asia/Taipei","Asia/Hong_Kong","Asia/Kuala_Lumpur",
  "Asia/Jerusalem","Asia/Beirut","Asia/Amman","Asia/Baghdad","Asia/Baku",
  "Australia/Sydney","Australia/Melbourne","Australia/Brisbane","Australia/Perth",
  "Pacific/Auckland","Pacific/Honolulu","Pacific/Fiji",
  "UTC","GMT",
];

// Mapare nume țări/orașe → timezone
const TZ_ALIASES = {
  "romania":"Europe/Bucharest","bucuresti":"Europe/Bucharest","bucharest":"Europe/Bucharest",
  "anglia":"Europe/London","londra":"Europe/London","london":"Europe/London",
  "franta":"Europe/Paris","paris":"Europe/Paris","france":"Europe/Paris",
  "germania":"Europe/Berlin","berlin":"Europe/Berlin","germany":"Europe/Berlin",
  "italia":"Europe/Rome","roma":"Europe/Rome","rome":"Europe/Rome","italy":"Europe/Rome",
  "spania":"Europe/Madrid","madrid":"Europe/Madrid","spain":"Europe/Madrid",
  "grecia":"Europe/Athens","atena":"Europe/Athens","greece":"Europe/Athens","athens":"Europe/Athens",
  "turcia":"Europe/Istanbul","istanbul":"Europe/Istanbul","turkey":"Europe/Istanbul",
  "rusia":"Europe/Moscow","moscova":"Europe/Moscow","moscow":"Europe/Moscow","russia":"Europe/Moscow",
  "ucraina":"Europe/Kiev","kiev":"Europe/Kiev","ukraine":"Europe/Kiev",
  "ungaria":"Europe/Budapest","budapest":"Europe/Budapest","hungary":"Europe/Budapest",
  "polonia":"Europe/Warsaw","varsovia":"Europe/Warsaw","warsaw":"Europe/Warsaw","poland":"Europe/Warsaw",
  "cehia":"Europe/Prague","praga":"Europe/Prague","prague":"Europe/Prague","czechia":"Europe/Prague",
  "austria":"Europe/Vienna","viena":"Europe/Vienna","vienna":"Europe/Vienna",
  "elvetia":"Europe/Zurich","zurich":"Europe/Zurich","switzerland":"Europe/Zurich",
  "olanda":"Europe/Amsterdam","amsterdam":"Europe/Amsterdam","netherlands":"Europe/Amsterdam",
  "belgia":"Europe/Brussels","bruxelles":"Europe/Brussels","brussels":"Europe/Brussels","belgium":"Europe/Brussels",
  "suedia":"Europe/Stockholm","stockholm":"Europe/Stockholm","sweden":"Europe/Stockholm",
  "norvegia":"Europe/Oslo","oslo":"Europe/Oslo","norway":"Europe/Oslo",
  "danemarca":"Europe/Copenhagen","copenhaga":"Europe/Copenhagen","copenhagen":"Europe/Copenhagen","denmark":"Europe/Copenhagen",
  "finlanda":"Europe/Helsinki","helsinki":"Europe/Helsinki","finland":"Europe/Helsinki",
  "portugalia":"Europe/Lisbon","lisabona":"Europe/Lisbon","lisbon":"Europe/Lisbon","portugal":"Europe/Lisbon",
  "irlanda":"Europe/Dublin","dublin":"Europe/Dublin","ireland":"Europe/Dublin",
  "moldova":"Europe/Chisinau","chisinau":"Europe/Chisinau","chisinău":"Europe/Chisinau",
  "bulgaria":"Europe/Sofia","sofia":"Europe/Sofia",
  "serbia":"Europe/Belgrade","belgrad":"Europe/Belgrade","belgrade":"Europe/Belgrade",
  "croatia":"Europe/Zagreb","zagreb":"Europe/Zagreb",
  "slovenia":"Europe/Ljubljana","ljubljana":"Europe/Ljubljana",
  "dubai":"Asia/Dubai","uae":"Asia/Dubai",
  "india":"Asia/Kolkata","mumbai":"Asia/Kolkata","delhi":"Asia/Kolkata",
  "china":"Asia/Shanghai","shanghai":"Asia/Shanghai","beijing":"Asia/Shanghai",
  "japonia":"Asia/Tokyo","tokyo":"Asia/Tokyo","japan":"Asia/Tokyo",
  "australia":"Australia/Sydney","sydney":"Australia/Sydney",
  "noua zeelanda":"Pacific/Auckland","auckland":"Pacific/Auckland",
  "sua":"America/New_York","new york":"America/New_York","chicago":"America/Chicago",
  "los angeles":"America/Los_Angeles","california":"America/Los_Angeles",
  "canada":"America/Toronto","toronto":"America/Toronto",
  "brazilia":"America/Sao_Paulo","sao paulo":"America/Sao_Paulo","brazil":"America/Sao_Paulo",
  "egipt":"Africa/Cairo","cairo":"Africa/Cairo","egypt":"Africa/Cairo",
};

function dtSearchTz() {
  const q = document.getElementById('dt-tz-search').value.trim().toLowerCase();
  const sel = document.getElementById('dt-tz-results');
  sel.innerHTML = '<option value="">— rezultate —</option>';
  if (q.length < 2) return;

  const results = new Set();

  // Alias exact
  if (TZ_ALIASES[q]) results.add(TZ_ALIASES[q]);
  // Alias parțial
  Object.entries(TZ_ALIASES).forEach(([k, v]) => {
    if (k.includes(q)) results.add(v);
  });
  // Căutare în lista de timezone-uri
  TZ_LIST.forEach(tz => {
    if (tz.toLowerCase().includes(q)) results.add(tz);
  });

  results.forEach(tz => {
    const opt = document.createElement('option');
    opt.value = tz; opt.textContent = tz;
    sel.appendChild(opt);
  });

  // Auto-selectează primul rezultat
  if (sel.options.length > 1) sel.selectedIndex = 1;
}

async function dtApplyTz() {
  const sel = document.getElementById('dt-tz-results');
  const inp = document.getElementById('dt-tz-search');
  const tz  = sel.value || TZ_ALIASES[inp.value.trim().toLowerCase()] || inp.value.trim();
  if (!tz) { alert('Selectează sau introdu un fus orar.'); return; }
  const el = document.getElementById('dt-tz-resp');
  el.style.display = 'block'; el.style.color = 'var(--text3)'; el.textContent = 'Se aplică...';
  try {
    const r = await fetch('/api/system/timezone', {
      method: 'POST', headers: {'Content-Type':'application/json'},
      body: JSON.stringify({timezone: tz})
    });
    const d = await r.json();
    if (d.ok) {
      el.style.color = 'var(--ok)';
      el.textContent = '✓ ' + d.message;
      setTimeout(dtRefresh, 1500);
    } else {
      el.style.color = 'var(--danger)'; el.textContent = '✗ ' + (d.error || 'Eroare');
    }
  } catch(e) { el.style.color='var(--danger)'; el.textContent='✗ '+e; }
}

async function dtNtpSync() {
  const el = document.getElementById('dt-tz-resp');
  el.style.display='block'; el.style.color='var(--text3)'; el.textContent='Se sincronizează NTP...';
  try {
    const r = await fetch('/api/system/ntp', {method:'POST'});
    const d = await r.json();
    el.style.color = d.ok ? 'var(--ok)' : 'var(--danger)';
    el.textContent = (d.ok ? '✓ ' : '✗ ') + (d.message || d.error);
    if (d.ok) setTimeout(dtRefresh, 2000);
  } catch(e) { el.style.color='var(--danger)'; el.textContent='✗ '+e; }
}

function dtFillNow() {
  const n = new Date();
  document.getElementById('dt-year').value  = n.getFullYear();
  document.getElementById('dt-month').value = n.getMonth()+1;
  document.getElementById('dt-day').value   = n.getDate();
  document.getElementById('dt-hour').value  = n.getHours();
  document.getElementById('dt-min').value   = n.getMinutes();
  document.getElementById('dt-sec').value   = n.getSeconds();
}

async function dtSetManual() {
  const y = document.getElementById('dt-year').value;
  const mo= document.getElementById('dt-month').value;
  const d = document.getElementById('dt-day').value;
  const h = document.getElementById('dt-hour').value;
  const mi= document.getElementById('dt-min').value;
  const s = document.getElementById('dt-sec').value;
  if (!y||!mo||!d||!h) { alert('Completează cel puțin An, Lună, Zi, Oră.'); return; }
  const el = document.getElementById('dt-manual-resp');
  el.style.display='block'; el.style.color='var(--text3)'; el.textContent='Se setează...';
  try {
    const r = await fetch('/api/system/datetime', {
      method:'POST', headers:{'Content-Type':'application/json'},
      body: JSON.stringify({year:+y,month:+mo,day:+d,hour:+h,minute:+mi||0,second:+s||0})
    });
    const data = await r.json();
    el.style.color = data.ok ? 'var(--ok)' : 'var(--danger)';
    el.textContent = (data.ok?'✓ ':'✗ ') + (data.message||data.error);
    if (data.ok) setTimeout(dtRefresh, 1000);
  } catch(e) { el.style.color='var(--danger)'; el.textContent='✗ '+e; }
}

async function dtRefresh() {
  try {
    const r = await fetch('/api/system/datetime');
    const d = await r.json();
    const el = document.getElementById('dt-current');
    const tzEl = document.getElementById('dt-tz-current');
    if (el) el.textContent = d.datetime || '—';
    if (tzEl) tzEl.textContent = 'Fus orar: ' + (d.timezone||'—') + '  |  NTP: ' + (d.ntp_active?'activ ✓':'inactiv');
  } catch(e) {}
}

setInterval(dtRefresh, 5000);

// ─────────────────────────────────────────────────────────────
// METEO — Open-Meteo API (fără cheie, gratuit)
// Coordonate și parametri PV din setări (dinamice)
// IMPORTANT: Definit la nivel global (înainte de DOMContentLoaded)
// astfel încât savePvSettings() să poată apela fetchWeather().
// ─────────────────────────────────────────────────────────────
let _pvCfg = {
  lat:        44.494,
  lon:        24.331,
  tilt:       30,      // grade față de orizontal
  azimuth:    180,     // 180 = Sud
  kwp:        5.0,     // kWp instalat
  efficiency: 0.80,    // eficiență sistem (0–1)
};

function wxBuildUrl() {
  return `https://api.open-meteo.com/v1/forecast?latitude=${_pvCfg.lat}&longitude=${_pvCfg.lon}`
    + `&hourly=temperature_2m,precipitation,cloudcover,windspeed_10m,relativehumidity_2m,shortwave_radiation,weathercode`
    + `&daily=weathercode,temperature_2m_max,temperature_2m_min,precipitation_sum,shortwave_radiation_sum`
    + `&current_weather=true`
    + `&wind_speed_unit=kmh&timezone=Europe%2FBucharest&forecast_days=7`;
}

// Corecție radiație pentru înclinare și azimut față de plan orizontal
// Formulă simplificată: factorul de corecție depinde de tilt și abaterea față de Sud
function pvTiltAzimuthFactor(tiltDeg, azimuthDeg) {
  const tiltRad = tiltDeg * Math.PI / 180;
  // Abatere față de Sud (azimuth ideal = 180°): 0=perfect Sud
  const devFromSouth = Math.abs(azimuthDeg - 180);
  const azRad = devFromSouth * Math.PI / 180;
  // Factor orientare: 1.0 la Sud perfect, scade cu abaterea
  const azFactor = Math.cos(azRad * 0.7);  // coeficient empiric
  // Factor tilt: maxim la ~35° pentru lat ~44°, scade spre 0° și 90°
  // optLatTilt ≈ latitudine × 0.87
  const optTilt = _pvCfg.lat * 0.87;
  const tiltFactor = Math.cos((tiltDeg - optTilt) * Math.PI / 180 * 0.6);
  return Math.max(0.5, Math.min(1.15, azFactor * tiltFactor));
}

// WMO Weather codes → emoji + descriere RO
function wxCodeInfo(code) {
  if (code === 0)               return { icon: '☀️',  desc: 'Cer senin' };
  if (code <= 2)                return { icon: '🌤️',  desc: 'Parțial înnorat' };
  if (code === 3)               return { icon: '☁️',  desc: 'Înnorat' };
  if (code <= 49)               return { icon: '🌫️',  desc: 'Ceață / chiciură' };
  if (code <= 57)               return { icon: '🌦️',  desc: 'Burniță' };
  if (code <= 67)               return { icon: '🌧️',  desc: 'Ploaie' };
  if (code <= 77)               return { icon: '🌨️',  desc: 'Ninsoare' };
  if (code <= 82)               return { icon: '🌦️',  desc: 'Averse' };
  if (code <= 86)               return { icon: '🌨️',  desc: 'Averse ninsoare' };
  if (code <= 99)               return { icon: '⛈️',  desc: 'Furtună' };
  return                               { icon: '❓',  desc: 'Necunoscut' };
}

// Estimare productie PV din radiatia solara (kWh/m² sau W/m²) → kWh sau W
// Foloseste _pvCfg (kwp, efficiency, tilt, azimuth)
function pvEstimateFromRadiation(solarKwhM2, peakKwp) {
  const pkwp  = peakKwp || _pvCfg.kwp  || 5.0;
  const eff   = _pvCfg.efficiency       || 0.80;
  const corr  = pvTiltAzimuthFactor(_pvCfg.tilt, _pvCfg.azimuth);
  return Math.max(0, solarKwhM2 * pkwp * eff * corr).toFixed(1);
}

// Estimare putere instantanee W din radiatia solara W/m²
function pvEstimatePowerW(radWm2) {
  const pkwp  = _pvCfg.kwp        || 5.0;
  const eff   = _pvCfg.efficiency || 0.80;
  const corr  = pvTiltAzimuthFactor(_pvCfg.tilt, _pvCfg.azimuth);
  return Math.round(radWm2 * pkwp * 1000 / 1000 * eff * corr);  // W
}

// Formatare ora locala
function wxFmtHour(isoStr) {
  const d = new Date(isoStr);
  return d.getHours().toString().padStart(2,'0') + ':00';
}

// Zi saptamana RO
const WX_DAYS_RO = ['Dum','Lun','Mar','Mie','Joi','Vin','Sâm'];
function wxDayName(dateStr) {
  const d = new Date(dateStr + 'T00:00:00');
  return WX_DAYS_RO[d.getDay()];
}

let _wxData = null;
let _wxLastFetch = 0;
const WX_REFETCH_MS = 15 * 60 * 1000; // 15 minute

async function fetchWeather() {
  const now = Date.now();
  if (_wxData && (now - _wxLastFetch) < WX_REFETCH_MS) {
    renderWeather(_wxData);
    return;
  }
  try {
    const resp = await fetch(wxBuildUrl());
    if (!resp.ok) throw new Error('HTTP ' + resp.status);
    _wxData = await resp.json();
    _wxLastFetch = now;
    renderWeather(_wxData);
  } catch(e) {
    const hourlyEl = document.getElementById('wx-hourly');
    const daysEl   = document.getElementById('wx-days');
    if (hourlyEl) hourlyEl.innerHTML = `<div class="weather-err">⚠ Eroare meteo: ${e.message}</div>`;
    if (daysEl)   daysEl.innerHTML   = '';
    document.getElementById('wx-updated').textContent = 'eroare';
  }
}

function renderWeather(d) {
  if (!d || !d.current_weather) return;

  const cw   = d.current_weather;
  const hr   = d.hourly;
  const dy   = d.daily;
  const nowH = new Date(cw.time + ':00').getTime();

  // ── Găsim indexul orar curent ──
  let curIdx = 0;
  for (let i = 0; i < hr.time.length; i++) {
    if (new Date(hr.time[i]).getTime() <= nowH) curIdx = i;
  }

  // ── Starea curentă ──
  const curCode = cw.weathercode;
  const curInfo = wxCodeInfo(curCode);
  const curTemp  = Math.round(cw.temperature);
  const curWind  = Math.round(cw.windspeed);
  const curRad   = Math.round(hr.shortwave_radiation[curIdx] || 0);
  const curCloud = Math.round(hr.cloudcover[curIdx] || 0);
  const curHumid = Math.round(hr.relativehumidity_2m[curIdx] || 0);
  const curPrecip= (hr.precipitation[curIdx] || 0).toFixed(1);

  setText('wx-icon-now',    curInfo.icon);
  setText('wx-temp-now',    curTemp);
  setText('wx-desc-now',    curInfo.desc);
  setText('wx-wind',        curWind);
  setText('wx-cloud',       curCloud);
  setText('wx-humid',       curHumid);
  setText('wx-precip-now',  curPrecip);
  setText('wx-solar-now',   curRad);

  // Bară radiatia solara (max ~900 W/m²)
  const solarPct = Math.min(100, Math.round(curRad / 9));
  const solarBar = document.getElementById('wx-solar-bar');
  if (solarBar) solarBar.style.width = solarPct + '%';

  // Estimat PV azi din radiatia zilei curente (kWh/m² → kWh)
  const todayRadKwh = dy.shortwave_radiation_sum ? dy.shortwave_radiation_sum[0] : 0;
  setText('wx-pv-est-today', pvEstimateFromRadiation(todayRadKwh) + ' kWh');
  // Putere instant estimată din radiația curentă
  const pvNowW = pvEstimatePowerW(curRad);
  const pvNowEl = document.getElementById('wx-pv-now-w');
  if (pvNowEl) pvNowEl.textContent = pvNowW + ' W estimat acum';

  // Timestamp actualizare
  const updEl = document.getElementById('wx-updated');
  if (updEl) {
    const d2 = new Date();
    updEl.textContent = 'actualizat ' + d2.toLocaleTimeString('ro', {hour:'2-digit',minute:'2-digit'});
  }

  // Trimite datele meteo curente la server pentru evaluare conditii in automatizari
  fetch('/api/wx_update', {
    method: 'POST',
    headers: {'Content-Type':'application/json'},
    body: JSON.stringify({
      solar_radiation: curRad,
      temperature:     curTemp,
      cloudcover:      curCloud,
      precipitation:   parseFloat(curPrecip),
    })
  }).catch(() => {});

  // ── Prognoză orară (24h de la ora curentă) ──
  const hourlyEl = document.getElementById('wx-hourly');
  if (hourlyEl) {
    let html = '';
    const start = curIdx;
    const end   = Math.min(hr.time.length, start + 25);
    for (let i = start; i < end; i++) {
      const hInfo  = wxCodeInfo(hr.weathercode[i]);
      const hTemp  = Math.round(hr.temperature_2m[i]);
      const hRain  = (hr.precipitation[i] || 0).toFixed(1);
      const hRad   = Math.round(hr.shortwave_radiation[i] || 0);
      const hPct   = Math.min(100, Math.round(hRad / 9));
      const isNow  = (i === start);
      const hLabel = isNow ? 'acum' : wxFmtHour(hr.time[i]);
      html += `<div class="weather-hour${isNow ? ' now-hour' : ''}">
        <span class="weather-hour-time">${hLabel}</span>
        <span class="weather-hour-icon">${hInfo.icon}</span>
        <span class="weather-hour-temp">${hTemp}°</span>
        <span class="weather-hour-rain">${hRain > 0 ? hRain+'mm' : '—'}</span>
        <div class="weather-hour-solar" style="width:${hPct}%;background:${hPct>30?'linear-gradient(90deg,#f59e0b,#fbbf24)':'var(--bg4)'}" title="${hRad} W/m²"></div>
        <span style="font-family:var(--font-mono);font-size:9px;color:#f59e0b;opacity:${hPct>5?'1':'0.3'}">${hRad>0?hRad+'W':''}</span>
      </div>`;
    }
    hourlyEl.innerHTML = html;
  }

  // ── Prognoză zilnică (7 zile) ──
  const daysEl = document.getElementById('wx-days');
  if (daysEl && dy.time) {
    let html = '';
    for (let i = 0; i < dy.time.length; i++) {
      const dInfo  = wxCodeInfo(dy.weathercode[i]);
      const dMax   = Math.round(dy.temperature_2m_max[i]);
      const dMin   = Math.round(dy.temperature_2m_min[i]);
      const dRain  = (dy.precipitation_sum[i] || 0).toFixed(1);
      const dRad   = dy.shortwave_radiation_sum ? (dy.shortwave_radiation_sum[i] || 0).toFixed(1) : '—';
      const pvEst  = pvEstimateFromRadiation(dRad);
      const isToday = (i === 0);
      html += `<div class="weather-day">
        <span class="weather-day-name">${isToday ? 'AZI' : wxDayName(dy.time[i])}</span>
        <span class="weather-day-icon">${dInfo.icon}</span>
        <span class="weather-day-temps">${dMax}° / ${dMin}°</span>
        <span class="weather-day-rain">${dRain > 0 ? '💧 '+dRain+'mm' : '—'}</span>
        <span class="weather-day-solar">☀ ~${pvEst} kWh</span>
      </div>`;
    }
    daysEl.innerHTML = html;
  }
}

document.addEventListener('DOMContentLoaded', () => {
  initLiveChart();
  initCellsChart();
  loadConfig();
  loadIndexSettings();
  loadPvSettings();
  autoLoadRules();
  fetchStatus();
  dtRefresh();
  refreshWifiStatus();
  setInterval(refreshWifiStatus, 10000);

  // Apel initial meteo si refresh la fiecare 15 min
  fetchWeather();
  setInterval(fetchWeather, WX_REFETCH_MS);

  setInterval(fetchStatus, 3000);
  setInterval(autoLoadServerLog, 8000);
  setInterval(autoLoadRules, 5000);  // sincronizeaza starea regulilor de pe server (lastFired, fireCount)
  // Reîncarcă energia zilnică (azi injectat, azi importat etc.) la fiecare 15s
  // — se actualizează DOAR când pagina Producție este vizibilă
  setInterval(() => {
    if (document.getElementById('page-productie')?.classList.contains('active')) {
      loadProductieData();
    }
  }, 15000);
  // Reîncarcă totalurile de energie la fiecare 30s pentru Total Net dinamic live
  setInterval(async () => {
    try {
      const r = await fetch('/api/energy/total');
      const d = await r.json();
      _prodTotalImport = parseFloat(d.import_kwh_total    || 0);
      _prodTotalNet    = (parseFloat(d.inject_kwh_total || 0)) - _prodTotalImport;
      _prodTotalBatChg = parseFloat(d.bat_charge_kwh_total    || 0);
      _prodTotalBatDis = parseFloat(d.bat_discharge_kwh_total || 0);
      // Dacă pagina Producție este activă, loadProductieData va fi apelat
      // oricum din intervalul de 15s — nu mai redesenăm dublu
    } catch(e) {}
  }, 30000);
  autoLoadServerLog();
});

async function autoLoadServerLog() {
  try {
    const r = await fetch('/api/auto/log');
    const rows = await r.json();
    const el = document.getElementById('auto-log');
    if (!el || rows.length === 0) return;
    // Interclasăm cu log-ul client local
    const serverHtml = rows.slice(0, 50).map(e => {
      const ts = new Date(e.ts * 1000).toLocaleTimeString('ro-RO');
      return `<div><span style="color:var(--text3)">[${ts}]</span> <span style="color:var(--ok)">${e.msg}</span></div>`;
    }).join('');
    // Adăugăm după log-ul local existent
    const existingLocal = el.querySelector('.local-log-marker');
    if (!document.getElementById('server-log-section')) {
      const div = document.createElement('div');
      div.id = 'server-log-section';
      div.style.borderTop = '1px solid var(--border)';
      div.style.marginTop = '6px';
      div.style.paddingTop = '6px';
      div.innerHTML = '<div style="color:var(--text3);font-size:10px;margin-bottom:4px">LOG SERVER (executii fara browser):</div>' + serverHtml;
      el.appendChild(div);
    } else {
      document.getElementById('server-log-section').innerHTML =
        '<div style="color:var(--text3);font-size:10px;margin-bottom:4px">LOG SERVER (executii fara browser):</div>' + serverHtml;
    }
  } catch(e) {}
}
</script>
</body>
</html>
"""


# ─────────────────────────────────────────────────────────────
# Auto Rules – persistenta server-side (vizibila din orice browser)
# ─────────────────────────────────────────────────────────────
def db_get_auto_rules():
    try:
        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        c.execute("SELECT data FROM auto_rules ORDER BY id ASC")
        rows = c.fetchall()
        conn.close()
        rules = []
        for r in rows:
            try:
                rules.append(json.loads(r[0]))
            except:
                pass
        return rules
    except Exception as e:
        logger.warning("auto_rules get error: %s", e)
        return []

def db_save_auto_rules(rules):
    try:
        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        c.execute("DELETE FROM auto_rules")
        for rule in rules:
            c.execute("INSERT INTO auto_rules (id, data) VALUES (?, ?)",
                      (rule.get("id", int(time.time()*1000)), json.dumps(rule, ensure_ascii=False)))
        conn.commit()
        conn.close()
    except Exception as e:
        logger.warning("auto_rules save error: %s", e)

@app.route("/api/auto/rules", methods=["GET"])
def api_auto_rules_get():
    return jsonify(db_get_auto_rules())

@app.route("/api/auto/rules", methods=["POST"])
def api_auto_rules_save():
    rules = request.get_json() or []
    db_save_auto_rules(rules)
    return jsonify({"ok": True, "count": len(rules)})

@app.route("/api/auto/rules/<int:rule_id>", methods=["DELETE"])
def api_auto_rule_delete(rule_id):
    """Sterge complet o regula dupa ID."""
    rules = db_get_auto_rules()
    new_rules = [r for r in rules if r.get("id") != rule_id]
    if len(new_rules) == len(rules):
        return jsonify({"ok": False, "error": "Regula nu a fost gasita"}), 404
    db_save_auto_rules(new_rules)
    _auto_sustain_state.pop(rule_id, None)
    logger.info("Auto: regula %d stearsa.", rule_id)
    return jsonify({"ok": True, "deleted": rule_id, "remaining": len(new_rules)})

@app.route("/api/auto/rules/<int:rule_id>", methods=["PUT"])
def api_auto_rule_update(rule_id):
    """Modifica o regula existenta (edit complet)."""
    updated = request.get_json() or {}
    rules = db_get_auto_rules()
    found = False
    for i, r in enumerate(rules):
        if r.get("id") == rule_id:
            updated["id"] = rule_id
            updated.setdefault("fireCount", r.get("fireCount", 0))
            updated.setdefault("lastFired", r.get("lastFired", 0))
            rules[i] = updated
            found = True
            break
    if not found:
        return jsonify({"ok": False, "error": "Regula nu a fost gasita"}), 404
    db_save_auto_rules(rules)
    _auto_sustain_state.pop(rule_id, None)
    logger.info("Auto: regula %d modificata.", rule_id)
    return jsonify({"ok": True, "updated": rule_id})

@app.route("/")
def index():
    return Response(HTML_PAGE, mimetype="text/html")

@app.route("/api/status")
def api_status():
    with _lock:
        return jsonify({
            "bms":               dict(bms_data),
            "inverter":          dict(inverter_data),
            "bms_connected":     bms_connected,
            "inverter_connected":inverter_connected,
            "bms_error":         bms_error,
            "inverter_error":    inverter_error,
            "bms_enabled":       bms_enabled,
            "inverter_enabled":  inverter_enabled,
            "bms_transport":     bms_transport,
            "bms_ble_status":    bms_ble_status,
            "bms_ble_name":      bms_ble_name,
            "server_time":       datetime.now().isoformat(),
            "mqtt_connected":    mqtt_connected,
            "mqtt_broker":       MQTT_BROKER,
            "mqtt_error":        mqtt_error,
            "today_energy":      db_energy_today(),
        })

@app.route("/api/bms")
def api_bms():
    with _lock:
        return jsonify({"data": dict(bms_data), "connected": bms_connected, "error": bms_error})

@app.route("/api/inverter")
def api_inverter_status():
    with _lock:
        return jsonify({"data": dict(inverter_data), "connected": inverter_connected, "error": inverter_error})

# ─── Connect / Disconnect endpoints ─────────────────────────
@app.route("/api/bms/connect", methods=["POST"])
def api_bms_connect():
    global bms_enabled
    bms_enabled = True
    logger.info("BMS: activat prin API")
    return jsonify({"enabled": True, "message": "BMS polling activat"})

@app.route("/api/bms/disconnect", methods=["POST"])
def api_bms_disconnect():
    global bms_enabled, bms_connected, bms_error
    bms_enabled = False
    with _lock:
        bms_connected = False
        bms_error = "Deconectat manual"
    logger.info("BMS: dezactivat prin API")
    return jsonify({"enabled": False, "message": "BMS polling dezactivat"})

@app.route("/api/bms/ble/scan", methods=["POST"])
def api_bms_ble_scan():
    """Pornește o scanare Bluetooth LE (6s) și întoarce dispozitivele găsite."""
    if bms_transport == "ble" and bms_connected:
        return jsonify({"error": "Deconectează Bluetooth BMS înainte de a scana din nou"}), 409
    event  = threading.Event()
    result = {}
    _bms_ble_cmd_queue.put({"action": "scan", "event": event, "result": result})
    if not event.wait(timeout=12.0):
        return jsonify({"error": "Timeout la scanare Bluetooth"}), 504
    if "error" in result:
        return jsonify({"error": result["error"]}), 500
    return jsonify({"devices": result.get("devices", [])})


@app.route("/api/bms/ble/connect", methods=["POST"])
def api_bms_ble_connect():
    """
    Inițiază conectarea BLE la un JK BMS. Body: {"address":.., "password":.., "name":..}
    Răspunde imediat ('started'); starea reală (connecting/authenticating/connected/error)
    se urmărește prin /api/bms/ble/status.
    """
    data     = request.get_json() or {}
    address  = (data.get("address") or "").strip()
    password = (data.get("password") or "").strip()
    name     = data.get("name", "")
    if not address:
        return jsonify({"error": "Adresă BLE lipsă"}), 400

    event  = threading.Event()
    result = {}
    _bms_ble_cmd_queue.put({
        "action": "connect", "address": address, "password": password,
        "name": name, "event": event, "result": result,
    })
    if not event.wait(timeout=5.0):
        return jsonify({"error": "Timeout la inițiere conectare"}), 504
    if "error" in result:
        return jsonify({"error": result["error"]}), 500
    return jsonify({"started": True, "address": address})


@app.route("/api/bms/ble/disconnect", methods=["POST"])
def api_bms_ble_disconnect():
    if bms_transport != "ble":
        return jsonify({"ok": True, "message": "Nu era conectat prin Bluetooth"})
    event  = threading.Event()
    result = {}
    _bms_ble_cmd_queue.put({"action": "disconnect", "event": event, "result": result})
    event.wait(timeout=5.0)
    return jsonify({"ok": True})


@app.route("/api/bms/ble/status")
def api_bms_ble_status():
    with _lock:
        connected = bms_connected
    return jsonify({
        "transport": bms_transport,
        "status":    bms_ble_status,
        "error":     bms_ble_error,
        "address":   bms_ble_address,
        "name":      bms_ble_name,
        "connected": connected,
        "scanning":  bms_ble_scanning,
    })


@app.route("/api/inverter/connect", methods=["POST"])
def api_inverter_connect():
    global inverter_enabled
    inverter_enabled = True
    logger.info("Invertor: activat prin API")
    return jsonify({"enabled": True, "message": "Invertor polling activat"})

@app.route("/api/inverter/disconnect", methods=["POST"])
def api_inverter_disconnect():
    global inverter_enabled, inverter_connected, inverter_error
    inverter_enabled = False
    with _lock:
        inverter_connected = False
        inverter_error = "Deconectat manual"
    logger.info("Invertor: dezactivat prin API")
    return jsonify({"enabled": False, "message": "Invertor polling dezactivat"})

# ─── History endpoints ───────────────────────────────────────
@app.route("/api/history/bms")
def api_history_bms():
    hours = int(request.args.get("hours", 24))
    return jsonify(db_query("bms_log", hours))

@app.route("/api/history/inverter")
def api_history_inverter():
    hours = int(request.args.get("hours", 24))
    return jsonify(db_query("inverter_log", hours))

@app.route("/api/history/live")
def api_history_live():
    with _lock:
        bms = list(bms_history)[-100:]
        inv = list(inverter_history)[-100:]
    return jsonify({"bms": bms, "inverter": inv})

@app.route("/api/wx_update", methods=["POST"])
def api_wx_update():
    """Primeste datele meteo curente de la frontend si le stocheaza in _wx_cache."""
    global _wx_cache
    try:
        data = request.get_json(force=True, silent=True) or {}
        _wx_cache = {
            "solar_radiation": float(data.get("solar_radiation", 0)),
            "temperature":     float(data.get("temperature", 0)),
            "cloudcover":      float(data.get("cloudcover", 0)),
            "precipitation":   float(data.get("precipitation", 0)),
        }
        return jsonify({"ok": True})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})


@app.route("/api/energy")
def api_energy():
    """Energie zilnică acumulată: injecție, import, PV (ultimele 30 zile + azi)."""
    days = int(request.args.get("days", 30))
    totals = db_energy_total_get()
    settings = db_settings_get()
    return jsonify({
        "history": db_energy_query(days),
        "today":   db_energy_today(),
        "total_inject_kwh":        totals["inject_kwh_total"],
        "total_import_kwh":        totals["import_kwh_total"],
        "total_net_kwh":           totals["net_kwh_total"],   # inject - import
        "total_bat_charge_kwh":    totals["bat_charge_kwh_total"],
        "total_bat_discharge_kwh": totals["bat_discharge_kwh_total"],
        "settings": settings,
    })

@app.route("/api/energy/tables")
def api_energy_tables():
    """Tabel zilnic (730 zile FIFO) și tabel lunar (2 ani) pentru pagina Producție."""
    try:
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = sqlite3.Row
        c = conn.cursor()
        # Zilnic: ultimele 730 zile, descrescător
        c.execute("""
            SELECT date, load_kwh, pv_kwh, bat_charge_kwh, bat_discharge_kwh,
                   import_kwh, inject_kwh
            FROM energy_log
            WHERE date >= date('now', '-730 days')
            ORDER BY date DESC
        """)
        daily = [dict(r) for r in c.fetchall()]
        # Lunar: grupăm pe YYYY-MM, ultimii 2 ani
        c.execute("""
            SELECT strftime('%Y-%m', date) AS month,
                   SUM(load_kwh)          AS load_kwh,
                   SUM(pv_kwh)            AS pv_kwh,
                   SUM(bat_charge_kwh)    AS bat_charge_kwh,
                   SUM(bat_discharge_kwh) AS bat_discharge_kwh,
                   SUM(import_kwh)        AS import_kwh,
                   SUM(inject_kwh)        AS inject_kwh
            FROM energy_log
            WHERE date >= date('now', '-730 days')
            GROUP BY month
            ORDER BY month DESC
        """)
        monthly = [dict(r) for r in c.fetchall()]
        conn.close()
        return jsonify({"daily": daily, "monthly": monthly})
    except Exception as e:
        logger.warning("api_energy_tables error: %s", e)
        return jsonify({"daily": [], "monthly": []})

@app.route("/api/settings", methods=["GET"])
def api_settings_get():
    """Returnează setările index A+, A-, preț kWh."""
    return jsonify(db_settings_get())

@app.route("/api/settings", methods=["POST"])
def api_settings_set():
    """Salvează setările index A+, A-, preț kWh."""
    data = request.get_json() or {}
    allowed = {"index_aplus", "index_aminus", "pret_kwh", "billing_day", "pv_lat", "pv_lon", "pv_tilt", "pv_azimuth", "pv_kwp", "pv_efficiency"}
    saved = {}
    for key in allowed:
        if key in data:
            try:
                val = float(data[key])
                db_settings_set(key, val)
                saved[key] = val
            except (ValueError, TypeError):
                pass
    # pv_location_name e text liber (ex. "Curtișoara, Olt"), nu trece prin float()
    if "pv_location_name" in data:
        name = str(data["pv_location_name"]).strip()[:200]
        db_settings_set("pv_location_name", name)
        saved["pv_location_name"] = name
    return jsonify({"ok": True, "saved": saved})

@app.route("/api/energy/total", methods=["GET"])
def api_energy_total():
    """Totaluri pe viață: inject și net (inject - import)."""
    return jsonify(db_energy_total_get())

@app.route("/api/energy/total/reset", methods=["POST"])
def api_energy_total_reset():
    """Resetează totalul de viață (opțional, protejat)."""
    try:
        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        c.execute("UPDATE energy_total SET value = 0 WHERE key IN ('inject_kwh_total','import_kwh_total','bat_charge_kwh_total','bat_discharge_kwh_total')")
        conn.commit()
        conn.close()
        return jsonify({"ok": True})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})

@app.route("/api/energy/inject/reset", methods=["POST"])
def api_energy_inject_reset():
    """Resetează contorul 'Injectat Disponibil' (inject_kwh_total si import_kwh_total la 0).
    Folosit când userul citeste contorul fizic si vrea sa sincronizeze cu indexul A-/A+.
    """
    try:
        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        c.execute("UPDATE energy_total SET value = 0 WHERE key IN ('inject_kwh_total','import_kwh_total')")
        conn.commit()
        conn.close()
        logger.info("Reset inject/import total: inject_kwh_total si import_kwh_total = 0")
        return jsonify({"ok": True})
    except Exception as e:
        logger.warning("Reset inject total error: %s", e)
        return jsonify({"ok": False, "error": str(e)})


# ─────────────────────────────────────────────────────────────
# WhatsApp – Contacte & trimitere mesaje via CallMeBot
# ─────────────────────────────────────────────────────────────
# Înregistrare gratuită API key CallMeBot:
#   1. Adaugă +34 644 66 73 00 în agenda (CallMeBot)
#   2. Trimite "I allow callmebot to send me messages" pe WhatsApp la acel număr
#   3. Vei primi automat un apikey în răspuns — introdu-l mai jos
#
# Variabile template disponibile în mesaj:
#   {soc}         SOC baterie (%)
#   {pack_v}      Tensiune pack BMS (V)
#   {current}     Curent BMS (A)
#   {power}       Putere BMS (W)
#   {temp_avg}    Temperatură medie celule (°C)
#   {temp_mos}    Temperatură MOS (°C)
#   {pv_w}        Putere PV totală (W)
#   {pv_v}        Tensiune PV1 (V)
#   {load_w}      Consum sarcină (W)
#   {load_pct}    Sarcină invertor (%)
#   {grid_v}      Tensiune rețea (V)
#   {bat_v}       Tensiune baterie invertor (V)
#   {inv_temp}    Temperatură invertor (°C)
#   {mode}        Mod invertor (text)
#   {time}        Data și ora curentă
# ─────────────────────────────────────────────────────────────

def whatsapp_render_template(template: str, bms: dict, inv: dict) -> str:
    """Înlocuiește variabilele template cu valorile curente din BMS/Invertor."""
    now_str = datetime.now().strftime("%d.%m.%Y %H:%M")
    replacements = {
        "{soc}":      str(bms.get("soc", "—")),
        "{pack_v}":   str(round(bms.get("pack_voltage", 0), 2)),
        "{current}":  str(round(bms.get("current", 0), 2)),
        "{power}":    str(round(bms.get("power", 0), 1)),
        "{temp_avg}": str(round(bms.get("temp_avg", 0), 1)),
        "{temp_mos}": str(round(bms.get("temp_mos", 0), 1)),
        "{pv_w}":     str(round(inv.get("pv_power_total") or inv.get("pv_power") or 0, 0)),
        "{pv_v}":     str(round(inv.get("pv_voltage", 0), 1)),
        "{load_w}":   str(round(inv.get("load_power", 0), 0)),
        "{load_pct}": str(round(inv.get("load_pct", 0), 1)),
        "{grid_v}":   str(round(inv.get("grid_voltage", 0), 1)),
        "{bat_v}":    str(round(inv.get("battery_voltage", 0), 2)),
        "{inv_temp}": str(round(inv.get("inv_temp", 0), 0)),
        "{mode}":     str(inv.get("mode_str", "—")),
        "{time}":     now_str,
    }
    msg = template
    for key, val in replacements.items():
        msg = msg.replace(key, val)
    return msg

def whatsapp_send(phone: str, apikey: str, message: str) -> dict:
    """
    Trimite mesaj WhatsApp via CallMeBot API.
    Returnează {"ok": True/False, "status": ..., "error": ...}
    """
    try:
        import urllib.request
        import urllib.parse
        url = "https://api.callmebot.com/whatsapp.php"
        params = urllib.parse.urlencode({
            "phone":  phone,
            "text":   message,
            "apikey": apikey,
        })
        full_url = f"{url}?{params}"
        req = urllib.request.Request(full_url, headers={"User-Agent": "SolarDash/2.0"})
        with urllib.request.urlopen(req, timeout=10) as resp:
            body = resp.read().decode("utf-8", errors="replace")
            status = resp.status
        ok = status == 200 and "Message queued" in body
        logger.info("WhatsApp → %s: %s (HTTP %d)", phone, "OK" if ok else "FAIL", status)
        return {"ok": ok, "status": status, "body": body[:200]}
    except Exception as e:
        logger.warning("WhatsApp send error → %s: %s", phone, e)
        return {"ok": False, "error": str(e)}

def db_whatsapp_contacts_get():
    """Returnează lista contactelor WhatsApp."""
    try:
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = sqlite3.Row
        c = conn.cursor()
        c.execute("SELECT id, name, phone, apikey, enabled FROM whatsapp_contacts ORDER BY id ASC")
        rows = [dict(r) for r in c.fetchall()]
        conn.close()
        # Ascunde parțial apikey pentru securitate (afișăm doar primele 4 caractere)
        for r in rows:
            ak = r.get("apikey", "")
            r["apikey_masked"] = (ak[:4] + "****") if len(ak) >= 4 else ("****" if ak else "")
        return rows
    except Exception as e:
        logger.warning("whatsapp_contacts get error: %s", e)
        return []

def db_whatsapp_contacts_full():
    """Returnează lista completă (cu apikey întreg) — folosit intern."""
    try:
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = sqlite3.Row
        c = conn.cursor()
        c.execute("SELECT id, name, phone, apikey, enabled FROM whatsapp_contacts WHERE enabled=1 ORDER BY id ASC")
        rows = [dict(r) for r in c.fetchall()]
        conn.close()
        return rows
    except Exception as e:
        logger.warning("whatsapp_contacts full get error: %s", e)
        return []

@app.route("/api/whatsapp/contacts", methods=["GET"])
def api_whatsapp_contacts_get():
    """Returnează contactele WhatsApp (apikey parțial ascuns)."""
    return jsonify(db_whatsapp_contacts_get())

@app.route("/api/whatsapp/contacts", methods=["POST"])
def api_whatsapp_contacts_add():
    """Adaugă un contact WhatsApp nou."""
    data  = request.get_json() or {}
    name  = str(data.get("name",  "")).strip()
    phone = str(data.get("phone", "")).strip()
    apikey= str(data.get("apikey","")).strip()
    if not name or not phone:
        return jsonify({"ok": False, "error": "Nume și telefon obligatorii"}), 400
    # Normalizare număr: păstrăm doar cifre și +
    phone = "".join(c for c in phone if c.isdigit() or c == "+")
    if not phone.startswith("+"):
        phone = "+" + phone
    try:
        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        c.execute("INSERT INTO whatsapp_contacts (name, phone, apikey, enabled) VALUES (?,?,?,1)",
                  (name, phone, apikey))
        new_id = c.lastrowid
        conn.commit()
        conn.close()
        logger.info("WhatsApp: contact adăugat: %s (%s)", name, phone)
        return jsonify({"ok": True, "id": new_id})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})

@app.route("/api/whatsapp/contacts/<int:contact_id>", methods=["PUT"])
def api_whatsapp_contacts_update(contact_id):
    """Actualizează un contact WhatsApp existent."""
    data  = request.get_json() or {}
    name  = str(data.get("name",  "")).strip()
    phone = str(data.get("phone", "")).strip()
    apikey= str(data.get("apikey","")).strip()
    enabled = int(bool(data.get("enabled", True)))
    if not name or not phone:
        return jsonify({"ok": False, "error": "Nume și telefon obligatorii"}), 400
    phone = "".join(c for c in phone if c.isdigit() or c == "+")
    if not phone.startswith("+"):
        phone = "+" + phone
    # Dacă apikey e mascat (conține ****), păstrăm cel existent
    if "****" in apikey:
        try:
            conn = sqlite3.connect(DB_PATH)
            c = conn.cursor()
            c.execute("SELECT apikey FROM whatsapp_contacts WHERE id=?", (contact_id,))
            row = c.fetchone()
            conn.close()
            apikey = row[0] if row else ""
        except Exception:
            apikey = ""
    try:
        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        c.execute("UPDATE whatsapp_contacts SET name=?, phone=?, apikey=?, enabled=? WHERE id=?",
                  (name, phone, apikey, enabled, contact_id))
        conn.commit()
        conn.close()
        logger.info("WhatsApp: contact %d actualizat: %s (%s)", contact_id, name, phone)
        return jsonify({"ok": True})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})

@app.route("/api/whatsapp/contacts/<int:contact_id>", methods=["DELETE"])
def api_whatsapp_contacts_delete(contact_id):
    """Șterge un contact WhatsApp."""
    try:
        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        c.execute("DELETE FROM whatsapp_contacts WHERE id=?", (contact_id,))
        conn.commit()
        conn.close()
        logger.info("WhatsApp: contact %d șters.", contact_id)
        return jsonify({"ok": True})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})

@app.route("/api/whatsapp/test", methods=["POST"])
def api_whatsapp_test():
    """Trimite un mesaj de test la un contact specific."""
    data       = request.get_json() or {}
    contact_id = int(data.get("id", 0))
    try:
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = sqlite3.Row
        c = conn.cursor()
        c.execute("SELECT name, phone, apikey FROM whatsapp_contacts WHERE id=?", (contact_id,))
        row = c.fetchone()
        conn.close()
        if not row:
            return jsonify({"ok": False, "error": "Contact negăsit"}), 404
        with _lock:
            cur_bms = dict(bms_data)
            cur_inv = dict(inverter_data)
        msg = whatsapp_render_template(
            "🔆 SolarDash TEST\n"
            "SOC: {soc}% | PV: {pv_w}W\n"
            "Consum: {load_w}W | Mod: {mode}\n"
            "🕐 {time}",
            cur_bms, cur_inv
        )
        result = whatsapp_send(row["phone"], row["apikey"], msg)
        return jsonify(result)
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})

@app.route("/api/whatsapp/send", methods=["POST"])
def api_whatsapp_send():
    """Trimite un mesaj WhatsApp manual (cu template rendering)."""
    data    = request.get_json() or {}
    msg_tpl = str(data.get("message", "")).strip()
    ids     = data.get("contact_ids", [])   # listă de ID-uri contacte
    if not msg_tpl:
        return jsonify({"ok": False, "error": "Mesaj gol"}), 400
    with _lock:
        cur_bms = dict(bms_data)
        cur_inv = dict(inverter_data)
    rendered = whatsapp_render_template(msg_tpl, cur_bms, cur_inv)
    results  = []
    try:
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = sqlite3.Row
        c = conn.cursor()
        if ids:
            placeholders = ",".join("?" for _ in ids)
            c.execute(f"SELECT id, name, phone, apikey FROM whatsapp_contacts WHERE id IN ({placeholders}) AND enabled=1", ids)
        else:
            c.execute("SELECT id, name, phone, apikey FROM whatsapp_contacts WHERE enabled=1")
        contacts = [dict(r) for r in c.fetchall()]
        conn.close()
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})
    for ct in contacts:
        res = whatsapp_send(ct["phone"], ct["apikey"], rendered)
        res["name"]  = ct["name"]
        res["phone"] = ct["phone"]
        results.append(res)
    all_ok = all(r.get("ok") for r in results)
    return jsonify({"ok": all_ok, "sent_to": len(results), "results": results, "rendered_message": rendered})

def _inv_send_cmd(cmd_str: str, timeout: float = 8.0) -> dict:
    """
    Trimite o comandă la invertor prin coada thread-ului de polling.
    Evită conflictul de port serial cu poll thread-ul.
    """
    event  = threading.Event()
    result = {}
    _inv_cmd_queue.put({"cmd": cmd_str, "event": event, "result": result})
    if not event.wait(timeout=timeout):
        return {"ok": False, "response": "Timeout — invertorul nu a răspuns în timp util"}
    return result

@app.route("/api/inverter/params")
def api_inverter_params():
    """Citește parametrii de configurare din invertor via QPIRI prin coada de comenzi."""
    res  = _inv_send_cmd("QPIRI", timeout=10.0)
    resp = res.get("response", "").strip()
    if not resp.startswith("(") or "NAK" in resp:
        return jsonify({"ok": False, "error": f"QPIRI răspuns invalid: {resp!r}"})
    p = resp[1:].split()
    # Indexuri QPIRI confirmate 100% prin teste diagnostice pe SUMRY:
    # (230.0 44.3 230.0 50.0 44.3 0200 0200 48.0 50.0 48.0 54.9 53.5 2 002 080 ...)
    # idx 7  = ? constant 48.0 — nu se modifică cu nicio comandă testată
    # idx 8  = PBCV — revenire la rețea    (modificat de PBCV, confirmat)
    # idx 9  = PSDV — cut-off              (constant 48.0 în testele noastre — de verificat)
    # idx 10 = bulk voltage — READ-ONLY    (54.9V, nu se poate modifica prin serial)
    # idx 11 = float voltage — PBFT        (53.5V → se modifică cu PBFT, confirmat)
    # idx 13 = curent AC — MUCHGC          (002)
    # idx 14 = curent total — MNCHGC       (080)
    # idx 25 = copie PBCV (se schimbă identic cu idx 8)
    try:
        return jsonify({
            "ok":     True,
            "raw":    p,
            "pbcv":   float(p[8])   if len(p) > 8  else None,  # PBCV — idx 8, confirmat
            "psdv":   float(p[9])   if len(p) > 9  else None,  # PSDV — idx 9
            "pbft":   float(p[10])  if len(p) > 10 else None,  # bulk — read-only
            "pcvv":   float(p[11])  if len(p) > 11 else None,  # float — setat cu PBFT
            "muchgc": int(p[13])    if len(p) > 13 else None,
            "mnchgc": int(p[14])    if len(p) > 14 else None,
        })
    except Exception as e:
        return jsonify({"ok": False, "error": str(e), "raw": p})

@app.route("/api/inverter/cmd", methods=["POST"])
def api_inverter_cmd():
    """
    Trimite comenzi la invertor prin coada thread-ului de polling.
    Evită conflictul de port serial.
    Body JSON: { "cmd": "PBFT54.8" }
    """
    data    = request.get_json() or {}
    cmd_str = data.get("cmd", "").strip()

    if not cmd_str:
        return jsonify({"error": "Comandă lipsă"}), 400

    ALLOWED_CMDS = ["POP", "PCP", "MNCHGC", "MUCHGC", "PBCV", "PSDV", "PCVV", "PBFT", "PPVOKC"]
    if not any(cmd_str.startswith(p) for p in ALLOWED_CMDS):
        return jsonify({"error": "Comandă nepermisă"}), 403

    res = _inv_send_cmd(cmd_str)
    return jsonify({"sent": cmd_str, "response": res.get("response", ""), "ok": res.get("ok", False)})

# ─── Comenzi BMS ─────────────────────────────────────────────
BMS_PASSWORD = "0766"   # Parola JK BMS — necesară înaintea oricărei comenzi write

def _bms_build_write_frame(tag_byte: int, value_bytes: bytes) -> bytes:
    """
    Construiește un frame de scriere JK BMS v19.
    Structură: STX(2) + LENGTH(2) + TERMINAL(4) + CMD(1=0x02) + SOURCE(1=0x03)
               + TRANSPORT(1=0x00) + TAG(1) + VALUE(n) + RECORD_NO(4) + END(1) + CRC(2)
    LENGTH = dimensiunea totală a frame-ului (convenție JK, identic cu READALL).
    """
    body = bytearray([
        0x4E, 0x57,              # STX
        0x00, 0x00,              # LENGTH — completat mai jos
        0x00, 0x00, 0x00, 0x00, # TERMINAL (broadcast)
        0x02,                    # CMD: Write
        0x03,                    # SOURCE: PC
        0x00,                    # TRANSPORT: Request
        tag_byte,                # TAG
    ]) + bytearray(value_bytes) + bytearray([
        0x00, 0x00, 0x00, 0x00, # RECORD_NO
        0x68,                    # END
        0x00, 0x00,              # CRC placeholder
    ])
    total = len(body)
    body[2] = (total >> 8) & 0xFF
    body[3] = total & 0xFF
    cs = jk_checksum(body[:-2])
    body[-2] = (cs >> 8) & 0xFF
    body[-1] = cs & 0xFF
    return bytes(body)


@app.route("/api/bms/write", methods=["POST"])
def api_bms_write():
    """
    Scrie parametri în JK BMS cu autentificare prin parolă.
    Protocolul JK necesită:
      1. Frame parolă  (tag 0x0A, valoare ASCII a parolei — ex. '0766')
      2. Pauză 200ms pentru ca BMS-ul să proceseze autentificarea
      3. Frame comandă efectivă (tag MOS / balansare)
    Body JSON: { "tag": "DA", "value": 1 }
    tag: DA=charge MOS (0xAB), DB=discharge MOS (0xAC), DC=balance (0x9D)
    """
    data  = request.get_json() or {}
    tag   = data.get("tag")
    value = data.get("value")

    WRITABLE = {
        "DA": (0xAB, "Charge MOS Switch"),
        "DB": (0xAC, "Discharge MOS Switch"),
        "DC": (0x9D, "Balance Switch"),
    }

    if tag not in WRITABLE:
        return jsonify({"error": "Tag nepermis"}), 403

    tag_byte, name = WRITABLE[tag]
    value_byte = int(value) & 0xFF

    # ── Transport Bluetooth activ: trimitem prin conexiunea BLE persistentă ──
    if bms_transport == "ble":
        if not bms_connected:
            return jsonify({"error": "BMS Bluetooth neconectat"}), 409
        event  = threading.Event()
        result = {}
        _bms_ble_cmd_queue.put({
            "action": "write", "tag_byte": tag_byte, "value_byte": value_byte,
            "event": event, "result": result,
        })
        if not event.wait(timeout=5.0):
            return jsonify({"error": "Timeout scriere Bluetooth"}), 504
        if result.get("ok"):
            return jsonify({"written": name, "value": value_byte, "raw_response": "ble"})
        return jsonify({"error": result.get("error", "Eroare scriere Bluetooth")}), 500

    # ── Transport RS485 (implicit) — cale existentă, neschimbată ──
    # Frame 1: autentificare cu parolă (tag 0x0A, valoare = ASCII al parolei)
    pw_bytes  = BMS_PASSWORD.encode("ascii")   # b'0766' = 0x30 0x37 0x36 0x36
    pw_frame  = _bms_build_write_frame(0x0A, pw_bytes)

    # Frame 2: comanda efectivă (1 byte valoare)
    cmd_frame = _bms_build_write_frame(tag_byte, bytes([value_byte]))

    try:
        with _bms_serial_lock:
            ser = serial.Serial(
                BMS_PORT, BMS_BAUDRATE, timeout=2,
                xonxoff=False, rtscts=False, dsrdtr=False,
            )
            time.sleep(0.1)
            ser.reset_input_buffer()

            # Pas 1: trimitem parola
            ser.write(pw_frame)
            logger.info("[BMS-WRITE] Parolă trimisă (%d bytes): %s", len(pw_frame), pw_frame.hex())
            time.sleep(0.25)   # BMS are nevoie de ~200ms să valideze parola
            ser.read(64)       # consumăm ACK-ul de la parolă (ignorat)

            # Pas 2: trimitem comanda efectivă
            ser.write(cmd_frame)
            logger.info("[BMS-WRITE] Comandă %s=%d trimisă (%d bytes): %s",
                        name, value_byte, len(cmd_frame), cmd_frame.hex())
            time.sleep(0.4)
            raw = ser.read(128)
            ser.close()

        if raw and len(raw) > 2:
            logger.info("[BMS-WRITE] %s=%d → ACK primit: %s", name, value_byte, raw.hex())
            return jsonify({"written": name, "value": value_byte, "raw_response": raw.hex()})
        else:
            logger.warning("[BMS-WRITE] %s=%d → Fără ACK din BMS", name, value_byte)
            return jsonify({"written": name, "value": value_byte,
                            "raw_response": "no_response",
                            "warning": "BMS nu a răspuns după comandă"}), 202
    except Exception as e:
        logger.error("[BMS-WRITE] Eroare: %s", e)
        return jsonify({"error": str(e)}), 500


@app.route("/api/system/datetime", methods=["GET"])
def api_system_datetime_get():
    """Returnează data/ora curentă a sistemului și fusul orar."""
    try:
        import subprocess
        tz_out = subprocess.run(["timedatectl", "show", "--no-pager", "-p",
                                 "Timezone,NTPSynchronized,NTPActive"],
                                capture_output=True, text=True, timeout=5).stdout
        tz_info = {}
        for line in tz_out.strip().splitlines():
            if "=" in line:
                k, v = line.split("=", 1)
                tz_info[k.strip()] = v.strip()
        return jsonify({
            "datetime": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "timezone": tz_info.get("Timezone", "necunoscut"),
            "ntp_active": tz_info.get("NTPSynchronized", "no").lower() == "yes",
        })
    except Exception as e:
        return jsonify({"datetime": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                        "timezone": "necunoscut", "ntp_active": False, "error": str(e)})

@app.route("/api/system/datetime", methods=["POST"])
def api_system_datetime_set():
    """Setează manual data/ora sistemului (dezactivează NTP automat)."""
    data = request.get_json() or {}
    try:
        year   = int(data.get("year",   2026))
        month  = int(data.get("month",  1))
        day    = int(data.get("day",    1))
        hour   = int(data.get("hour",   0))
        minute = int(data.get("minute", 0))
        second = int(data.get("second", 0))
        dt_str = f"{year:04d}-{month:02d}-{day:02d} {hour:02d}:{minute:02d}:{second:02d}"
        import subprocess
        # Dezactivăm NTP înainte de setare manuală
        subprocess.run(["sudo", "timedatectl", "set-ntp", "false"], timeout=5)
        r = subprocess.run(["sudo", "timedatectl", "set-time", dt_str],
                           capture_output=True, text=True, timeout=5)
        if r.returncode == 0:
            return jsonify({"ok": True, "message": f"Ora setată: {dt_str}"})
        else:
            return jsonify({"ok": False, "error": r.stderr.strip() or "Eroare timedatectl"})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})

@app.route("/api/system/timezone", methods=["POST"])
def api_system_timezone_set():
    """Setează fusul orar al sistemului."""
    data = request.get_json() or {}
    tz = data.get("timezone", "").strip()
    if not tz:
        return jsonify({"ok": False, "error": "Fus orar lipsă"})
    # Validare minimală — nu permitem caractere periculoase
    allowed = set("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789/_+-")
    if not all(c in allowed for c in tz):
        return jsonify({"ok": False, "error": "Caractere invalide în fus orar"})
    try:
        import subprocess
        r = subprocess.run(["sudo", "timedatectl", "set-timezone", tz],
                           capture_output=True, text=True, timeout=5)
        if r.returncode == 0:
            return jsonify({"ok": True, "message": f"Fus orar setat: {tz}"})
        else:
            return jsonify({"ok": False, "error": r.stderr.strip() or "Timezone invalid"})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})

@app.route("/api/system/ntp", methods=["POST"])
def api_system_ntp_sync():
    """Activează NTP și forțează sincronizarea."""
    try:
        import subprocess
        subprocess.run(["sudo", "timedatectl", "set-ntp", "true"], timeout=5)
        # Forțează sync imediat dacă chrony/systemd-timesyncd e disponibil
        for cmd in [["sudo", "chronyc", "makestep"], ["sudo", "systemctl", "restart", "systemd-timesyncd"]]:
            try:
                subprocess.run(cmd, timeout=5, capture_output=True)
            except:
                pass
        time.sleep(1)
        # Verifică dacă s-a sincronizat
        r = subprocess.run(["timedatectl", "show", "-p", "NTPSynchronized"],
                           capture_output=True, text=True, timeout=5)
        synced = "yes" in r.stdout.lower()
        return jsonify({
            "ok": True,
            "message": "NTP activat" + (" și sincronizat ✓" if synced else " — sincronizare în curs (poate dura 30s)")
        })
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})

# ─────────────────────────────────────────────────────────────
# WiFi Provisioning — AP "solardash" (fără parolă) ↔ client rețea acasă
# ─────────────────────────────────────────────────────────────
def _nmcli(args, timeout=15):
    """Rulează nmcli cu argumentele date. Returnează CompletedProcess."""
    import subprocess
    return subprocess.run(["nmcli"] + args, capture_output=True, text=True, timeout=timeout)


def _wifi_unescape(field):
    """nmcli terse mode escapează ':' din valori ca '\\:' — le refacem."""
    return field.replace("\\:", ":").strip()


def wifi_ensure_ap_profile():
    """
    Creează (dacă nu există) profilul NetworkManager pentru hotspot-ul
    de provisioning "solardash" — rețea deschisă, fără parolă, pe
    192.168.1.1. Idempotent — poate fi apelat oricând (ex. la pornire).
    """
    try:
        r = _nmcli(["-t", "-f", "NAME", "connection", "show"])
        existing = [_wifi_unescape(l) for l in r.stdout.splitlines() if l.strip()]
        if WIFI_AP_CON_NAME in existing:
            return True, ""

        r = _nmcli([
            "connection", "add", "type", "wifi", "ifname", WIFI_IFACE,
            "con-name", WIFI_AP_CON_NAME, "autoconnect", "no",
            "ssid", WIFI_AP_SSID,
        ])
        if r.returncode != 0:
            return False, r.stderr.strip() or "Eroare creare profil AP"

        mods = [
            ["802-11-wireless.mode", "ap"],
            ["802-11-wireless.band", "bg"],
            ["wifi-sec.key-mgmt", "none"],          # rețea deschisă, fără parolă
            ["ipv4.method", "shared"],               # NM pornește DHCP/NAT automat
            ["ipv4.addresses", WIFI_AP_CIDR],
            ["ipv6.method", "disabled"],
            ["connection.autoconnect-priority", "-10"],
        ]
        for key, val in mods:
            _nmcli(["connection", "modify", WIFI_AP_CON_NAME, key, val])
        return True, ""
    except Exception as e:
        return False, str(e)


def wifi_active_connection_name():
    """Numele conexiunii active curent pe interfața WIFI_IFACE (sau None)."""
    try:
        r = _nmcli(["-t", "-f", "NAME,DEVICE,TYPE", "connection", "show", "--active"])
        for line in r.stdout.splitlines():
            if not line.strip():
                continue
            parts = line.split(":")
            if len(parts) >= 3 and parts[1] == WIFI_IFACE and "wireless" in parts[2]:
                return _wifi_unescape(parts[0])
        return None
    except Exception:
        return None


def wifi_get_status():
    """
    Starea curentă WiFi:
      mode: "ap" | "client" | "disconnected"
      ssid, ip
    """
    active = wifi_active_connection_name()
    if active is None:
        return {"mode": "disconnected", "ssid": None, "ip": None}

    if active == WIFI_AP_CON_NAME:
        return {"mode": "ap", "ssid": WIFI_AP_SSID, "ip": WIFI_AP_IP}

    ip_addr = None
    try:
        r = _nmcli(["-g", "IP4.ADDRESS", "device", "show", WIFI_IFACE])
        ip_line = r.stdout.strip().splitlines()[0] if r.stdout.strip() else ""
        ip_addr = ip_line.split("/")[0] if ip_line else None
    except Exception:
        pass

    return {"mode": "client", "ssid": active, "ip": ip_addr}


@app.route("/api/wifi/status")
def api_wifi_status():
    st = wifi_get_status()
    return jsonify(st)


@app.route("/api/wifi/scan", methods=["POST"])
def api_wifi_scan():
    """Scanează rețelele WiFi disponibile și le returnează, sortate după semnal."""
    try:
        with _wifi_lock:
            r = _nmcli([
                "-t", "-f", "SSID,SIGNAL,SECURITY,IN-USE",
                "device", "wifi", "list", "--rescan", "yes", "ifname", WIFI_IFACE,
            ], timeout=20)
        if r.returncode != 0:
            return jsonify({"error": r.stderr.strip() or "Eroare scanare WiFi"})

        seen = {}
        for line in r.stdout.splitlines():
            if not line.strip():
                continue
            parts = line.split(":")
            if len(parts) < 4:
                continue
            ssid = _wifi_unescape(parts[0])
            if not ssid or ssid == WIFI_AP_SSID:
                continue   # ascundem propriul hotspot din listă
            try:
                signal = int(parts[1])
            except ValueError:
                signal = 0
            security = _wifi_unescape(parts[2])
            in_use = parts[3].strip() == "*"
            secured = bool(security) and security.upper() != "--"
            prev = seen.get(ssid)
            if prev is None or signal > prev["signal"]:
                seen[ssid] = {"ssid": ssid, "signal": signal, "secured": secured, "in_use": in_use}

        networks = sorted(seen.values(), key=lambda n: -n["signal"])
        return jsonify({"networks": networks})
    except Exception as e:
        return jsonify({"error": str(e)})


@app.route("/api/wifi/connect", methods=["POST"])
def api_wifi_connect():
    """Conectează Raspberry Pi la rețeaua WiFi indicată (dispare AP-ul 'solardash')."""
    data = request.get_json() or {}
    ssid = (data.get("ssid") or "").strip()
    password = data.get("password") or ""
    if not ssid:
        return jsonify({"ok": False, "error": "SSID lipsă"})

    try:
        with _wifi_lock:
            args = ["device", "wifi", "connect", ssid, "ifname", WIFI_IFACE]
            if password:
                args += ["password", password]
            r = _nmcli(args, timeout=30)

            if r.returncode != 0:
                err = (r.stderr or r.stdout or "Eroare conectare").strip()
                return jsonify({"ok": False, "error": err})

            # Ne asigurăm că hotspot-ul de provisioning e oprit — pe interfață
            # unică (AP+STA nu e suportat concurent pe majoritatea placilor Pi)
            # nmcli îl dezactivează automat, dar închidem explicit pentru siguranță.
            _nmcli(["connection", "down", WIFI_AP_CON_NAME], timeout=10)

        st = wifi_get_status()
        return jsonify({"ok": True, **st})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})


@app.route("/api/wifi/disconnect", methods=["POST"])
def api_wifi_disconnect():
    """Deconectează de la rețeaua curentă și repornește hotspot-ul 'solardash'."""
    try:
        with _wifi_lock:
            ok, err = wifi_ensure_ap_profile()
            if not ok:
                return jsonify({"ok": False, "error": err})

            active = wifi_active_connection_name()
            if active and active != WIFI_AP_CON_NAME:
                _nmcli(["connection", "down", active], timeout=10)

            r = _nmcli(["connection", "up", WIFI_AP_CON_NAME], timeout=15)
            if r.returncode != 0:
                return jsonify({"ok": False, "error": r.stderr.strip() or "Eroare pornire hotspot"})

        st = wifi_get_status()
        return jsonify({"ok": True, **st})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})


def wifi_startup_init():
    """
    La pornirea serviciului: creează profilul AP dacă lipsește și, dacă
    interfața WiFi nu e deja conectată la o rețea reală, pornește hotspot-ul
    'solardash' pentru provisioning.

    Reîncearcă mai multe ori la boot, pentru că NetworkManager poate avea
    nevoie de câteva secunde ca să fie complet pregătit după ce systemd
    raportează serviciul ca "started" — altfel primul (și singurul) apel
    nmcli putea eșua la primul boot, lăsând hotspot-ul nepornit definitiv.
    """
    max_attempts = 10
    delay_seconds = 3

    for attempt in range(1, max_attempts + 1):
        try:
            ok, err = wifi_ensure_ap_profile()
            if not ok:
                logger.warning(
                    "WiFi: nu s-a putut crea profilul AP (încercarea %d/%d): %s",
                    attempt, max_attempts, err
                )
                time.sleep(delay_seconds)
                continue

            active = wifi_active_connection_name()
            if active is None:
                r = _nmcli(["connection", "up", WIFI_AP_CON_NAME], timeout=15)
                if r.returncode == 0:
                    logger.info("WiFi: hotspot 'solardash' pornit (fără parolă) pe %s", WIFI_AP_IP)
                    return
                else:
                    logger.warning(
                        "WiFi: nu s-a putut porni hotspot-ul (încercarea %d/%d): %s",
                        attempt, max_attempts, r.stderr.strip()
                    )
                    time.sleep(delay_seconds)
                    continue
            else:
                logger.info("WiFi: interfață deja conectată la '%s'", active)
                return
        except Exception as e:
            logger.warning(
                "WiFi: eroare la inițializare (încercarea %d/%d): %s",
                attempt, max_attempts, e
            )
            time.sleep(delay_seconds)

    logger.error("WiFi: nu s-a reușit pornirea hotspot-ului după %d încercări.", max_attempts)


@app.route("/api/config")
def api_config():
    return jsonify({
        "bms_port":              BMS_PORT,
        "inverter_port":         INVERTER_PORT,
        "bms_baudrate":          BMS_BAUDRATE,
        "inverter_baudrate":     INVERTER_BAUDRATE,
        "poll_interval_bms":     POLL_INTERVAL_BMS,
        "poll_interval_inverter":POLL_INTERVAL_INVERTER,
        "bms_enabled":           bms_enabled,
        "inverter_enabled":      inverter_enabled,
    })

# ─────────────────────────────────────────────────────────────
# Demo mode – date simulate când hardware nu e conectat
# ─────────────────────────────────────────────────────────────
def demo_bms_thread():
    global bms_data, bms_connected, bms_error
    import math
    t = 0
    db_counter = 0
    while True:
        t += 1
        soc     = max(20, min(100, 75 + 10 * math.sin(t / 120)))
        voltage = 48.0 + (soc - 50) * 0.08
        cells_count = 16
        base_cell_v = voltage / cells_count
        cells   = [round(base_cell_v + (0.002 * math.sin(t / 30 + i)), 3) for i in range(cells_count)]
        current = -5 + 8 * math.sin(t / 60)
        power   = round(voltage * current, 1)
        d = {
            "soc": round(soc, 1), "pack_voltage": round(voltage, 2),
            "current": round(current, 2), "power": power,
            "cells": cells, "cell_count": cells_count,
            "cell_min": min(cells), "cell_max": max(cells),
            "cell_avg": round(sum(cells)/len(cells), 3),
            "cell_delta": round(max(cells)-min(cells), 3),
            "temp1": round(28 + 2*math.sin(t/200), 1),
            "temp2": round(27 + 2*math.sin(t/200 + 1), 1),
            "temp_mos": round(35 + 3*math.sin(t/150), 1),
            "temp_avg": round(28 + 2*math.sin(t/200), 1),
            "temp_max": round(30 + 2*math.sin(t/200), 1),
            "capacity_remain": round(200 * soc / 100, 1),
            "capacity_nominal": 200.0, "cycles": 47,
            "balancing": 1 if t % 60 < 30 else 0,
            "balance_current": round(abs(0.05 * math.sin(t/10)), 3),
            "charge_switch": True, "discharge_switch": True, "balance_switch": True,
            "alarms": [], "alarms_raw": 0,
            "ovp": 3.650, "uvp": 2.800,
            "timestamp": datetime.now().isoformat(),
        }
        with _lock:
            bms_data = d
            bms_connected = True
            bms_error = ""
            bms_history.append({"ts": time.time(), "soc": d["soc"],
                "voltage": d["pack_voltage"], "current": d["current"],
                "power": d["power"], "temp": d["temp_avg"]})
        db_counter += 1
        if db_counter >= 5:
            db_insert_bms(d)
            db_counter = 0
        time.sleep(2)

def demo_inverter_thread():
    global inverter_data, inverter_connected, inverter_error
    import math
    t = 0
    db_counter = 0
    modes = [2, 2, 2, 3, 2, 2, 2, 1]
    mode_names = ["Power On", "Standby", "Line (Rețea)", "Battery (Baterie)", "Fault", "Power Saving"]
    while True:
        t += 1
        mode = modes[t % len(modes)]
        hour = datetime.now().hour
        pv_factor = max(0, math.sin(math.pi * (hour - 6) / 12)) if 6 <= hour <= 18 else 0
        pv_power  = round(pv_factor * 3500 + 50 * math.sin(t/30), 1) if pv_factor > 0 else 0
        pv_power  = max(0, pv_power)
        pv_voltage= round(380 + 20*pv_factor + 5*math.sin(t/20), 1) if pv_power > 0 else 0
        pv_current= round(pv_power / max(pv_voltage, 1), 2) if pv_voltage > 0 else 0
        load      = round(800 + 400*math.sin(t/90), 0)
        bat_v     = round(48.5 + 2*math.sin(t/120), 1)
        d = {
            "grid_voltage": round(230 + 3*math.sin(t/50), 1),
            "grid_freq":    round(50.0 + 0.1*math.sin(t/40), 2),
            "ac_out_voltage": round(230 + 1*math.sin(t/50), 1),
            "ac_out_freq":    round(50.0 + 0.05*math.sin(t/40), 2),
            "ac_out_apparent_power": int(load * 1.1),
            "ac_out_active_power":   int(load),
            "load_pct": int(load / 5000 * 100),
            "load_power": int(load),
            "bus_voltage": int(bat_v * 10),
            "battery_voltage": bat_v,
            "battery_current": int((pv_power - load) / max(bat_v, 1)),
            "battery_capacity": 75,
            "battery_discharge_current": max(0, int((load - pv_power) / max(bat_v, 1))),
            "inv_temp": int(40 + 10 * load / 5000),
            "pv_voltage": pv_voltage, "pv_current": pv_current, "pv_power": pv_power,
            # Dual MPPT — string 2 (simulat ca ~40% din total)
            "pv2_voltage": round(pv_voltage * 0.95, 1) if pv_power > 0 else 0,
            "pv2_current": round(pv_current * 0.42, 2) if pv_power > 0 else 0,
            "pv2_power":   round(pv_power * 0.40, 1),
            "pv_power_total": round(pv_power * 1.40, 1),
            "grid_power": 0.0 if mode == 3 else round(max(0, int(load) - round(pv_power*1.40,1)), 1),
            "grid_direction": 0 if mode == 3 else (
                -1 if round(pv_power*1.40,1) > int(load) + 100 else
                (1 if round(max(0, int(load) - round(pv_power*1.40,1)), 1) > 10 else 0)
            ),
            "grid_net_power": 0.0 if mode == 3 else (
                round(-(round(pv_power*1.40,1) - int(load)), 1) if round(pv_power*1.40,1) > int(load) + 100 else
                round(max(0, int(load) - round(pv_power*1.40,1)), 1)
            ),
            "mode": mode, "mode_str": mode_names[mode],
            "mode_raw": ["P","S","L","B","F","H"][mode],
            "charging": pv_power > 100, "charging_scc": pv_power > 100, "charging_ac": False,
            "warnings": [], "timestamp": datetime.now().isoformat(),
        }
        with _lock:
            inverter_data = d
            inverter_connected = True
            inverter_error = ""
            inverter_history.append({"ts": time.time(), "pv_power": d["pv_power"],
                "load_power": d["load_power"], "battery_voltage": d["battery_voltage"],
                "grid_voltage": d["grid_voltage"], "mode": d["mode"]})
        db_counter += 1
        if db_counter >= 5:
            db_insert_inverter(d)
            db_counter = 0
        time.sleep(3)

# ─────────────────────────────────────────────────────────────
# FIX 1: Motor automatizare SERVER-SIDE
# Regulile sunt evaluate pe server la fiecare 5 secunde,
# indiferent dacă browserul este deschis sau nu.
# ─────────────────────────────────────────────────────────────
_auto_sustain_state = {}  # { rule_id: { condTrueAt: float|None, fired: bool } }

def auto_eval_condition(cond, bms, inv):
    """
    Evaluează o singură condiție IF față de datele curente BMS/Invertor/timp.

    ATENȚIE la ordinea operațiilor:
    - op='in' are ifVal=listă → NU facem float() pe ea
    - op normal are ifVal=număr → facem float()
    - Citim val din sursă ÎNAINTE de orice comparație
    """
    param  = cond.get("param", "")
    op     = cond.get("op", "eq")
    if_val = cond.get("ifVal")

    if not param or if_val is None:
        return False

    # ── 1. Citim valoarea curentă din sursă ─────────────────────
    if param.startswith("time."):
        key = param[5:]
        now = datetime.now()
        mapping = {
            "hour":    now.hour,
            "minute":  now.minute,
            "weekday": now.isoweekday(),  # 1=Lun .. 7=Dum (ISO)
            "day":     now.day,
            "month":   now.month,
            "year":    now.year,
        }
        val = mapping.get(key)
        if val is None:
            return False
    elif param.startswith("bms."):
        val = bms.get(param[4:])
    elif param.startswith("inv."):
        val = inv.get(param[4:])
    elif param.startswith("wx."):
        # Date meteo din cache Open-Meteo (actualizat la 15 min de frontend, stocat in _wx_cache)
        mapping_wx = {
            "solar_radiation": _wx_cache.get("solar_radiation", 0),
            "temperature":     _wx_cache.get("temperature", 0),
            "cloudcover":      _wx_cache.get("cloudcover", 0),
            "precipitation":   _wx_cache.get("precipitation", 0),
        }
        val = mapping_wx.get(param[3:])
        if val is None:
            return False
    else:
        return False

    if val is None:
        return False

    # ── 2. Operator 'in': ifVal e o listă → comparație directă ──
    if op == "in":
        if not isinstance(if_val, list):
            return False
        try:
            return int(round(float(val))) in [int(x) for x in if_val]
        except (TypeError, ValueError):
            return False

    # ── 3. Operatori normali: convertim ambii la float ───────────
    try:
        fval = float(val)
        fthr = float(if_val)
    except (TypeError, ValueError):
        return False

    if op == "gt":  return fval >  fthr
    if op == "lt":  return fval <  fthr
    if op == "gte": return fval >= fthr
    if op == "lte": return fval <= fthr
    if op == "eq":  return fval == fthr
    if op == "neq": return fval != fthr
    return False

def auto_server_log(msg):
    """Stochează log-ul de automatizare în SQLite pentru afișare în UI."""
    try:
        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        c.execute("""
            CREATE TABLE IF NOT EXISTS auto_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts REAL NOT NULL,
                msg TEXT NOT NULL
            )
        """)
        c.execute("INSERT INTO auto_log (ts, msg) VALUES (?, ?)", (time.time(), msg))
        # Păstrăm ultimele 500 intrări
        c.execute("DELETE FROM auto_log WHERE id NOT IN (SELECT id FROM auto_log ORDER BY id DESC LIMIT 500)")
        conn.commit()
        conn.close()
    except Exception as e:
        logger.debug("auto_log insert error: %s", e)

def auto_server_execute_direct(action, then_val):
    """
    Execută acțiunea direct prin coada de comenzi — evită conflictul de port serial
    cu inverter_poll_thread.
    """
    try:
        if action.startswith("inv_cmd_"):
            cmd = action.replace("inv_cmd_", "") if action != "inv_cmd_custom" else (then_val or "")
            if cmd:
                res = _inv_send_cmd(cmd, timeout=10.0)
                logger.info("[AUTO-SRV] inv cmd %s → %s", cmd, "ACK" if res.get("ok") else res.get("response","")[:40])

        elif action == "inv_chgcurrent":
            val = str(int(float(then_val or 0))).zfill(2)
            res = _inv_send_cmd(f"MUCHGC0{val}", timeout=10.0)
            logger.info("[AUTO-SRV] Curent incarcare AC = %sA → %s", then_val, "ACK" if res.get("ok") else res.get("response",""))

        elif action == "inv_maxchgcurrent":
            val = str(int(float(then_val or 0))).zfill(3)
            res = _inv_send_cmd(f"MNCHGC{val}", timeout=10.0)
            logger.info("[AUTO-SRV] Curent max incarcare = %sA → %s", then_val, "ACK" if res.get("ok") else res.get("response",""))

        elif action == "inv_pbcv":
            res = _inv_send_cmd(f"PBCV{float(then_val or 44.0):.1f}", timeout=10.0)
            logger.info("[AUTO-SRV] Back-to-grid = %sV → %s", then_val, "ACK" if res.get("ok") else res.get("response",""))

        elif action == "inv_psdv":
            res = _inv_send_cmd(f"PSDV{float(then_val or 42.0):.1f}", timeout=10.0)
            logger.info("[AUTO-SRV] Cut-off = %sV → %s", then_val, "ACK" if res.get("ok") else res.get("response",""))

        elif action == "inv_floatvoltage":
            res = _inv_send_cmd(f"PBFT{float(then_val or 54.4):.1f}", timeout=10.0)
            logger.info("[AUTO-SRV] Tensiune float (PBFT) = %sV → %s", then_val, "ACK" if res.get("ok") else res.get("response",""))

        elif action == "inv_bulkvoltage":
            # Bulk voltage read-only pe SUMRY — nu se poate modifica prin serial
            logger.warning("[AUTO-SRV] Tensiune bulk read-only pe acest model, comanda ignorata")

        elif action in ("bms_charge_on", "bms_charge_off",
                        "bms_discharge_on", "bms_discharge_off",
                        "bms_balance_on", "bms_balance_off"):
            tag_map = {
                "bms_charge_on":    ("DA", 1), "bms_charge_off":    ("DA", 0),
                "bms_discharge_on": ("DB", 1), "bms_discharge_off": ("DB", 0),
                "bms_balance_on":   ("DC", 1), "bms_balance_off":   ("DC", 0),
            }
            tag, val = tag_map[action]
            WRITABLE = {
                "DA": (0xAB, "Charge MOS Switch"),
                "DB": (0xAC, "Discharge MOS Switch"),
                "DC": (0x9D, "Balance Switch"),
            }
            tag_byte, name = WRITABLE[tag]
            # Parolă + comandă (identic cu api_bms_write)
            pw_frame  = _bms_build_write_frame(0x0A, BMS_PASSWORD.encode("ascii"))
            cmd_frame = _bms_build_write_frame(tag_byte, bytes([val & 0xFF]))
            with _bms_serial_lock:
                ser = serial.Serial(
                    BMS_PORT, BMS_BAUDRATE, timeout=2,
                    xonxoff=False, rtscts=False, dsrdtr=False,
                )
                time.sleep(0.1)
                ser.reset_input_buffer()
                ser.write(pw_frame)
                time.sleep(0.25)
                ser.read(64)       # ACK parolă
                ser.write(cmd_frame)
                time.sleep(0.4)
                ser.read(64)       # ACK comandă
                ser.close()
            logger.info("[AUTO-SRV-DIRECT] BMS %s (%s) = %d (cu parolă)", tag, name, val)

        elif action == "notify":
            # Notificarea browser nu se poate executa server-side; se loghează
            logger.info("[AUTO-SRV-DIRECT] Notificare (browser-only): %s", then_val)

        elif action == "whatsapp_notify":
            # Trimitere mesaj WhatsApp via CallMeBot (server-side, funcționează fără browser)
            # then_val = JSON string: {"message": "...", "contact_ids": [1,2,...]}
            # sau simplu string = mesajul (se trimite la TOATE contactele active)
            try:
                import json as _json
                try:
                    payload = _json.loads(then_val)
                    msg_tpl  = payload.get("message", then_val)
                    ids      = payload.get("contact_ids", [])
                except Exception:
                    msg_tpl = then_val
                    ids     = []
                with _lock:
                    cur_bms = dict(bms_data)
                    cur_inv = dict(inverter_data)
                rendered = whatsapp_render_template(msg_tpl, cur_bms, cur_inv)
                contacts = db_whatsapp_contacts_full()
                if ids:
                    contacts = [ct for ct in contacts if ct["id"] in ids]
                sent = 0
                for ct in contacts:
                    if not ct.get("apikey"):
                        logger.warning("[AUTO-WA] Contact %s fără API key, skip.", ct["name"])
                        continue
                    res = whatsapp_send(ct["phone"], ct["apikey"], rendered)
                    if res.get("ok"):
                        sent += 1
                        auto_server_log(f"[WA] Mesaj trimis → {ct['name']} ({ct['phone']})")
                    else:
                        auto_server_log(f"[WA] EROARE → {ct['name']}: {res.get('error', 'necunoscută')}")
                logger.info("[AUTO-SRV-DIRECT] WhatsApp: trimis la %d/%d contacte", sent, len(contacts))
            except Exception as e:
                logger.warning("[AUTO-SRV-DIRECT] whatsapp_notify error: %s", e)


    except Exception as e:
        logger.warning("[AUTO-SRV-DIRECT] Eroare la actiunea %s: %s", action, e)
        auto_server_log(f"[EROARE AUTO] {action}: {e}")


def automation_engine_thread():
    """
    Thread server-side care evaluează regulile de automatizare la fiecare 5 secunde.
    Funcționează independent de browser — regulile se execută oricând.

    FIX-URI v2:
    1. Cooldown corect: fired se resetează NUMAI după cooldown + condiție falsă.
       condTrueAt se pune None doar după reset complet (nu înaintea verificării cooldown).
    2. Condiții multiple (2-3 IF): condiții fără param sunt ignorate corect;
       dacă NICIO condiție validă nu există → regula e sărită (nu se execută aiurea).
    3. Salvare selectivă: salvăm în DB NUMAI regulile modificate (lastFired/fireCount),
       nu suprascriete tot array-ul la fiecare tick.
    4. Fără HTTP intern: acțiunile se execută DIRECT (nu mai facem urllib la 127.0.0.1)
       → elimină deadlock-ul potențial și latența.
    """
    logger.info("Automation engine thread pornit (server-side, fara browser)")
    # Așteptăm 5s la start — suficient, nu mai e nevoie de Flask ready pentru HTTP
    time.sleep(5)

    while True:
        try:
            rules = db_get_auto_rules()
            now_ts = time.time()
            rules_modified = False

            with _lock:
                cur_bms = dict(bms_data)
                cur_inv = dict(inverter_data)

            for rule in rules:
                if not rule.get("enabled", True):
                    continue

                rid = rule.get("id")
                if rid not in _auto_sustain_state:
                    _auto_sustain_state[rid] = {"condTrueAt": None, "fired": False, "cooldown_until": 0}
                st = _auto_sustain_state[rid]

                # ── Construim lista de condiții validă ──────────────────
                conditions = rule.get("conditions") or [{
                    "param": rule.get("param"),
                    "op":    rule.get("op"),
                    "ifVal": rule.get("ifVal"),
                }]
                # Filtrăm condițiile incomplete
                # ATENȚIE: ifVal=0 e valid! Verificăm explicit None, nu falsy.
                # Pentru op='in', ifVal e listă — acceptăm doar liste nevide.
                def _cond_valid(c):
                    if not c.get("param") or not c.get("op"):
                        return False
                    iv = c.get("ifVal")
                    if iv is None:
                        return False
                    if isinstance(iv, list):
                        return len(iv) > 0
                    return True
                valid_conds = [c for c in conditions if _cond_valid(c)]

                # FIX 2: dacă nu există nicio condiție validă → skip (nu executa)
                if not valid_conds:
                    continue

                cond_met = all(auto_eval_condition(c, cur_bms, cur_inv) for c in valid_conds)
                sustain_sec = int(rule.get("sustainSec") or 0)
                cooldown    = max(10, int(rule.get("cooldown") or 60))

                if not cond_met:
                    # Condiție falsă → resetăm cronometrul de susținere
                    if st["condTrueAt"] is not None:
                        st["condTrueAt"] = None
                        logger.debug("[AUTO-SRV] Cond. falsă, reset cronometru: %s", rule.get("desc", rid))

                    # fired se resetează după cooldown (condiție falsă)
                    if st["fired"] and now_ts >= st.get("cooldown_until", 0):
                        st["fired"] = False
                        logger.debug("[AUTO-SRV] Cooldown expirat (cond. falsă), regula resetată: %s", rule.get("desc", rid))
                    continue

                # Condiție adevărată
                if st["condTrueAt"] is None:
                    st["condTrueAt"] = now_ts
                    if sustain_sec > 0:
                        logger.info("[AUTO-SRV] Start cronometru %ds: %s", sustain_sec, rule.get("desc", rid))

                # Dacă regula a tras deja, verificăm cooldown-ul.
                # Dacă cooldown-ul nu a expirat → așteptăm, nu facem nimic.
                # Dacă cooldown-ul a expirat → resetăm fired și CONTINUĂM în același tick
                # să verificăm sustain-ul (fără continue suplimentar) — astfel regula
                # poate trage din nou imediat dacă sustain-ul e 0, sau pornește
                # cronometrul corect dacă sustain > 0.
                # NU resetăm condTrueAt la expirarea cooldown-ului — îl menținem din
                # momentul când condiția a devenit adevărată (resetul lui se face NUMAI
                # când condiția devine falsă, ramura not-cond_met de mai sus).
                if st["fired"]:
                    if now_ts < st.get("cooldown_until", 0):
                        continue  # cooldown activ — mai așteptăm
                    # Cooldown expirat: resetăm fired și cădem prin la verificarea sustain
                    st["fired"] = False
                    logger.debug("[AUTO-SRV] Cooldown expirat (cond. adevărată), regula gata de retriggering: %s", rule.get("desc", rid))
                    # condTrueAt NU se resetează — cronometrul de sustain rulează continuu
                    # din momentul când condiția a devenit prima oară adevărată

                # Verificăm timpul de susținere
                elapsed = now_ts - (st["condTrueAt"] or now_ts)
                if sustain_sec > 0 and elapsed < sustain_sec:
                    continue

                # ── Executăm acțiunile ───────────────────────────────────
                st["fired"] = True
                st["cooldown_until"] = now_ts + cooldown  # FIX 1: setăm cooldown absolut
                rule["lastFired"] = int(now_ts * 1000)    # ms pentru JS (Date.now() compat)
                rule["fireCount"] = rule.get("fireCount", 0) + 1
                rules_modified = True

                actions = rule.get("actions") or [{
                    "action":  rule.get("action"),
                    "thenVal": rule.get("thenVal"),
                }]
                desc = rule.get("desc", str(rid))
                logger.info("[AUTO-SRV] Regula declanșată: %s", desc)
                auto_server_log(f"[AUTO] {desc}")

                for a in actions:
                    act = a.get("action", "")
                    val = a.get("thenVal", "")
                    if act:
                        # FIX 4: execuție directă, fără HTTP intern
                        auto_server_execute_direct(act, val)

            # FIX 3: salvăm în DB NUMAI dacă s-a modificat ceva
            if rules_modified:
                db_save_auto_rules(rules)

        except Exception as e:
            logger.warning("Automation engine error: %s", e)

        time.sleep(5)


@app.route("/api/auto/log")
def api_auto_log():
    """Returnează log-ul de automatizare server-side (ultimele 100 înregistrări)."""
    try:
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = sqlite3.Row
        c = conn.cursor()
        c.execute("CREATE TABLE IF NOT EXISTS auto_log (id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL NOT NULL, msg TEXT NOT NULL)")
        c.execute("SELECT ts, msg FROM auto_log ORDER BY id DESC LIMIT 100")
        rows = [{"ts": r["ts"], "msg": r["msg"]} for r in c.fetchall()]
        conn.close()
        return jsonify(rows)
    except Exception as e:
        return jsonify([])



# ─────────────────────────────────────────────────────────────
# MQTT – Publicare date + Home Assistant MQTT Discovery
# ─────────────────────────────────────────────────────────────
# Instalare: pip install paho-mqtt --break-system-packages
# ─────────────────────────────────────────────────────────────

MQTT_BROKER      = "192.168.1.166"
MQTT_PORT        = 1883
MQTT_USERNAME    = ""          # lasă gol dacă HA nu are user/pass
MQTT_PASSWORD    = ""
MQTT_CLIENT_ID   = "solardash_pi"
MQTT_DISCOVERY_PREFIX = "homeassistant"
MQTT_BASE_TOPIC  = "solardash"
MQTT_PUBLISH_INTERVAL = 10     # secunde între publicări

# Stare globală MQTT
mqtt_client      = None
mqtt_connected   = False
mqtt_error       = ""
_mqtt_lock       = threading.Lock()

# ── Definițiile senzorilor BMS pentru HA Discovery ──────────
BMS_SENSORS = [
    # (key_in_data, ha_name, unit, device_class, state_class, icon)
    ("soc",               "SOC Baterie",            "%",   "battery",     "measurement", None),
    ("pack_voltage",      "Tensiune Pack BMS",       "V",   "voltage",     "measurement", None),
    ("current",           "Curent BMS",              "A",   "current",     "measurement", None),
    ("power",             "Putere BMS",              "W",   "power",       "measurement", None),
    ("cell_min",          "Tensiune Celula MIN",     "V",   "voltage",     "measurement", "mdi:battery-minus"),
    ("cell_max",          "Tensiune Celula MAX",     "V",   "voltage",     "measurement", "mdi:battery-plus"),
    ("cell_avg",          "Tensiune Celula AVG",     "V",   "voltage",     "measurement", "mdi:battery"),
    ("cell_delta",        "Delta Celule",            "V",   "voltage",     "measurement", "mdi:delta"),
    ("temp1",             "Temperatura Celule 1",    "°C",  "temperature", "measurement", None),
    ("temp2",             "Temperatura Celule 2",    "°C",  "temperature", "measurement", None),
    ("temp_mos",          "Temperatura MOS",         "°C",  "temperature", "measurement", "mdi:thermometer"),
    ("temp_avg",          "Temperatura Medie BMS",   "°C",  "temperature", "measurement", None),
    ("capacity_remain",   "Capacitate Ramasa",       "Ah",  None,          "measurement", "mdi:battery-clock"),
    ("capacity_nominal",  "Capacitate Nominala",     "Ah",  None,          None,          "mdi:battery-unknown"),
    ("cycles",            "Cicluri Baterie",         None,  None,          "total_increasing", "mdi:battery-sync"),
    ("balancing",         "Balansare Activa",        None,  None,          "measurement", "mdi:compare-horizontal"),
    ("balance_current",   "Curent Balansare",        "A",   "current",     "measurement", "mdi:scale-balance"),
    ("charge_switch",     "Switch Incarcare BMS",    None,  None,          None,          "mdi:toggle-switch"),
    ("discharge_switch",  "Switch Descarcare BMS",   None,  None,          None,          "mdi:toggle-switch-off"),
    ("ovp",               "OVP (supratensiune)",     "V",   "voltage",     None,          "mdi:alert"),
    ("uvp",               "UVP (subtensiune)",       "V",   "voltage",     None,          "mdi:alert-outline"),
]

# ── Definițiile senzorilor INVERTOR pentru HA Discovery ──────
INV_SENSORS = [
    ("grid_voltage",              "Tensiune Retea",           "V",   "voltage",     "measurement", None),
    ("grid_freq",                 "Frecventa Retea",          "Hz",  "frequency",   "measurement", None),
    ("grid_power",                "Putere Trasa Retea",       "W",   "power",       "measurement", "mdi:transmission-tower-import"),
    ("grid_direction",            "Directie Retea A+/A-",     None,  None,          "measurement", "mdi:transmission-tower"),
    ("grid_net_power",            "Putere Neta Retea",        "W",   "power",       "measurement", "mdi:transmission-tower"),
    ("ac_out_voltage",            "Tensiune Iesire AC",       "V",   "voltage",     "measurement", None),
    ("ac_out_freq",               "Frecventa Iesire AC",      "Hz",  "frequency",   "measurement", None),
    ("ac_out_active_power",       "Putere Activa Iesire",     "W",   "power",       "measurement", None),
    ("ac_out_apparent_power",     "Putere Aparenta Iesire",   "VA",  "apparent_power", "measurement", None),
    ("load_power",                "Consum Sarcina",           "W",   "power",       "measurement", "mdi:home-lightning-bolt"),
    ("load_pct",                  "Sarcina Invertor",         "%",   None,          "measurement", "mdi:gauge"),
    ("battery_voltage",           "Tensiune Baterie INV",     "V",   "voltage",     "measurement", None),
    ("battery_current",           "Curent Incarcare INV",     "A",   "current",     "measurement", None),
    ("battery_discharge_current", "Curent Descarcare INV",    "A",   "current",     "measurement", None),
    ("battery_capacity",          "Capacitate Baterie INV",   "%",   "battery",     "measurement", None),
    ("bus_voltage",               "Tensiune Bus DC",          "V",   "voltage",     "measurement", None),
    ("inv_temp",                  "Temperatura Invertor",     "°C",  "temperature", "measurement", None),
    ("pv_voltage",                "Tensiune PV1 (MPPT1)",     "V",   "voltage",     "measurement", "mdi:solar-panel"),
    ("pv_current",                "Curent PV1 (MPPT1)",       "A",   "current",     "measurement", "mdi:solar-panel"),
    ("pv_power",                  "Putere PV1 (MPPT1)",       "W",   "power",       "measurement", "mdi:solar-panel"),
    ("pv2_voltage",               "Tensiune PV2 (MPPT2)",     "V",   "voltage",     "measurement", "mdi:solar-panel-large"),
    ("pv2_current",               "Curent PV2 (MPPT2)",       "A",   "current",     "measurement", "mdi:solar-panel-large"),
    ("pv2_power",                 "Putere PV2 (MPPT2)",       "W",   "power",       "measurement", "mdi:solar-panel-large"),
    ("pv_power_total",            "Putere PV Totala",         "W",   "power",       "measurement", "mdi:solar-power"),
    ("battery_voltage_scc",       "Tensiune Baterie SCC",     "V",   "voltage",     "measurement", None),
    ("mode",                      "Mod Invertor (numeric)",   None,  None,          "measurement", "mdi:information"),
    ("mode_str",                  "Mod Invertor",             None,  "enum",        None,          "mdi:information-outline"),
    ("charging",                  "Incarcare Activa",         None,  None,          None,          "mdi:battery-charging"),
    ("charging_scc",              "Incarcare SCC",            None,  None,          None,          "mdi:solar-power"),
    ("charging_ac",               "Incarcare AC",             None,  None,          None,          "mdi:power-plug"),
]

# ── Dispozitive HA (pentru grouping în UI) ───────────────────
HA_DEVICE_BMS = {
    "identifiers": ["solardash_jk_bms"],
    "name": "JK BMS 300A",
    "model": "JK BMS 300A",
    "manufacturer": "JK Battery",
    "via_device": "solardash_pi",
}

HA_DEVICE_INV = {
    "identifiers": ["solardash_sumry_inv"],
    "name": "SUMRY NXP Invertor",
    "model": "SUMRY NXP Dual MPPT",
    "manufacturer": "SUMRY",
    "via_device": "solardash_pi",
}

HA_DEVICE_BRIDGE = {
    "identifiers": ["solardash_pi"],
    "name": "SolarDash Pi",
    "model": "SolarDash v2",
    "manufacturer": "Custom",
    "sw_version": "2.0",
}


def mqtt_build_discovery_sensor(unique_id, name, state_topic, value_template,
                                 unit, device_class, state_class, icon, device,
                                 availability_topic):
    """Construiește payload-ul de discovery pentru un senzor HA."""
    payload = {
        "unique_id":         unique_id,
        "name":              name,
        "state_topic":       state_topic,
        "value_template":    value_template,
        "availability_topic": availability_topic,
        "payload_available": "online",
        "payload_not_available": "offline",
        "device":            device,
    }
    if unit:
        payload["unit_of_measurement"] = unit
    if device_class and device_class != "enum":
        payload["device_class"] = device_class
    if device_class == "enum":
        # mode_str are valori fixe
        payload["device_class"] = "enum"
        payload["options"] = ["Power On", "Standby", "Line (Rețea)", "Battery (Baterie)", "Fault", "Power Saving"]
    if state_class:
        payload["state_class"] = state_class
    if icon:
        payload["icon"] = icon
    return payload


def mqtt_build_discovery_switch(unique_id, name, state_topic, value_template,
                                 command_topic, payload_on, payload_off,
                                 icon, device, availability_topic):
    """Construiește payload-ul de discovery pentru un switch HA."""
    return {
        "unique_id":          unique_id,
        "name":               name,
        "state_topic":        state_topic,
        "value_template":     value_template,
        "command_topic":      command_topic,
        "payload_on":         payload_on,
        "payload_off":        payload_off,
        "state_on":           True,
        "state_off":          False,
        "availability_topic": availability_topic,
        "payload_available":  "online",
        "payload_not_available": "offline",
        "icon":               icon,
        "device":             device,
    }


def mqtt_build_discovery_select(unique_id, name, state_topic, value_template,
                                 command_topic, options, icon, device, availability_topic):
    """Construiește payload-ul de discovery pentru un select HA (ex. prioritate invertor)."""
    return {
        "unique_id":          unique_id,
        "name":               name,
        "state_topic":        state_topic,
        "value_template":     value_template,
        "command_topic":      command_topic,
        "options":            options,
        "availability_topic": availability_topic,
        "payload_available":  "online",
        "payload_not_available": "offline",
        "icon":               icon,
        "device":             device,
    }


def mqtt_build_discovery_button(unique_id, name, command_topic, payload,
                                 icon, device, availability_topic):
    """Construiește payload-ul de discovery pentru un button HA."""
    return {
        "unique_id":          unique_id,
        "name":               name,
        "command_topic":      command_topic,
        "payload_press":      payload,
        "availability_topic": availability_topic,
        "payload_available":  "online",
        "payload_not_available": "offline",
        "icon":               icon,
        "device":             device,
    }


def mqtt_publish_discovery(client):
    """
    Publică toate mesajele de discovery MQTT pentru HA.
    Apelat o singură dată la conectare (sau la reconectare).
    """
    avail_topic = f"{MQTT_BASE_TOPIC}/availability"

    # ── 1. Senzori BMS ────────────────────────────────────────
    bms_state_topic = f"{MQTT_BASE_TOPIC}/bms/state"
    for key, ha_name, unit, dev_class, state_class, icon in BMS_SENSORS:
        uid = f"solardash_bms_{key}"
        disc_topic = f"{MQTT_DISCOVERY_PREFIX}/sensor/{uid}/config"
        payload = mqtt_build_discovery_sensor(
            unique_id      = uid,
            name           = ha_name,
            state_topic    = bms_state_topic,
            value_template = f"{{{{ value_json.{key} }}}}",
            unit           = unit,
            device_class   = dev_class,
            state_class    = state_class,
            icon           = icon,
            device         = HA_DEVICE_BMS,
            availability_topic = avail_topic,
        )
        client.publish(disc_topic, json.dumps(payload, ensure_ascii=False), retain=True)

    # Senzor special: alarme BMS (ca text)
    uid = "solardash_bms_alarms"
    disc_topic = f"{MQTT_DISCOVERY_PREFIX}/sensor/{uid}/config"
    payload = {
        "unique_id":          uid,
        "name":               "Alarme BMS",
        "state_topic":        bms_state_topic,
        "value_template":     "{{ value_json.alarms | join(', ') if value_json.alarms else 'Nicio alarma' }}",
        "availability_topic": avail_topic,
        "payload_available":  "online",
        "payload_not_available": "offline",
        "icon":               "mdi:alert-circle",
        "device":             HA_DEVICE_BMS,
    }
    client.publish(disc_topic, json.dumps(payload, ensure_ascii=False), retain=True)

    # Senzor tensiuni celule individuale (C01..C16)
    for i in range(1, 17):
        uid = f"solardash_bms_cell_{i:02d}"
        disc_topic = f"{MQTT_DISCOVERY_PREFIX}/sensor/{uid}/config"
        payload = mqtt_build_discovery_sensor(
            unique_id      = uid,
            name           = f"Tensiune Celula C{i:02d}",
            state_topic    = bms_state_topic,
            value_template = f"{{{{ value_json.cells[{i-1}] if value_json.cells and value_json.cells | length >= {i} else 'unavailable' }}}}",
            unit           = "V",
            device_class   = "voltage",
            state_class    = "measurement",
            icon           = "mdi:battery-outline",
            device         = HA_DEVICE_BMS,
            availability_topic = avail_topic,
        )
        client.publish(disc_topic, json.dumps(payload, ensure_ascii=False), retain=True)

    # ── 2. Switchuri BMS (charge/discharge/balance) ───────────
    bms_cmd_topic = f"{MQTT_BASE_TOPIC}/bms/cmd"
    for tag, sw_name, icon_sw in [
        ("DA", "Switch Incarcare BMS",  "mdi:battery-charging"),
        ("DB", "Switch Descarcare BMS", "mdi:battery-arrow-down"),
        ("DC", "Switch Balansare BMS",  "mdi:compare-horizontal"),
    ]:
        key_map = {"DA": "charge_switch", "DB": "discharge_switch", "DC": "balance_switch"}
        key = key_map[tag]
        uid = f"solardash_bms_sw_{tag.lower()}"
        disc_topic = f"{MQTT_DISCOVERY_PREFIX}/switch/{uid}/config"
        payload = mqtt_build_discovery_switch(
            unique_id      = uid,
            name           = sw_name,
            state_topic    = bms_state_topic,
            value_template = f"{{{{ value_json.{key} }}}}",
            command_topic  = f"{bms_cmd_topic}/{tag}",
            payload_on     = "1",
            payload_off    = "0",
            icon           = icon_sw,
            device         = HA_DEVICE_BMS,
            availability_topic = avail_topic,
        )
        client.publish(disc_topic, json.dumps(payload, ensure_ascii=False), retain=True)

    # ── 3. Senzori INVERTOR ────────────────────────────────────
    inv_state_topic = f"{MQTT_BASE_TOPIC}/inverter/state"
    for key, ha_name, unit, dev_class, state_class, icon in INV_SENSORS:
        uid = f"solardash_inv_{key}"
        disc_topic = f"{MQTT_DISCOVERY_PREFIX}/sensor/{uid}/config"
        payload = mqtt_build_discovery_sensor(
            unique_id      = uid,
            name           = ha_name,
            state_topic    = inv_state_topic,
            value_template = f"{{{{ value_json.{key} }}}}",
            unit           = unit,
            device_class   = dev_class,
            state_class    = state_class,
            icon           = icon,
            device         = HA_DEVICE_INV,
            availability_topic = avail_topic,
        )
        client.publish(disc_topic, json.dumps(payload, ensure_ascii=False), retain=True)

    # Senzor: avertizări invertor (text)
    uid = "solardash_inv_warnings"
    disc_topic = f"{MQTT_DISCOVERY_PREFIX}/sensor/{uid}/config"
    payload = {
        "unique_id":          uid,
        "name":               "Avertizari Invertor",
        "state_topic":        inv_state_topic,
        "value_template":     "{{ value_json.warnings | join(', ') if value_json.warnings else 'Nicio avertizare' }}",
        "availability_topic": avail_topic,
        "payload_available":  "online",
        "payload_not_available": "offline",
        "icon":               "mdi:alert",
        "device":             HA_DEVICE_INV,
    }
    client.publish(disc_topic, json.dumps(payload, ensure_ascii=False), retain=True)

    # ── 4. Select: Prioritate invertor ────────────────────────
    inv_cmd_topic = f"{MQTT_BASE_TOPIC}/inverter/cmd"
    uid = "solardash_inv_priority"
    disc_topic = f"{MQTT_DISCOVERY_PREFIX}/select/{uid}/config"
    payload = mqtt_build_discovery_select(
        unique_id      = uid,
        name           = "Prioritate Invertor",
        state_topic    = inv_state_topic,
        value_template = "{{ value_json.priority_str }}",
        command_topic  = f"{inv_cmd_topic}/priority",
        options        = ["Utility First", "Solar First", "SBU"],
        icon           = "mdi:priority-high",
        device         = HA_DEVICE_INV,
        availability_topic = avail_topic,
    )
    client.publish(disc_topic, json.dumps(payload, ensure_ascii=False), retain=True)

    # ── 4b. Select: Prioritate încărcare baterie ───────────────
    uid = "solardash_inv_charge_priority"
    disc_topic = f"{MQTT_DISCOVERY_PREFIX}/select/{uid}/config"
    payload = mqtt_build_discovery_select(
        unique_id      = uid,
        name           = "Prioritate Incarcare Baterie",
        state_topic    = inv_state_topic,
        value_template = "{{ value_json.charge_priority_str }}",
        command_topic  = f"{inv_cmd_topic}/charge_priority",
        options        = ["Solar", "Solar + Retea", "Retea"],
        icon           = "mdi:battery-charging-outline",
        device         = HA_DEVICE_INV,
        availability_topic = avail_topic,
    )
    client.publish(disc_topic, json.dumps(payload, ensure_ascii=False), retain=True)

    # ── 5. Butoane comenzi invertor ───────────────────────────
    inv_buttons = [
        ("pop00",  "Utility First (activare)",  f"{inv_cmd_topic}/raw", "POP00",  "mdi:transmission-tower"),
        ("pop01",  "Solar First (activare)",     f"{inv_cmd_topic}/raw", "POP01",  "mdi:solar-power"),
        ("pop02",  "SBU (activare)",             f"{inv_cmd_topic}/raw", "POP02",  "mdi:battery-charging-outline"),
        ("pcp02",  "Incarcare Baterie: Solar (activare)",        f"{inv_cmd_topic}/raw", "PCP02",  "mdi:solar-power"),
        ("pcp01",  "Incarcare Baterie: Solar + Retea (activare)", f"{inv_cmd_topic}/raw", "PCP01",  "mdi:battery-charging-outline"),
        ("pcp00",  "Incarcare Baterie: Retea (activare)",        f"{inv_cmd_topic}/raw", "PCP00",  "mdi:transmission-tower"),
    ]
    for btn_id, btn_name, cmd_topic, btn_payload, btn_icon in inv_buttons:
        uid = f"solardash_inv_btn_{btn_id}"
        disc_topic = f"{MQTT_DISCOVERY_PREFIX}/button/{uid}/config"
        payload = mqtt_build_discovery_button(
            unique_id      = uid,
            name           = btn_name,
            command_topic  = cmd_topic,
            payload        = btn_payload,
            icon           = btn_icon,
            device         = HA_DEVICE_INV,
            availability_topic = avail_topic,
        )
        client.publish(disc_topic, json.dumps(payload, ensure_ascii=False), retain=True)

    # ── 6. Numere (Number entities): curenti + tensiuni ───────
    inv_numbers = [
        # (uid_suffix, name, cmd_topic, min, max, step, unit, icon, mode)
        ("chg_ac_current",   "Curent Incarcare AC Max",       f"{inv_cmd_topic}/set_ac_chg_current",  2,  60, 1, "A", "mdi:current-ac",    "box"),
        ("chg_tot_current",  "Curent Incarcare Totala Max",   f"{inv_cmd_topic}/set_tot_chg_current", 10,120, 1, "A", "mdi:current-dc",    "box"),
        ("back_to_grid_v",   "Tensiune Back-to-Grid",         f"{inv_cmd_topic}/set_pbcv",           40, 58, 0.1,"V", "mdi:transmission-tower", "box"),
        ("cutoff_v",         "Tensiune Cut-off Baterie",      f"{inv_cmd_topic}/set_psdv",           40, 52, 0.1,"V", "mdi:battery-alert", "box"),
        ("float_v",          "Tensiune Float Baterie",        f"{inv_cmd_topic}/set_float_v",        48, 58, 0.1,"V", "mdi:battery-heart", "box"),
    ]
    for n_id, n_name, n_cmd, n_min, n_max, n_step, n_unit, n_icon, n_mode in inv_numbers:
        uid = f"solardash_inv_{n_id}"
        disc_topic = f"{MQTT_DISCOVERY_PREFIX}/number/{uid}/config"
        payload = {
            "unique_id":          uid,
            "name":               n_name,
            "command_topic":      n_cmd,
            "min":                n_min,
            "max":                n_max,
            "step":               n_step,
            "unit_of_measurement": n_unit,
            "mode":               n_mode,
            "icon":               n_icon,
            "availability_topic": avail_topic,
            "payload_available":  "online",
            "payload_not_available": "offline",
            "device":             HA_DEVICE_INV,
        }
        client.publish(disc_topic, json.dumps(payload, ensure_ascii=False), retain=True)

    # ── 7. Senzori stare conexiune (binary_sensor) ────────────
    for dev_id, dev_name, dev_obj in [
        ("bms",      "JK BMS Conectat",      HA_DEVICE_BMS),
        ("inverter", "Invertor Conectat",     HA_DEVICE_INV),
    ]:
        uid = f"solardash_{dev_id}_connected"
        disc_topic = f"{MQTT_DISCOVERY_PREFIX}/binary_sensor/{uid}/config"
        payload = {
            "unique_id":          uid,
            "name":               dev_name,
            "state_topic":        f"{MQTT_BASE_TOPIC}/status",
            "value_template":     f"{{{{ 'ON' if value_json.{dev_id}_connected else 'OFF' }}}}",
            "device_class":       "connectivity",
            "availability_topic": avail_topic,
            "payload_available":  "online",
            "payload_not_available": "offline",
            "device":             dev_obj,
        }
        client.publish(disc_topic, json.dumps(payload, ensure_ascii=False), retain=True)

    logger.info("MQTT: Discovery publicat pentru %d senzori BMS + %d senzori INV + switchuri + comenzi",
                len(BMS_SENSORS) + 16 + 1, len(INV_SENSORS) + 1)


def mqtt_on_connect(client, userdata, flags, rc):
    global mqtt_connected, mqtt_error
    if rc == 0:
        mqtt_connected = True
        mqtt_error = ""
        logger.info("MQTT: Conectat la broker %s:%d", MQTT_BROKER, MQTT_PORT)
        avail_topic = f"{MQTT_BASE_TOPIC}/availability"
        client.publish(avail_topic, "online", retain=True)
        # Subscribe la comenzi
        client.subscribe(f"{MQTT_BASE_TOPIC}/bms/cmd/#")
        client.subscribe(f"{MQTT_BASE_TOPIC}/inverter/cmd/#")
        # Publică discovery după conectare
        mqtt_publish_discovery(client)
    else:
        rc_msgs = {
            1: "Protocol nesuportat", 2: "Client ID invalid",
            3: "Server indisponibil", 4: "User/pass greșit",
            5: "Neautorizat",
        }
        mqtt_connected = False
        mqtt_error = rc_msgs.get(rc, f"Eroare rc={rc}")
        logger.error("MQTT: Conectare eșuată — %s", mqtt_error)


def mqtt_on_disconnect(client, userdata, rc):
    global mqtt_connected
    mqtt_connected = False
    if rc != 0:
        logger.warning("MQTT: Deconectat neașteptat (rc=%d), reconectare automată...", rc)


def mqtt_on_message(client, userdata, msg):
    """
    Procesează comenzile primite de la HA prin MQTT.
    Topic-uri ascultate:
      solardash/bms/cmd/DA  → 1 / 0  (charge switch)
      solardash/bms/cmd/DB  → 1 / 0  (discharge switch)
      solardash/bms/cmd/DC  → 1 / 0  (balance switch)
      solardash/inverter/cmd/priority  → "Utility First" / "Solar First" / "SBU"
      solardash/inverter/cmd/charge_priority → "Solar" / "Solar + Retea" / "Retea"
      solardash/inverter/cmd/raw       → comanda directă ex. "POP01" / "PCP01"
      solardash/inverter/cmd/set_ac_chg_current  → număr A
      solardash/inverter/cmd/set_tot_chg_current → număr A
      solardash/inverter/cmd/set_pbcv            → număr V
      solardash/inverter/cmd/set_psdv            → număr V
      solardash/inverter/cmd/set_float_v         → număr V
    """
    topic   = msg.topic
    payload = msg.payload.decode("utf-8", errors="ignore").strip()
    logger.info("MQTT RX: %s → %r", topic, payload)

    try:
        # ── Comenzi BMS ───────────────────────────────────────
        if topic.startswith(f"{MQTT_BASE_TOPIC}/bms/cmd/"):
            tag = topic.split("/")[-1]  # DA / DB / DC
            val = int(payload) & 0xFF
            WRITABLE = {
                "DA": (0xAB, "Charge MOS"),
                "DB": (0xAC, "Discharge MOS"),
                "DC": (0x9D, "Balance"),
            }
            if tag not in WRITABLE:
                logger.warning("MQTT BMS: tag necunoscut %s", tag)
                return
            tag_byte, name = WRITABLE[tag]
            pw_frame  = _bms_build_write_frame(0x0A, BMS_PASSWORD.encode("ascii"))
            cmd_frame = _bms_build_write_frame(tag_byte, bytes([val]))
            with _bms_serial_lock:
                ser = serial.Serial(BMS_PORT, BMS_BAUDRATE, timeout=2,
                                    xonxoff=False, rtscts=False, dsrdtr=False)
                time.sleep(0.1)
                ser.reset_input_buffer()
                ser.write(pw_frame)
                time.sleep(0.25)
                ser.read(64)
                ser.write(cmd_frame)
                time.sleep(0.4)
                ser.read(64)
                ser.close()
            logger.info("MQTT BMS: %s (%s) = %d executat", tag, name, val)

        # ── Comenzi Invertor ─────────────────────────────────
        elif topic.startswith(f"{MQTT_BASE_TOPIC}/inverter/cmd/"):
            sub = topic.split("/")[-1]
            cmd = None

            if sub == "raw":
                # Comandă directă (ex. POP00)
                ALLOWED = ["POP", "PCP", "MNCHGC", "MUCHGC", "PBCV", "PSDV", "PCVV", "PBFT", "PPVOKC"]
                if any(payload.startswith(p) for p in ALLOWED):
                    cmd = payload
                else:
                    logger.warning("MQTT INV: comandă raw nepermisă: %s", payload)
                    return

            elif sub == "priority":
                # Select entity din HA
                mapping = {
                    "Utility First": "POP00",
                    "Solar First":   "POP01",
                    "SBU":           "POP02",
                }
                cmd = mapping.get(payload)
                if not cmd:
                    logger.warning("MQTT INV: prioritate necunoscută: %s", payload)
                    return

            elif sub == "charge_priority":
                # Select entity din HA — prioritate încărcare baterie
                mapping = {
                    "Solar":         "PCP02",
                    "Solar + Retea": "PCP01",
                    "Retea":         "PCP00",
                }
                cmd = mapping.get(payload)
                if not cmd:
                    logger.warning("MQTT INV: prioritate încărcare baterie necunoscută: %s", payload)
                    return

            elif sub == "set_ac_chg_current":
                val = str(int(float(payload))).zfill(2)
                cmd = f"MUCHGC0{val}"

            elif sub == "set_tot_chg_current":
                val = str(int(float(payload))).zfill(3)
                cmd = f"MNCHGC{val}"

            elif sub == "set_pbcv":
                cmd = f"PBCV{float(payload):.1f}"

            elif sub == "set_psdv":
                cmd = f"PSDV{float(payload):.1f}"

            elif sub == "set_float_v":
                cmd = f"PCVV{float(payload):.1f}"

            else:
                logger.warning("MQTT INV: sub-topic necunoscut: %s", sub)
                return

            if cmd:
                res = _inv_send_cmd(cmd, timeout=10.0)
                ok = res.get("ok", False)
                logger.info("MQTT INV: cmd=%s → %s", cmd, "ACK" if ok else res.get("response","")[:40])

    except Exception as e:
        logger.error("MQTT on_message error: %s — topic=%s payload=%r", e, topic, payload)


def mqtt_thread():
    """
    Thread MQTT: conectare, menținere conexiune, publicare date periodică.
    Folosește reconectare automată cu back-off exponential.
    """
    global mqtt_client, mqtt_connected, mqtt_error

    try:
        import paho.mqtt.client as mqtt_lib
    except ImportError:
        logger.error("MQTT: paho-mqtt nu este instalat! Rulați: pip install paho-mqtt --break-system-packages")
        mqtt_error = "paho-mqtt not installed"
        return

    client = mqtt_lib.Client(client_id=MQTT_CLIENT_ID, clean_session=True)
    client.on_connect    = mqtt_on_connect
    client.on_disconnect = mqtt_on_disconnect
    client.on_message    = mqtt_on_message

    if MQTT_USERNAME:
        client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)

    # LWT (Last Will Testament) — marcat offline dacă Pi-ul dispare
    avail_topic = f"{MQTT_BASE_TOPIC}/availability"
    client.will_set(avail_topic, "offline", retain=True)

    with _mqtt_lock:
        mqtt_client = client

    backoff = 5
    while True:
        if not mqtt_connected:
            try:
                logger.info("MQTT: Conectare la %s:%d ...", MQTT_BROKER, MQTT_PORT)
                client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
                client.loop_start()
                backoff = 5   # reset back-off la succes
            except Exception as e:
                mqtt_error = str(e)
                logger.warning("MQTT: Conectare eșuată (%s), retry în %ds", e, backoff)
                time.sleep(backoff)
                backoff = min(backoff * 2, 120)   # max 2 minute între retries
                continue

        # ── Publicare periodică date ──────────────────────────
        time.sleep(MQTT_PUBLISH_INTERVAL)

        if not mqtt_connected:
            continue

        try:
            with _lock:
                cur_bms = dict(bms_data)
                cur_inv = dict(inverter_data)
                b_conn  = bms_connected
                i_conn  = inverter_connected

            # Publică starea BMS
            if cur_bms:
                # Pregătim payload compact (fără câmpuri redundante mari)
                bms_pub = {k: cur_bms.get(k) for k, *_ in BMS_SENSORS}
                bms_pub["cells"]    = cur_bms.get("cells", [])
                bms_pub["alarms"]   = cur_bms.get("alarms", [])
                bms_pub["timestamp"] = cur_bms.get("timestamp", "")
                client.publish(
                    f"{MQTT_BASE_TOPIC}/bms/state",
                    json.dumps(bms_pub, ensure_ascii=False),
                    retain=False
                )

            # Publică starea Invertor
            if cur_inv:
                # Calculam priority_str din mode_raw
                mode_raw = cur_inv.get("mode_raw", "")
                # Mapăm modul curent la prioritate (aproximat)
                # Cel mai bun indicator este mode_str
                # Priority_str o setăm din istoricul comenzilor sau din mode
                inv_pub = {k: cur_inv.get(k) for k, *_ in INV_SENSORS}
                # Adăugăm priority_str pentru select entity
                mode = cur_inv.get("mode", -1)
                if mode == 2:   # Line = Utility First sau Solar First
                    priority = cur_inv.get("_priority_str", "Solar First")
                elif mode == 3: # Battery
                    priority = "SBU"
                else:
                    priority = cur_inv.get("_priority_str", "Solar First")
                inv_pub["priority_str"] = priority
                inv_pub["charge_priority_str"] = cur_inv.get("_charge_priority_str", "Solar")
                inv_pub["warnings"]     = cur_inv.get("warnings", [])
                inv_pub["timestamp"]    = cur_inv.get("timestamp", "")
                client.publish(
                    f"{MQTT_BASE_TOPIC}/inverter/state",
                    json.dumps(inv_pub, ensure_ascii=False),
                    retain=False
                )

            # Publică status general
            status_pub = {
                "bms_connected":      b_conn,
                "inverter_connected": i_conn,
                "server_time":        datetime.now().isoformat(),
            }
            client.publish(
                f"{MQTT_BASE_TOPIC}/status",
                json.dumps(status_pub, ensure_ascii=False),
                retain=False
            )

        except Exception as e:
            logger.warning("MQTT publish error: %s", e)


@app.route("/api/mqtt/status")
def api_mqtt_status():
    """Returnează starea conexiunii MQTT."""
    return jsonify({
        "connected": mqtt_connected,
        "broker":    MQTT_BROKER,
        "port":      MQTT_PORT,
        "error":     mqtt_error,
        "topic":     MQTT_BASE_TOPIC,
    })



# ─────────────────────────────────────────────────────────────
# Pornire
# ─────────────────────────────────────────────────────────────
if __name__ == "__main__":
    init_db()

    import sys
    demo_mode = "--demo" in sys.argv

    if demo_mode:
        logger.info("=== DEMO MODE – date simulate ===")
        threading.Thread(target=demo_bms_thread,      daemon=True, name="BMS-Demo").start()
        threading.Thread(target=demo_inverter_thread, daemon=True, name="INV-Demo").start()
    else:
        threading.Thread(target=bms_poll_thread,      daemon=True, name="BMS-Poll").start()
        threading.Thread(target=inverter_poll_thread, daemon=True, name="INV-Poll").start()

    # Thread BMS Bluetooth LE — inactiv (doar ascultă coada) până la un /connect din API
    threading.Thread(target=bms_ble_thread, daemon=True, name="BMS-BLE").start()

    # Motor automatizare SERVER-SIDE — funcționează fără browser
    threading.Thread(target=automation_engine_thread, daemon=True, name="AutoEngine").start()

    # Acumulator energie zilnică (injecție / import / PV)
    threading.Thread(target=energy_accumulator_thread, daemon=True, name="EnergyAcc").start()

    # Thread MQTT — publicare date + HA Discovery
    threading.Thread(target=mqtt_thread, daemon=True, name="MQTT").start()

    # WiFi provisioning — creează profilul AP "solardash" și îl pornește
    # dacă interfața nu e deja conectată la o rețea (rulează într-un thread
    # separat ca să nu întârzie pornirea serverului Flask cu apeluri nmcli)
    threading.Thread(target=wifi_startup_init, daemon=True, name="WiFi-Init").start()

    logger.info("SolarDash v2 pornit pe http://0.0.0.0:5000")
    logger.info("BMS:      %s @ %d baud (JK RS485)", BMS_PORT, BMS_BAUDRATE)
    logger.info("Invertor: %s @ %d baud (SUMRY RS232)", INVERTER_PORT, INVERTER_BAUDRATE)
    logger.info("MQTT:     %s:%d (topic: %s)", MQTT_BROKER, MQTT_PORT, MQTT_BASE_TOPIC)
    if demo_mode:
        logger.info("Mod demo activ. Rulează fără --demo pentru hardware real.")
    app.run(host="0.0.0.0", port=5000, debug=False, threaded=True)
