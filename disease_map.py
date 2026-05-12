#!/usr/bin/env python3
"""
disease_map.py — Карта болезней виноградника (LoRa NodeB → браузер)

Протокол приёма (от NodeA / zone_robot.py):
  Compact 'C' packet (без framing):
    from_id(1)+to_id(1)+'C'(1)+base64(seq_u16+n_u8+[lat_f32+lon_f32+alt_f32]×n)
    → позиция робота в WGS84
  Framed AA55+CRC16:
    FIELD:{lat0:.6f},{lon0:.6f},{width_m:.1f},{height_m:.1f},{rows}  — конфиг поля
    CLEAR                                  — сброс зон
    ZONE:{seq},{lat1},{lon1},{lat2},{lon2},{status}[,{disease}]       — зона болезни
    → NodeB отвечает: FROM:NodeB|TO:NodeA|ACK:{seq}  (AA55+CRC16)

Запуск:
  python3 disease_map.py --demo
  python3 disease_map.py --port /dev/ttyUSB1 --name NodeB [--lat0 48.856 --lon0 2.352]
"""

import argparse, base64, json, math, os, queue, random, re, struct, sys, threading, time
import webbrowser, socketserver
from datetime import datetime
from http.server import BaseHTTPRequestHandler, HTTPServer

# ── Константы ──────────────────────────────────────────────────────────────────
DEFAULT_ROWS   = 55
DEFAULT_COLS   = 20
DEFAULT_SERIAL = "/dev/ttyUSB0"
DEFAULT_BAUD   = 115200
WEB_HOST       = "127.0.0.1"
WEB_PORT       = 8080
START_MARKER   = b"\xAA\x55"
INTER_PKT_GAP  = 0.005
RECEIVE_TIMEOUT = 0.05
RF_MS_PER_BYTE = 3

DEMO_DISEASES = ["powdery_mildew","rust","leaf_spot","blight",
                 "anthracnose","mosaic_virus","downy_mildew"]

# ── Глобальное состояние ───────────────────────────────────────────────────────
_lock             = threading.Lock()
_zones: list      = []
_zone_id_counter  = 0
_nodes: dict      = {}
_robot: dict      = {"x":-1.0,"y":-1.0,"lat":None,"lon":None,"dir":1}
_log:   list      = []
_boundary: list   = []   # [[lat, lon], ...]
_client_qs        = []
_client_lock      = threading.Lock()

ROWS      = DEFAULT_ROWS
COLS      = DEFAULT_COLS
FIELD_W_M = 350.0
FIELD_H_M = 450.0
ROW_RATIO = 1.0
LAT0: float | None = None
LON0: float | None = None
BEARING   = 337.0  # degrees clockwise from North; 337 = NNW rows (Абрау-Дюрсо)

_serial_port  = None   # serial.Serial для отправки ACK
_serial_baud  = DEFAULT_BAUD
_serial_name  = "NodeB"

_CONFIG_FILE  = os.path.join(os.path.dirname(os.path.abspath(__file__)), "vineyard_config.json")


# ── Персистентный конфиг ────────────────────────────────────────────────────────
def _save_config():
    """Сохраняет текущие параметры поля в JSON-файл."""
    data = {"lat0": LAT0, "lon0": LON0,
            "field_w_m": FIELD_W_M, "field_h_m": FIELD_H_M,
            "rows": ROWS, "bearing": BEARING,
            "boundary": list(_boundary)}
    try:
        with open(_CONFIG_FILE, "w") as f:
            json.dump(data, f, indent=2)
    except Exception as e:
        print(f"[map] Ошибка сохранения конфига: {e}")

def _load_config():
    """Загружает конфиг из JSON-файла, если он существует."""
    global LAT0, LON0, FIELD_W_M, FIELD_H_M, ROWS, BEARING, _boundary
    if not os.path.exists(_CONFIG_FILE):
        return
    try:
        with open(_CONFIG_FILE) as f:
            d = json.load(f)
        if d.get("lat0")      is not None: LAT0      = float(d["lat0"])
        if d.get("lon0")      is not None: LON0      = float(d["lon0"])
        if d.get("field_w_m") is not None: FIELD_W_M = float(d["field_w_m"])
        if d.get("field_h_m") is not None: FIELD_H_M = float(d["field_h_m"])
        if d.get("rows")      is not None: ROWS      = int(d["rows"])
        if d.get("bearing")   is not None: BEARING   = float(d["bearing"])
        if d.get("boundary"):
            _boundary.clear()
            _boundary.extend([float(p[0]), float(p[1])] for p in d["boundary"])
        print(f"[map] Конфиг загружен: ({LAT0:.5f}°N, {LON0:.5f}°E)"
              f"  {FIELD_W_M}×{FIELD_H_M}м  {ROWS}р  {BEARING}°"
              f"  граница: {len(_boundary)} точек")
    except Exception as e:
        print(f"[map] Ошибка загрузки конфига: {e}")


# ── SSE ────────────────────────────────────────────────────────────────────────
def _broadcast(event, data):
    msg = f"event: {event}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"
    with _client_lock:
        dead = [q for q in _client_qs if not _try_put(q, msg)]
        for q in dead: _client_qs.remove(q)

def _try_put(q, msg):
    try: q.put_nowait(msg); return True
    except queue.Full: return False

def _get_stats():
    c = {"ok":0,"sick":0,"warn":0}
    with _lock:
        for z in _zones:
            s = z.get("status","ok"); c[s] = c.get(s,0)+1
    return c


# ── Координаты ─────────────────────────────────────────────────────────────────
def wgs84_to_local(lat: float, lon: float) -> tuple:
    """WGS84 → локальные метры в системе поля (с учётом BEARING)."""
    if LAT0 is None or LON0 is None:
        return 0.0, 0.0
    north = (lat - LAT0) * 111320.0
    east  = (lon - LON0) * math.cos(math.radians(LAT0)) * 111320.0
    b  = math.radians(BEARING)
    xm = -north * math.sin(b) + east * math.cos(b)
    ym =  north * math.cos(b) + east * math.sin(b)
    return xm, ym


# ── Зоны ───────────────────────────────────────────────────────────────────────
def add_zone(x1:float, y1:float, x2:float, y2:float,
             status:str, disease:str="", node:str="?"):
    global _zone_id_counter
    ts = datetime.now().isoformat(timespec="seconds")
    with _lock:
        zid = _zone_id_counter; _zone_id_counter += 1
        entry = {"id":zid,
                 "x1":round(x1,2),"y1":round(y1,2),
                 "x2":round(x2,2),"y2":round(y2,2),
                 "status":status,"disease":disease,"node":node,"ts":ts}
        _zones.append(entry); del _zones[:-500]
        _log.insert(0, entry); del _log[50:]
        cnt = sum(1 for z in _zones if z.get("node")==node)
        _nodes[node] = {"name":node,"count":cnt,"last_ts":ts}
    _broadcast("zone",  entry)
    _broadcast("stats", _get_stats())
    _broadcast("nodes", dict(_nodes))
    print(f"[map] ZONE #{zid:3d}  ({x1:.1f},{y1:.1f})→({x2:.1f},{y2:.1f})"
          f"  {status:<4}  {disease or '—':20s}  [{node}]")

def update_bush(bush_id:int, status:str, disease:str="", node:str="?", dir_hint:int=1):
    col  = bush_id % COLS; row = bush_id // COLS
    row_w_m  = FIELD_W_M / (ROWS + (ROWS-1)/ROW_RATIO)
    path_w_m = row_w_m / ROW_RATIO
    x1_m = row * (row_w_m + path_w_m)
    x2_m = x1_m + row_w_m
    p    = (col + 0.5) / COLS
    y1_m = max(0.0,     (p - 0.5/COLS) * FIELD_H_M)
    y2_m = min(FIELD_H_M, (p + 0.5/COLS) * FIELD_H_M)
    add_zone(x1_m, y1_m, x2_m, y2_m, status, disease, node)
    with _lock: _robot["dir"] = dir_hint


# ── ACK → отправить по LoRa ────────────────────────────────────────────────────
def _crc16(data: bytes) -> int:
    crc = 0xFFFF
    for b in data:
        crc ^= b << 8
        for _ in range(8): crc = ((crc<<1)^0x1021) if (crc&0x8000) else (crc<<1); crc &= 0xFFFF
    return crc

def _send_ack(seq: int, dest: str):
    """Отправляет compact 'K' ACK обратно в NodeA (совместимо с lora_node.py)."""
    sp = _serial_port
    if sp is None: return
    from_id = _serial_name[-1].upper()
    to_id   = dest[-1].upper()
    b64 = base64.b64encode(struct.pack(">H", seq & 0xFFFF)).decode()
    pkt = f"{from_id}{to_id}K{b64}".encode()
    try:
        time.sleep(1.0)   # дать E32 время переключиться RX→TX
        sp.write(pkt); sp.flush()
        time.sleep(len(pkt) * RF_MS_PER_BYTE / 1000 + 0.05)
        print(f"[map] → ACK #{seq} → {dest}")
    except Exception as e:
        print(f"[map] ACK send error: {e}")


# ── Регулярные выражения ────────────────────────────────────────────────────────
# ZONE:{seq},{lat1},{lon1},{lat2},{lon2},{status}[,{disease}]
_ZONE_RE  = re.compile(
    r"ZONE:(\d+),([0-9.-]+),([0-9.-]+),([0-9.-]+),([0-9.-]+),(ok|sick|warn)(?:,([^\s|,]+))?", re.I)
# FIELD:{lat0},{lon0},{width_m},{height_m},{rows}[,{bearing}]
_FIELD_RE = re.compile(r"FIELD:([0-9.-]+),([0-9.-]+),([0-9.]+),([0-9.]+),(\d+)(?:,([0-9.-]+))?")
# Обратная совместимость
_BUSH_RE  = re.compile(r"BUSH:(\d+),(ok|sick|warn)(?:,([^\s|,]+))?", re.I)
_ROBOT_RE = re.compile(r"ROBOT:([0-9.-]+),([0-9.-]+),(-?1)")
_FROM_RE  = re.compile(r"FROM:(\w+)")


def parse_line(line:str, default_node:str="?") -> bool:
    node = (_FROM_RE.search(line) or type('',(),{'group':lambda s,i:default_node})()).group(1)

    if re.search(r"\bCLEAR\b", line):
        clear_zones(); return True

    # FIELD — конфигурация поля от NodeA
    mf = _FIELD_RE.search(line)
    if mf:
        global LAT0, LON0, FIELD_W_M, FIELD_H_M, ROWS, BEARING
        with _lock:
            LAT0, LON0 = float(mf.group(1)), float(mf.group(2))
            FIELD_W_M  = float(mf.group(3))
            FIELD_H_M  = float(mf.group(4))
            ROWS       = int(mf.group(5))
            if mf.group(6) is not None:
                BEARING = float(mf.group(6))
        cfg = {"lat0":LAT0,"lon0":LON0,"field_w_m":FIELD_W_M,
               "field_h_m":FIELD_H_M,"rows":ROWS,"bearing":BEARING}
        _broadcast("config", cfg)
        _save_config()
        print(f"[map] FIELD  origin=({LAT0:.5f}°N,{LON0:.5f}°E)"
              f"  {FIELD_W_M}×{FIELD_H_M}м  {ROWS} рядов")
        return True

    # ZONE с WGS84 углами и seq-номером
    mz = _ZONE_RE.search(line)
    if mz:
        seq    = int(mz.group(1))
        lat1,lon1 = float(mz.group(2)), float(mz.group(3))
        lat2,lon2 = float(mz.group(4)), float(mz.group(5))
        status = mz.group(6).lower()
        disease= mz.group(7) or ""
        x1,y1  = wgs84_to_local(lat1, lon1)
        x2,y2  = wgs84_to_local(lat2, lon2)
        x1,x2  = min(x1,x2), max(x1,x2)
        y1,y2  = min(y1,y2), max(y1,y2)
        add_zone(x1, y1, x2, y2, status, disease, node)
        fm = _FROM_RE.search(line)
        _send_ack(seq, fm.group(1) if fm else "NodeA")
        return True

    # ROBOT:<x>,<y>,<dir> (прямой ввод / stdin / legacy)
    mr = _ROBOT_RE.search(line)
    if mr:
        x, y  = float(mr.group(1)), float(mr.group(2))
        direction = int(mr.group(3))
        with _lock:
            _robot.update({"x":round(x,2),"y":round(y,2),"dir":direction})
        _broadcast("robot", dict(_robot))
        return True

    mb = _BUSH_RE.search(line)
    if mb:
        update_bush(int(mb.group(1)), mb.group(2).lower(), mb.group(3) or "", node)
        return True
    return False


# ── Serial ──────────────────────────────────────────────────────────────────────
def serial_reader(port, baud):
    global _serial_port, _serial_baud
    import serial
    while True:
        try:
            with serial.Serial(port, baud, timeout=RECEIVE_TIMEOUT) as ser:
                ser.setDTR(False)   # M0=Low → E32 normal operating mode
                ser.setRTS(False)   # M1=Low → E32 normal operating mode
                _serial_port = ser; _serial_baud = baud
                print(f"[map] Serial: {port} @ {baud}")
                buf = bytearray(); last_rx = time.monotonic()
                while True:
                    w = ser.in_waiting
                    if w: buf.extend(ser.read(w)); last_rx = time.monotonic()
                    elif buf and (time.monotonic()-last_rx) > INTER_PKT_GAP:
                        raw=bytes(buf); buf.clear()
                        _process_buffer(raw)
                    else: time.sleep(0.001)
        except Exception as e:
            _serial_port = None
            print(f"[map] Serial error: {e}"); time.sleep(3)
        finally:
            _serial_port = None

def _process_buffer(raw: bytes):
    """Scan buffer for AA55 frames; treat gaps between frames as compact packets."""
    pos = 0
    n   = len(raw)
    while pos < n:
        idx = raw.find(START_MARKER, pos)
        if idx < 0:
            tail = raw[pos:]
            if len(tail) >= 4: _parse_compact(tail)
            return
        if idx > pos:
            chunk = raw[pos:idx]
            if len(chunk) >= 4: _parse_compact(chunk)
        if n < idx + 6: return
        plen = struct.unpack(">H", raw[idx+2:idx+4])[0]
        end  = idx + 4 + plen + 2
        if n < end: return
        _parse_framed(raw[idx:end])
        pos = end

def _parse_framed(raw):
    if len(raw)<6: return
    plen = struct.unpack(">H",raw[2:4])[0]
    if len(raw)<4+plen+2: return
    p = raw[4:4+plen]
    if _crc16(p)!=struct.unpack(">H",raw[4+plen:4+plen+2])[0]:
        print("[map] CRC ошибка"); return
    try: parse_line(p.decode())
    except Exception as e: print(f"[map] parse error: {e}")

def _parse_compact(raw):
    """Компактный пакет (без AA55): from_id+to_id+type+base64."""
    if len(raw) < 4: return
    try:
        type_c = chr(raw[2])
        b64    = raw[3:].decode()
    except Exception: return

    if type_c == 'C':
        # WGS84 позиция робота
        try:
            data = base64.b64decode(b64 + "==")
            seq, n = struct.unpack_from(">HB", data, 0)
            if n < 1: return
            lat, lon, alt = struct.unpack_from(">fff", data, 3)
            x_m, y_m = wgs84_to_local(lat, lon)
            with _lock:
                _robot.update({"x":round(x_m,2),"y":round(y_m,2),
                               "lat":round(float(lat),6),"lon":round(float(lon),6),
                               "dir":_robot.get("dir",1)})
            _broadcast("robot", dict(_robot))
            print(f"[map] ROBOT  ({lat:.5f}°N, {lon:.5f}°E)"
                  f" → ({x_m:.1f}м, {y_m:.1f}м)")
        except Exception as e:
            print(f"[map] Compact 'C' error: {e}")

    elif type_c == 'T':
        # Текстовый payload (legacy lora_node)
        try: parse_line(raw[3:].decode("utf-8", errors="ignore"), f"Node{chr(raw[0])}")
        except Exception: pass

def stdin_reader():
    print("[map] stdin...")
    try:
        for line in sys.stdin: parse_line(line.strip())
    except KeyboardInterrupt: pass

def clear_zones():
    with _lock:
        _zones.clear(); _log.clear()
    _broadcast("clear", {})
    print("[map] --- новый круг, зоны сброшены ---")


def _poly_y_range(x: float, poly: list) -> tuple:
    """Min/max y пересечения вертикали x=const с полигоном поля, или (None,None)."""
    ys = []
    n = len(poly)
    for i in range(n):
        ax, ay = poly[i]
        bx, by = poly[(i + 1) % n]
        if abs(bx - ax) < 1e-9:
            continue
        if not (min(ax, bx) - 1e-6 <= x <= max(ax, bx) + 1e-6):
            continue
        t = (x - ax) / (bx - ax)
        ys.append(ay + t * (by - ay))
    if len(ys) < 2:
        return None, None
    return min(ys), max(ys)


# ── Demo ────────────────────────────────────────────────────────────────────────
def demo_mode(rows, cols):
    global LAT0, LON0
    if LAT0 is None: LAT0 = 44.698622
    if LON0 is None: LON0 = 37.603029
    print(f"[map] Demo mode: {rows} рядов, {FIELD_W_M}×{FIELD_H_M}м")
    _broadcast("config", {"lat0":LAT0,"lon0":LON0,
                           "field_w_m":FIELD_W_M,"field_h_m":FIELD_H_M,
                           "rows":rows,"bearing":BEARING})

    row_w_m  = FIELD_W_M / (rows + (rows-1)/ROW_RATIO)
    path_w_m = row_w_m / ROW_RATIO

    while True:
        clear_zones()

        # Конвертируем границу поля в локальные метры
        with _lock:
            bnd = list(_boundary)
        poly = [wgs84_to_local(p[0], p[1]) for p in bnd] if len(bnd) >= 3 else None

        # Шаг = 1/12 высоты полигона (≈12 шагов на ряд) или поля
        if poly:
            xs_all = [pt[0] for pt in poly]
            ys_all = [pt[1] for pt in poly]
            x_off  = min(xs_all)
            h_ref  = max(ys_all) - min(ys_all)
        else:
            x_off = 0.0
            h_ref = FIELD_H_M
        STEP_M = max(4.0, h_ref / 36)
        HALF_M = STEP_M * 1.5

        def rx1(r): return x_off + r * (row_w_m + path_w_m)
        def rx2(r): return rx1(r) + row_w_m
        def rcx(r): return rx1(r) + row_w_m + path_w_m * 0.5

        p      = 0
        prev_x = None
        prev_y = None

        while p < rows // 2:
            left      = p * 2
            right     = min(p * 2 + 1, rows - 1)
            direction = 1 if p % 2 == 0 else -1
            x_robot   = rcx(left)

            # Обрезаем ряд по контуру поля
            if poly:
                y_lo, y_hi = _poly_y_range(x_robot, poly)
                if y_lo is None:
                    p += 1; continue
                y_lo = max(0.0, y_lo)
                y_hi = min(FIELD_H_M, y_hi)
                if y_hi - y_lo < STEP_M:
                    p += 1; continue
            else:
                y_lo, y_hi = 0.0, FIELD_H_M

            y_start = y_lo if direction == 1 else y_hi

            # Разворот от конца предыдущего ряда к началу текущего
            if prev_x is not None:
                dist   = math.hypot(x_robot - prev_x, y_start - prev_y)
                n_turn = max(3, int(dist / STEP_M) + 1)
                for s in range(1, n_turn + 1):
                    t = s / n_turn
                    with _lock:
                        _robot.update({
                            "x": round(prev_x + (x_robot - prev_x) * t, 2),
                            "y": round(prev_y + (y_start  - prev_y) * t, 2),
                            "dir": direction,
                        })
                    _broadcast("robot", dict(_robot))
                    time.sleep(0.10)

            # Проход вдоль ряда
            y_m = y_start
            while (direction == 1 and y_m <= y_hi) or \
                  (direction == -1 and y_m >= y_lo):
                time.sleep(random.uniform(0.20, 0.45))
                with _lock:
                    _robot.update({"x": round(x_robot, 2),
                                   "y": round(y_m, 2), "dir": direction})
                _broadcast("robot", dict(_robot))

                if random.random() < 0.20:
                    y1_m = max(y_lo, y_m - HALF_M)
                    y2_m = min(y_hi, y_m + HALF_M)
                    r1, r2 = random.choice([
                        (left, left), (left, right), (right, right)
                    ])
                    status  = random.choice(["sick", "sick", "sick", "warn"])
                    disease = random.choice(DEMO_DISEASES) if status == "sick" else ""
                    add_zone(rx1(r1), y1_m, rx2(r2), y2_m, status, disease, "Demo")

                y_m += STEP_M * direction

            prev_x = x_robot
            prev_y = y_hi if direction == 1 else y_lo
            p += 1


# ── HTML ──────────────────────────────────────────────────────────────────────
_HTML = '<!DOCTYPE html>\n<html lang="ru">\n<head>\n<meta charset="UTF-8">\n<meta name="viewport" content="width=device-width,initial-scale=1.0,maximum-scale=1.0">\n<title>Vineyard Monitor</title>\n<link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css"/>\n<script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>\n<style>\n*{box-sizing:border-box;margin:0;padding:0}\n:root{\n  --blue:#1670BE;--blue-d:rgba(22,112,190,.12);--blue-b:rgba(22,112,190,.32);\n  --green:#2A8020;--green-d:rgba(42,128,32,.10);\n  --sick:#C12418;--sick-d:rgba(193,36,24,.13);--sick-b:rgba(193,36,24,.58);\n  --warn:#B06C0C;--warn-d:rgba(176,108,12,.12);--warn-b:rgba(176,108,12,.52);\n  --bg:#D5D0C4;--surf:#FAFAF7;--brd:#C4C0B4;\n  --t0:#18201A;--t1:#52645A;--t2:#8A9888;\n  --hh:48px;--sbw:224px\n}\nhtml,body{height:100%;overflow:hidden}\nbody{font-family:-apple-system,BlinkMacSystemFont,\'Segoe UI\',system-ui,sans-serif;\n  background:var(--bg);display:flex;flex-direction:column;color:var(--t0)}\nheader{height:var(--hh);background:var(--surf);border-bottom:1px solid var(--brd);\n  display:flex;align-items:center;padding:0 14px;gap:8px;flex-shrink:0;\n  box-shadow:0 1px 4px rgba(0,0,0,.06);z-index:1000}\n.logo{width:30px;height:30px;border-radius:7px;\n  background:linear-gradient(145deg,#2A6A10,#46A824);\n  display:flex;align-items:center;justify-content:center;font-size:.95rem;flex-shrink:0}\n.h-title{font-size:.84rem;font-weight:700;color:var(--t0);white-space:nowrap}\n.h-sub{font-size:.66rem;color:var(--t2);margin-top:1px}\n.h-sep{width:1px;height:22px;background:var(--brd);margin:0 2px;flex-shrink:0}\n.h-info{font-size:.70rem;color:var(--t1);white-space:nowrap}\n.h-right{display:flex;align-items:center;gap:6px;margin-left:auto}\n.pill{display:inline-flex;align-items:center;gap:4px;padding:2px 9px;\n  border-radius:20px;font-size:.67rem;font-weight:700;border:1px solid;white-space:nowrap}\n.p-sick{background:var(--sick-d);border-color:var(--sick-b);color:var(--sick)}\n.p-warn{background:var(--warn-d);border-color:var(--warn-b);color:var(--warn)}\n.p-ok{background:var(--green-d);border-color:rgba(42,128,32,.28);color:var(--green)}\n.p-rob{background:var(--blue-d);border-color:var(--blue-b);color:var(--blue)}\n.p-rob::before{content:\'\';width:5px;height:5px;border-radius:50%;background:var(--blue);\n  animation:pls 1.4s ease-in-out infinite}\n@keyframes pls{0%,100%{opacity:1;transform:scale(1)}50%{opacity:.2;transform:scale(.6)}}\n.zoom-grp{display:flex;align-items:center;gap:1px;background:#F0EDE8;\n  border:1px solid var(--brd);border-radius:5px;padding:1px}\n.z-btn{width:24px;height:24px;border:none;background:transparent;cursor:pointer;\n  color:var(--t1);font-size:.84rem;border-radius:3px;\n  display:flex;align-items:center;justify-content:center;transition:background .1s}\n.z-btn:hover{background:rgba(0,0,0,.09)}\n.z-val{font-size:.67rem;font-weight:700;color:var(--t1);min-width:38px;text-align:center}\n.cfg-btn{padding:4px 10px;border-radius:5px;border:1px solid var(--brd);\n  background:var(--surf);font-size:.70rem;cursor:pointer;color:var(--t1);\n  display:flex;align-items:center;gap:5px;transition:background .12s}\n.cfg-btn:hover{background:#EDEAE4;color:var(--t0)}\n.body{display:flex;flex:1;overflow:hidden;min-height:0}\n.sb{width:var(--sbw);background:var(--surf);border-right:1px solid var(--brd);\n  display:flex;flex-direction:column;flex-shrink:0;overflow:hidden;z-index:500}\n.sb-accent{height:2px;background:linear-gradient(90deg,var(--blue),var(--green));flex-shrink:0}\n.sec-lbl{padding:8px 14px 3px;font-size:.59rem;font-weight:700;color:var(--t2);\n  text-transform:uppercase;letter-spacing:.09em;\n  display:flex;align-items:center;justify-content:space-between}\n.cnt{background:rgba(0,0,0,.07);border-radius:8px;padding:1px 6px;font-size:.59rem;color:var(--t1)}\n.rob-card{margin:3px 10px 8px;padding:8px 10px;background:#F3F7F0;\n  border:1px solid var(--brd);border-radius:6px}\n.rob-card-h{font-size:.60rem;font-weight:700;color:var(--blue);text-transform:uppercase;\n  letter-spacing:.07em;margin-bottom:5px;display:flex;align-items:center;gap:5px}\n.rob-card-h::before{content:\'\';width:7px;height:7px;border-radius:50%;background:var(--blue);\n  animation:pls 1.4s ease-in-out infinite}\n.rob-row{display:flex;justify-content:space-between;align-items:baseline;\n  padding:2px 0;font-size:.70rem;color:var(--t1)}\n.rob-row b{color:var(--t0);font-weight:600}\n.node-item{padding:5px 14px 5px 16px;font-size:.71rem;border-bottom:1px solid #EEF0EC;\n  display:flex;align-items:center;gap:8px}\n.node-item:hover{background:#F2F5EF}\n.n-dot{width:7px;height:7px;border-radius:50%;background:#27AE60;flex-shrink:0}\n.n-name{flex:1;font-weight:600;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}\n.n-cnt2{font-size:.62rem;color:var(--t2)}\n.log-wrap{flex:1;overflow:hidden;display:flex;flex-direction:column;min-height:0}\n.log-list{flex:1;overflow-y:auto;scrollbar-width:thin;scrollbar-color:#C4C0B4 transparent}\n.log-list::-webkit-scrollbar{width:3px}\n.log-list::-webkit-scrollbar-thumb{background:#C4C0B4;border-radius:2px}\n.le{padding:5px 12px 5px 14px;border-bottom:1px solid #EEF0EC;font-size:.70rem;\n  cursor:pointer;display:flex;gap:8px;align-items:stretch}\n.le:hover{background:#F2F5EF}.le.sel{background:#EBF3FF}\n.le-bar{width:3px;border-radius:2px;flex-shrink:0;align-self:stretch;min-height:28px}\n.le.sick .le-bar{background:var(--sick)}.le.warn .le-bar{background:var(--warn)}\n.le.ok .le-bar{background:var(--green)}\n.le-body{flex:1;min-width:0}\n.le-top{display:flex;justify-content:space-between;align-items:baseline;gap:4px}\n.le-id{font-weight:700;font-size:.72rem;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}\n.le.sick .le-id{color:var(--sick)}.le.warn .le-id{color:var(--warn)}.le.ok .le-id{color:var(--green)}\n.le-time{font-size:.60rem;color:var(--t2);white-space:nowrap;flex-shrink:0}\n.le-sub{color:var(--t1);margin-top:1px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}\n/* MAP */\n.map-area{flex:1;display:flex;flex-direction:column;overflow:hidden;min-width:0;position:relative}\n#lmap{position:absolute;inset:0 0 22px 0;z-index:0}\n#field{position:absolute;inset:0 0 22px 0;z-index:1;pointer-events:none}\n.stbar{height:22px;background:rgba(20,25,20,.72);border-top:1px solid rgba(255,255,255,.12);\n  display:flex;align-items:center;padding:0 12px;gap:14px;font-size:.62rem;\n  color:rgba(255,255,255,.65);flex-shrink:0;z-index:10;position:relative}\n.stbar b{color:rgba(255,255,255,.90);font-weight:600}\n.stbar-right{margin-left:auto;opacity:.50;font-size:.58rem}\n/* CONFIG */\n#cfg-panel{position:fixed;top:calc(var(--hh) + 6px);right:12px;z-index:2000;\n  background:var(--surf);border:1px solid var(--brd);border-radius:10px;\n  width:300px;box-shadow:0 8px 32px rgba(0,0,0,.20);display:none;flex-direction:column;overflow:hidden}\n.cfg-head{padding:13px 16px 10px;border-bottom:1px solid var(--brd);\n  display:flex;justify-content:space-between;align-items:center}\n.cfg-head-t{font-size:.78rem;font-weight:700;color:var(--t0)}\n.cfg-x{width:22px;height:22px;border:none;background:none;cursor:pointer;\n  font-size:1.05rem;color:var(--t2);border-radius:4px;\n  display:flex;align-items:center;justify-content:center;transition:background .12s}\n.cfg-x:hover{background:#EDEAE4;color:var(--t0)}\n.cfg-body{padding:12px 16px;display:flex;flex-direction:column;gap:9px;\n  max-height:calc(100vh - var(--hh) - 80px);overflow-y:auto}\n.cfg-gt{font-size:.62rem;font-weight:700;color:var(--t2);text-transform:uppercase;\n  letter-spacing:.07em;margin-bottom:2px}\n.cfg-row{display:flex;justify-content:space-between;align-items:center;gap:8px;\n  font-size:.71rem;color:var(--t1)}\n.cfg-row label{white-space:nowrap;min-width:140px}\n.cfg-row input{width:82px;padding:3px 7px;border:1px solid var(--brd);border-radius:5px;\n  font-size:.71rem;text-align:right;color:var(--t0);background:#FAFAF8;transition:border .12s}\n.cfg-row input:focus{outline:none;border-color:var(--blue)}\n.cfg-sep{height:1px;background:var(--brd)}\n.cfg-foot{padding:10px 16px 13px;border-top:1px solid var(--brd);\n  display:flex;gap:8px;justify-content:flex-end}\n.cfg-apply{padding:6px 18px;border-radius:6px;border:none;background:var(--blue);\n  color:#fff;font-size:.72rem;font-weight:600;cursor:pointer;transition:background .12s}\n.cfg-apply:hover{background:#1255A0}\n.cfg-reset{padding:6px 12px;border-radius:6px;border:1px solid var(--brd);\n  background:var(--surf);color:var(--t1);font-size:.72rem;cursor:pointer;transition:background .12s}\n.cfg-reset:hover{background:#EDEAE4}\n/* Pick mode overlay */\n#pick-banner{position:fixed;bottom:40px;left:50%;transform:translateX(-50%);z-index:3000;\n  background:rgba(22,112,190,.92);color:#fff;padding:8px 20px;border-radius:20px;\n  font-size:.76rem;font-weight:600;display:none;pointer-events:none;\n  box-shadow:0 4px 16px rgba(0,0,0,.3)}\n/* TOOLTIP */\n#tip{position:fixed;pointer-events:none;z-index:9999;display:none;\n  background:var(--surf);border:1px solid var(--brd);border-radius:8px;\n  padding:10px 13px;font-size:.72rem;line-height:1.65;\n  box-shadow:0 8px 24px rgba(0,0,0,.14);max-width:220px}\n#tip strong{color:var(--blue);display:block;margin-bottom:4px;font-size:.76rem}\n.tip-row{display:flex;align-items:center;gap:6px;color:var(--t1)}\n.tip-row b{color:var(--t0)}\n.tip-tag{display:inline-block;padding:1px 8px;border-radius:12px;\n  font-size:.64rem;font-weight:700;margin-bottom:3px}\n.tt-sick{background:var(--sick-d);color:var(--sick)}\n.tt-warn{background:var(--warn-d);color:var(--warn)}\n.tt-ok{background:var(--green-d);color:var(--green)}\n/* Leaflet overrides */\n.leaflet-control-attribution{font-size:.55rem !important}\n.leaflet-attribution-flag{display:none !important}\n</style>\n</head>\n<body>\n<header>\n  <div class="logo">🍇</div>\n  <div><div class="h-title">Vineyard Monitor</div></div>\n  <div class="h-sep"></div>\n  <span class="h-info" id="h-info">—</span>\n  <div class="h-right">\n    <span class="pill p-rob" id="rob-badge">ожидание</span>\n    <span class="pill p-sick">SICK&thinsp;<span id="c-sick">0</span></span>\n    <span class="pill p-warn">WARN&thinsp;<span id="c-warn">0</span></span>\n    <span class="pill p-ok">OK&thinsp;<span id="c-ok">0</span></span>\n    <div class="h-sep"></div>\n    <div class="zoom-grp">\n      <button class="z-btn" title="Уменьшить" onclick="map.zoomOut()">−</button>\n      <span class="z-val" id="z-val">—</span>\n      <button class="z-btn" title="Увеличить" onclick="map.zoomIn()">+</button>\n      <button class="z-btn" title="Вписать (F)" onclick="fitView()" style="font-size:.56rem;width:30px">FIT</button>\n    </div>\n    <button class="cfg-btn" id="cfg-btn" onclick="toggleCfg()">\n      <svg width="13" height="13" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.6">\n        <circle cx="8" cy="8" r="2.5"/>\n        <path d="M8 1v2M8 13v2M1 8h2M13 8h2M3.05 3.05l1.41 1.41M11.54 11.54l1.41 1.41M3.05 12.95l1.41-1.41M11.54 4.46l1.41-1.41"/>\n      </svg>\n      Поле\n    </button>\n  </div>\n</header>\n\n<div id="cfg-panel">\n  <div class="cfg-head">\n    <div class="cfg-head-t">Настройки поля</div>\n    <button class="cfg-x" onclick="toggleCfg()">✕</button>\n  </div>\n  <div class="cfg-body">\n    <div>\n      <div class="cfg-gt">GPS начала поля (левый нижний угол)</div>\n      <div class="cfg-row"><label>Широта°</label><input id="cfg-lat" type="number" step="0.0001"></div>\n      <div class="cfg-row"><label>Долгота°</label><input id="cfg-lon" type="number" step="0.0001"></div>\n      <div style="margin-top:6px">\n        <button class="cfg-reset" style="width:100%;justify-content:center;display:flex"\n          onclick="startPickOrigin()">📍 Выбрать точку на карте</button>\n      </div>\n    </div>\n    <div class="cfg-sep"></div>\n    <div>\n      <div class="cfg-gt">Размеры и ориентация</div>\n      <div class="cfg-row"><label>Ширина (м)</label><input id="cfg-w" type="number" min="1"></div>\n      <div class="cfg-row"><label>Длина рядов (м)</label><input id="cfg-h" type="number" min="1"></div>\n      <div class="cfg-row"><label>Количество рядов</label><input id="cfg-r" type="number" min="1" max="200"></div>\n      <div class="cfg-row"><label>Поворот (°, по часовой)</label><input id="cfg-brg" type="number" min="0" max="360" step="0.5" placeholder="0"></div>\n      <div style="margin-top:5px">\n        <button class="cfg-reset" style="width:100%;justify-content:center;display:flex" onclick="startBearingPick()">📏 Задать по ряду (2 клика)</button>\n      </div>\n    </div>\n    <div class="cfg-sep"></div>\n    <div>\n      <div class="cfg-gt">Граница поля</div>\n      <div style="margin-top:5px">\n        <button class="cfg-reset" style="width:100%;justify-content:center;display:flex" onclick="startBoundaryPick()">✏️ Нарисовать границу (клики)</button>\n      </div>\n      <div style="margin-top:4px">\n        <button class="cfg-reset" style="width:100%;justify-content:center;display:flex" onclick="clearBoundary()">🗑 Сбросить границу</button>\n      </div>\n    </div>\n  </div>\n  <div class="cfg-foot">\n    <button class="cfg-reset" onclick="toggleCfg()">Отмена</button>\n    <button class="cfg-apply" onclick="applyConfig()">Применить</button>\n  </div>\n</div>\n\n<div id="pick-banner">—</div>\n\n<div class="body">\n  <div class="sb">\n    <div class="sb-accent"></div>\n    <div style="flex-shrink:0">\n      <div class="sec-lbl">Робот</div>\n      <div class="rob-card">\n        <div class="rob-card-h">Live Position</div>\n        <div class="rob-row"><span>Ряд</span><b id="r-row">—</b></div>\n        <div class="rob-row"><span>Позиция вдоль</span><b id="r-pos">—</b></div>\n        <div class="rob-row"><span>Курс</span><b id="r-dir">—</b></div>\n        <div class="rob-row"><span>GPS</span><b id="r-gps">—</b></div>\n      </div>\n    </div>\n    <div style="flex-shrink:0">\n      <div class="sec-lbl">Ноды <span class="cnt" id="nd-cnt">0</span></div>\n      <div id="node-list"></div>\n    </div>\n    <div class="log-wrap">\n      <div class="sec-lbl" style="padding-top:8px">Зоны болезней <span class="cnt" id="zn-cnt">0</span></div>\n      <div class="log-list" id="log-list"></div>\n    </div>\n  </div>\n  <div class="map-area">\n    <div id="lmap"></div>\n    <canvas id="field"></canvas>\n    <div class="stbar">\n      <span>🔍 <b id="st-zoom">—</b></span>\n      <span>📍 <b id="st-cur">—</b></span>\n      <span>📐 <b id="st-fld">—</b></span>\n      <span class="stbar-right">F=вписать · +/−=зум · кликни зону=выбор</span>\n    </div>\n  </div>\n</div>\n<div id="tip"></div>\n\n<script>\n\'use strict\';\n\n/* ── STATE ── */\nlet zones=[], zoneTs={}, scanFlash={};\nlet robot={x:-1,y:-1,lat:null,lon:null,dir:1};\nlet trail=[];\nconst TRAIL_MAX=80;\nlet selId=null, frame=0, lastRobotTs=0;\nconst ROBOT_STALE=4000;\nlet bearingPick={active:false,step:0,p1:null};\nlet boundaryGps=[], boundary=[], bndPickPts=[], bndPickMode=false;\n\n/* ── FIELD CONFIG ── */\nlet FW=500, FH=500, ROWS=50, BEARING=0;\nlet LAT0=null, LON0=null;\nconst RR=1.0;\nlet rowW=4, pathW=1.5;\n\nfunction updDerived(){\n  rowW=FW/(ROWS+(ROWS-1)/RR);\n  pathW=rowW/RR;\n  document.getElementById(\'st-fld\').textContent=`${FW}×${FH}м, ${ROWS}р, ${BEARING}°`;\n  recomputeBoundary();\n}\nfunction rX1(r){return r*(rowW+pathW);}\nfunction rX2(r){return rX1(r)+rowW;}\nfunction rCX(r){return(rX1(r)+rX2(r))/2;}\nfunction pCX(r){return rX2(r)+pathW/2;}\n\n/* ── LEAFLET MAP ── */\nlet map;\nconst cv=document.getElementById(\'field\');\nconst ctx=cv.getContext(\'2d\');\n\nfunction initMap(){\n  map=L.map(\'lmap\',{zoomControl:false,attributionControl:true});\n  // Satellite tiles\n  L.tileLayer(\'https://mt1.google.com/vt/lyrs=s&x={x}&y={y}&z={z}\',{\n    attribution:\'© Google\',maxZoom:21,maxNativeZoom:20,\n    subdomains:[\'mt0\',\'mt1\',\'mt2\',\'mt3\']\n  }).addTo(map);\n  // Start somewhere neutral until we get config\n  map.setView([48.8568,2.3522],17);\n  map.on(\'move zoom resize\',()=>requestAnimationFrame(redraw));\n  // Click for zone selection and pick mode\n  map.on(\'click\',e=>{\n    if(pickMode){finishPick(e.latlng);return;}\n    if(bndPickMode){bndPickPts.push(e.latlng);document.getElementById(\'pick-banner\').textContent=`${bndPickPts.length} точек · Enter — завершить`;requestAnimationFrame(redraw);return;}\n    if(bearingPick.active){\n      if(bearingPick.step===1){\n        bearingPick.p1=e.latlng;bearingPick.step=2;\n        document.getElementById(\'pick-banner\').textContent=\'Кликните конец этого ряда…\';\n      }else{\n        const p1=bearingPick.p1,p2=e.latlng;\n        const dN=(p2.lat-p1.lat)*111320;\n        const dE=(p2.lng-p1.lng)*Math.cos(p1.lat*Math.PI/180)*111320;\n        let brg=Math.atan2(dE,dN)*180/Math.PI;\n        if(brg<0)brg+=360;\n        brg=Math.round(brg*10)/10;\n        bearingPick={active:false,step:0,p1:null};\n        map.getContainer().style.cursor=\'\';\n        document.getElementById(\'pick-banner\').style.display=\'none\';\n        fetch(\'/config\',{method:\'POST\',headers:{\'Content-Type\':\'application/json\'},\n          body:JSON.stringify({bearing:brg})})\n        .then(r=>r.json()).then(c=>{\n          BEARING=c.bearing!=null?c.bearing:brg;\n          updDerived();fitView();\n          document.getElementById(\'cfg-brg\').value=BEARING;\n        }).catch(console.error);\n      }\n      return;\n    }\n    const p=map.latLngToContainerPoint(e.latlng);\n    selId=hitTest(p.x,p.y);\n    if(selId!=null)highLog(selId);\n  });\n  map.on(\'mousemove\',e=>{\n    const p=map.latLngToContainerPoint(e.latlng);\n    const[wx,wy]=c2f(p.x,p.y);\n    document.getElementById(\'st-cur\').textContent=`${wx.toFixed(0)}м, ${wy.toFixed(0)}м`;\n    const fnd=hitTest(p.x,p.y);\n    if(fnd!==hovId){hovId=fnd;fnd!=null?showTip(e.originalEvent,fnd):hideTip();}\n    else if(fnd!=null)moveTip(e.originalEvent);\n  });\n}\n\nfunction resizeCanvas(){\n  const el=document.getElementById(\'lmap\');\n  cv.width=el.clientWidth||1;\n  cv.height=el.clientHeight||1;\n}\nwindow.addEventListener(\'resize\',()=>{resizeCanvas();requestAnimationFrame(redraw);});\n\n/* ── COORD TRANSFORMS ── */\nfunction f2ll(xm,ym){\n  if(LAT0==null)return L.latLng(0,0);\n  const b=BEARING*Math.PI/180;\n  const cosLat=Math.cos(LAT0*Math.PI/180);\n  const north=ym*Math.cos(b)-xm*Math.sin(b);\n  const east =ym*Math.sin(b)+xm*Math.cos(b);\n  return L.latLng(LAT0+north/111320, LON0+east/(111320*cosLat));\n}\nfunction f2c(xm,ym){\n  const pt=map.latLngToContainerPoint(f2ll(xm,ym));\n  return[pt.x,pt.y];\n}\nfunction c2f(cx,cy){\n  if(LAT0==null)return[0,0];\n  const ll=map.containerPointToLatLng(L.point(cx,cy));\n  const b=BEARING*Math.PI/180;\n  const cosLat=Math.cos(LAT0*Math.PI/180);\n  const north=(ll.lat-LAT0)*111320;\n  const east =(ll.lng-LON0)*111320*cosLat;\n  const xm=-north*Math.sin(b)+east*Math.cos(b);\n  const ym= north*Math.cos(b)+east*Math.sin(b);\n  return[xm,ym];\n}\nfunction ll2c(lat,lon){\n  const pt=map.latLngToContainerPoint(L.latLng(lat,lon));\n  return[pt.x,pt.y];\n}\nfunction ll2f(lat,lon){\n  if(LAT0==null)return[0,0];\n  const b=BEARING*Math.PI/180,cL=Math.cos(LAT0*Math.PI/180);\n  const n=(lat-LAT0)*111320,e=(lon-LON0)*111320*cL;\n  return[-n*Math.sin(b)+e*Math.cos(b),n*Math.cos(b)+e*Math.sin(b)];\n}\nfunction recomputeBoundary(){\n  if(LAT0==null){boundary=[];return;}\n  boundary=boundaryGps.map(p=>ll2f(p[0],p[1]));\n}\n\n/* ── FIT VIEW ── */\nfunction fitView(){\n  if(LAT0==null)return;\n  const corners=[f2ll(0,0),f2ll(FW,0),f2ll(FW,FH),f2ll(0,FH)];\n  map.fitBounds(L.latLngBounds(corners),{padding:[40,40]});\n}\n\n/* ── SCALE ── */\nfunction getPxPerM(){\n  const c=map.getCenter();\n  const p1=map.latLngToContainerPoint(c);\n  const p2=map.latLngToContainerPoint(L.latLng(c.lat+0.0001,c.lng));\n  return Math.hypot(p2.x-p1.x,p2.y-p1.y)/11.132;\n}\nfunction updateZoomLabel(){\n  const ppm=getPxPerM();\n  document.getElementById(\'z-val\').textContent=`z${map.getZoom()}`;\n  document.getElementById(\'st-zoom\').textContent=`z${map.getZoom()}`;\n}\n\n/* ── MAIN DRAW ── */\nfunction redraw(){\n  resizeCanvas();\n  updateZoomLabel();\n  ctx.clearRect(0,0,cv.width,cv.height);\n  if(LAT0==null)return;\n  ctx.save();\n  if(boundary.length>=3){ctx.beginPath();boundary.forEach((p,i)=>{const[cx,cy]=f2c(p[0],p[1]);i===0?ctx.moveTo(cx,cy):ctx.lineTo(cx,cy);});ctx.closePath();ctx.clip();}\n  drawField();\n  drawZones();\n  drawScanBeams();\n  ctx.restore();\n  drawBoundary();\n  drawTrail();\n  drawLabels();\n  drawScaleBar();\n  const stale=lastRobotTs>0&&Date.now()-lastRobotTs>ROBOT_STALE;\n  if(robot.lat&&robot.lon){\n    const[rx,ry]=ll2c(robot.lat,robot.lon);\n    if(stale)ctx.globalAlpha=.35;\n    drawRobot(rx,ry,robot.dir||1);\n    if(stale)ctx.globalAlpha=1;\n  }else if(robot.x>=0){\n    const[rx,ry]=f2c(robot.x,robot.y);\n    if(stale)ctx.globalAlpha=.35;\n    drawRobot(rx,ry,robot.dir||1);\n    if(stale)ctx.globalAlpha=1;\n  }\n}\n\n/* ── ANIMATION LOOP (for robot pulse, scan beams) ── */\nfunction loop(){\n  frame++;\n  if(LAT0!=null)redraw();\n  requestAnimationFrame(loop);\n}\n\n/* ── QUAD helper ── */\nfunction quad(x1m,x2m,y1m,y2m){\n  const[ax,ay]=f2c(x1m,y1m);\n  const[bx,by]=f2c(x2m,y1m);\n  const[cx2,cy2]=f2c(x2m,y2m);\n  const[dx,dy]=f2c(x1m,y2m);\n  ctx.beginPath();\n  ctx.moveTo(ax,ay);ctx.lineTo(bx,by);ctx.lineTo(cx2,cy2);ctx.lineTo(dx,dy);\n  ctx.closePath();\n}\n\n/* ── DRAW FIELD ── */\nfunction drawField(){\n  // Field border fill\n  quad(0,FW,0,FH);\n  ctx.fillStyle=\'rgba(180,164,130,0.25)\';ctx.fill();\n\n  for(let r=0;r<ROWS;r++){\n    const x1=rX1(r),x2=rX2(r);\n    // Vine strip\n    quad(x1,x2,0,FH);\n    const[tlx,tly]=f2c(x1,FH/2);\n    const[trx,try2]=f2c(x2,FH/2);\n    const g=ctx.createLinearGradient(tlx,0,trx,0);\n    g.addColorStop(0,\'rgba(28,72,14,0.82)\');\n    g.addColorStop(.38,\'rgba(40,90,20,0.75)\');\n    g.addColorStop(.62,\'rgba(40,90,20,0.75)\');\n    g.addColorStop(1,\'rgba(28,72,14,0.82)\');\n    ctx.fillStyle=g;ctx.fill();\n\n    // Trellis wires\n    const ppm=getPxPerM();\n    const WIRES=Math.max(3,Math.min(20,Math.round(FH*ppm/28)));\n    ctx.strokeStyle=\'rgba(0,0,0,.06)\';ctx.lineWidth=.6;\n    for(let i=1;i<WIRES;i++){\n      const ym=i*FH/WIRES;\n      const[ax,ay]=f2c(x1,ym),[bx,by]=f2c(x2,ym);\n      ctx.beginPath();ctx.moveTo(ax,ay);ctx.lineTo(bx,by);ctx.stroke();\n    }\n\n    // Path between rows\n    if(r<ROWS-1){\n      quad(x2,x2+pathW,0,FH);\n      ctx.fillStyle=\'rgba(180,164,110,0.30)\';ctx.fill();\n    }\n  }\n\n  // Field border\n  quad(0,FW,0,FH);\n  ctx.strokeStyle=\'rgba(255,255,255,0.55)\';ctx.lineWidth=2;ctx.stroke();\n}\n\n/* ── DRAW ZONES ── */\nfunction drawZones(){\n  const now=Date.now();\n  for(const z of zones){\n    if(z.status===\'ok\')continue;\n    const age=now-(zoneTs[z.id]||now);\n    const fi=Math.min(1,age/400);\n    const sick=z.status===\'sick\';\n    const R=sick?[220,50,30]:[200,120,15];\n    const fa=(sick?.28+.06*Math.sin(frame*.055+z.id*.4):.20)*fi;\n    quad(z.x1,z.x2,z.y1,z.y2);\n    ctx.fillStyle=`rgba(${R[0]},${R[1]},${R[2]},${fa.toFixed(3)})`;ctx.fill();\n\n    const fl=scanFlash[z.id];\n    if(fl&&now-fl.t<500){\n      const ft=1-(now-fl.t)/500;\n      quad(z.x1,z.x2,z.y1,z.y2);\n      ctx.fillStyle=`rgba(255,250,160,${(.40*ft*fi).toFixed(3)})`;ctx.fill();\n    }\n\n    quad(z.x1,z.x2,z.y1,z.y2);\n    ctx.strokeStyle=`rgba(${R[0]},${R[1]},${R[2]},${(.70*fi).toFixed(3)})`;\n    ctx.lineWidth=sick?1.5:1.1;\n    if(sick)ctx.setLineDash([4,2]);\n    ctx.stroke();ctx.setLineDash([]);\n\n    const[x1s,y1s]=f2c(z.x1,z.y1),[x2s,y2s]=f2c(z.x2,z.y2);\n    const rh=Math.abs(y2s-y1s);\n    if(rh>16&&z.disease&&fi>.5){\n      const txt=z.disease.replace(/_/g,\' \');\n      ctx.font=\'bold 8px system-ui\';\n      ctx.fillStyle=`rgba(255,230,200,${(.95*fi).toFixed(2)})`;\n      ctx.textAlign=\'left\';ctx.textBaseline=\'top\';\n      ctx.fillText(txt,Math.min(x1s,x2s)+4,Math.min(y1s,y2s)+4);\n      ctx.textBaseline=\'alphabetic\';\n    }\n    if(selId===z.id){\n      const pad=4/getPxPerM();\n      quad(z.x1-pad,z.x2+pad,z.y1-pad,z.y2+pad);\n      ctx.strokeStyle=\'rgba(80,180,255,.90)\';\n      ctx.lineWidth=2;ctx.setLineDash([4,3]);\n      ctx.stroke();ctx.setLineDash([]);\n    }\n  }\n}\n\n/* ── SCAN BEAMS ── */\nfunction drawScanBeams(){\n  const robPt=robot.lat?map.latLngToContainerPoint(L.latLng(robot.lat,robot.lon)):\n              (robot.x>=0?map.latLngToContainerPoint(f2ll(robot.x,robot.y)):null);\n  if(!robPt)return;\n  const now=Date.now();\n  for(const[ids,fl]of Object.entries(scanFlash)){\n    const age=now-fl.t;\n    if(age>500){delete scanFlash[ids];continue;}\n    const t=1-age/500;\n    const[bx,by]=f2c(fl.cx,fl.cy);\n    ctx.strokeStyle=`rgba(255,200,60,${(.55*t).toFixed(3)})`;\n    ctx.lineWidth=1.2;ctx.setLineDash([3,3]);\n    ctx.beginPath();ctx.moveTo(robPt.x,robPt.y);ctx.lineTo(bx,by);ctx.stroke();\n    ctx.setLineDash([]);\n    ctx.beginPath();ctx.arc(bx,by,3,0,Math.PI*2);\n    ctx.fillStyle=`rgba(255,200,60,${(.75*t).toFixed(3)})`;ctx.fill();\n  }\n}\n\n/* ── TRAIL ── */\nfunction drawTrail(){\n  if(trail.length<2)return;\n  const N=trail.length;\n  ctx.save();\n  ctx.shadowColor=\'rgba(80,180,255,0.6)\';ctx.shadowBlur=8;\n  ctx.lineCap=\'round\';ctx.lineJoin=\'round\';\n  for(let i=1;i<N;i++){\n    const t=i/(N-1);\n    const alpha=0.18+t*0.72;\n    const w=1.5+t*2.5;\n    let ax,ay,bx,by;\n    if(trail[i-1].lat){[ax,ay]=ll2c(trail[i-1].lat,trail[i-1].lon);}\n    else{[ax,ay]=f2c(trail[i-1].x,trail[i-1].y);}\n    if(trail[i].lat){[bx,by]=ll2c(trail[i].lat,trail[i].lon);}\n    else{[bx,by]=f2c(trail[i].x,trail[i].y);}\n    ctx.strokeStyle=`rgba(80,180,255,${alpha.toFixed(2)})`;\n    ctx.lineWidth=w;\n    ctx.beginPath();ctx.moveTo(ax,ay);ctx.lineTo(bx,by);ctx.stroke();\n  }\n  ctx.shadowBlur=0;\n  // Arrows\n  const STEP=Math.max(1,Math.floor(N/8));\n  ctx.fillStyle=\'rgba(80,180,255,0.75)\';\n  for(let i=STEP;i<N-1;i+=STEP){\n    let ax,ay,bx,by;\n    if(trail[i-1].lat){[ax,ay]=ll2c(trail[i-1].lat,trail[i-1].lon);}\n    else{[ax,ay]=f2c(trail[i-1].x,trail[i-1].y);}\n    if(trail[i].lat){[bx,by]=ll2c(trail[i].lat,trail[i].lon);}\n    else{[bx,by]=f2c(trail[i].x,trail[i].y);}\n    const ang=Math.atan2(by-ay,bx-ax);\n    const mx=(ax+bx)/2,my=(ay+by)/2,sz=4;\n    ctx.save();ctx.translate(mx,my);ctx.rotate(ang);\n    ctx.beginPath();ctx.moveTo(sz,0);ctx.lineTo(-sz,-sz*.55);ctx.lineTo(-sz,sz*.55);\n    ctx.closePath();ctx.fill();ctx.restore();\n  }\n  ctx.restore();\n}\n\n/* ── ROBOT ── */\nfunction drawRobot(cx,cy,dir){\n  const ppm=getPxPerM();\n  const BW=Math.max(6,Math.min(ppm*rowW*.18,14));\n  const BH=Math.max(9,Math.min(ppm*rowW*.26,20));\n  const ARM=Math.max(7,Math.min(ppm*(rowW+pathW)*.20,36));\n  const TW=Math.max(2,BW*.44);\n  const TH=BH*2.2;\n  ctx.save();ctx.translate(cx,cy);\n  if(dir<0)ctx.scale(1,-1);\n  ctx.shadowColor=\'rgba(0,0,0,.30)\';ctx.shadowBlur=8;ctx.shadowOffsetY=2;\n  ctx.fillStyle=\'#0E1514\';\n  for(const sx of[-1,1]){\n    const tx=sx*(BW+TW/2);\n    ctx.beginPath();ctx.roundRect(tx-TW/2,-TH/2,TW,TH,2);ctx.fill();\n  }\n  ctx.shadowColor=\'transparent\';ctx.shadowBlur=0;ctx.shadowOffsetY=0;\n  ctx.fillStyle=\'#1E2A14\';\n  ctx.shadowColor=\'rgba(0,0,0,.18)\';ctx.shadowBlur=4;\n  ctx.beginPath();ctx.roundRect(-BW,-BH,BW*2,BH*2,3);ctx.fill();\n  ctx.shadowColor=\'transparent\';ctx.shadowBlur=0;\n  ctx.fillStyle=\'#C01C0E\';\n  ctx.beginPath();ctx.roundRect(-BW+2,-BH+1,BW*2-4,BH*1.1,2);ctx.fill();\n  ctx.fillStyle=\'rgba(148,218,255,.85)\';\n  ctx.beginPath();ctx.roundRect(-BW*.52,-BH+2,BW*1.04,BH*.60,2);ctx.fill();\n  ctx.strokeStyle=\'#9C6A18\';ctx.lineWidth=1.8;\n  ctx.beginPath();\n  ctx.moveTo(-BW,0);ctx.lineTo(-BW-ARM,0);\n  ctx.moveTo(BW,0);ctx.lineTo(BW+ARM,0);\n  ctx.stroke();\n  for(const sx of[-1,1]){\n    const hx=sx*(BW+ARM);\n    ctx.beginPath();ctx.arc(hx,0,3,0,Math.PI*2);\n    ctx.fillStyle=\'#3A1E06\';ctx.fill();\n    ctx.strokeStyle=\'#9C6A18\';ctx.lineWidth=.7;ctx.stroke();\n    ctx.beginPath();ctx.arc(hx,0,1.4,0,Math.PI*2);\n    ctx.fillStyle=\'rgba(80,180,255,.85)\';ctx.fill();\n  }\n  const gp=.55+.45*Math.sin(Date.now()*.0038);\n  ctx.strokeStyle=`rgba(80,180,255,${gp.toFixed(3)})`;ctx.lineWidth=1.5;\n  ctx.beginPath();ctx.arc(0,0,Math.max(BW,BH)*1.35,0,Math.PI*2);ctx.stroke();\n  ctx.restore();\n}\n\n/* ── LABELS ── */\nfunction drawLabels(){\n  const ppm=getPxPerM();\n  if(ppm<1)return;\n  const fs=Math.max(8,Math.min(11,ppm*rowW*.55));\n  ctx.font=`${fs}px system-ui`;ctx.fillStyle=\'rgba(255,255,200,.80)\';ctx.textAlign=\'center\';\n  for(let r=0;r<ROWS;r++){\n    const[sx,sy]=f2c(rCX(r),FH);\n    if(sy>0&&sy<cv.height)ctx.fillText(`Р${r+1}`,sx,sy+fs+3);\n  }\n  ctx.textAlign=\'right\';ctx.font=\'9px system-ui\';ctx.fillStyle=\'rgba(255,255,200,.70)\';\n  for(let i=0;i<=4;i++){\n    const ym=i*FH/4;\n    const[sx,sy]=f2c(0,ym);\n    if(sy<-8||sy>cv.height+8)continue;\n    const lbl=ym>=1000?(ym/1000).toFixed(1)+\'км\':Math.round(ym)+\'м\';\n    ctx.fillText(lbl,sx-6,sy+3.5);\n  }\n  ctx.textAlign=\'left\';\n}\n\n/* ── SCALE BAR ── */\nfunction drawScaleBar(){\n  const ppm=getPxPerM();\n  const tgt=80/ppm;\n  const nv=[.5,1,2,5,10,20,50,100,200,500,1000,2000,5000];\n  const nice=nv.reduce((p,c)=>Math.abs(c-tgt)<Math.abs(p-tgt)?c:p);\n  const bw=nice*ppm;\n  if(bw<20||bw>cv.width*.4)return;\n  const x=18,y=cv.height-8;\n  const lbl=nice>=1000?(nice/1000)+\'км\':nice+\'м\';\n  ctx.fillStyle=\'rgba(0,0,0,.45)\';ctx.fillRect(x-3,y-14,bw+6,18);\n  ctx.strokeStyle=\'rgba(255,255,255,.80)\';ctx.lineWidth=1.5;\n  ctx.beginPath();ctx.moveTo(x,y);ctx.lineTo(x+bw,y);ctx.stroke();\n  ctx.beginPath();ctx.moveTo(x,y-4);ctx.lineTo(x,y+3);ctx.stroke();\n  ctx.beginPath();ctx.moveTo(x+bw,y-4);ctx.lineTo(x+bw,y+3);ctx.stroke();\n  ctx.font=\'9px system-ui\';ctx.textAlign=\'center\';ctx.fillStyle=\'rgba(255,255,255,.85)\';\n  ctx.fillText(lbl,x+bw/2,y-3);ctx.textAlign=\'left\';\n}\n\n/* ── BOUNDARY ── */\nfunction drawBoundary(){\n  ctx.save();\n  if(bndPickMode&&bndPickPts.length>0){\n    ctx.beginPath();\n    bndPickPts.forEach((p,i)=>{const[cx,cy]=ll2c(p.lat,p.lng);i===0?ctx.moveTo(cx,cy):ctx.lineTo(cx,cy);});\n    ctx.strokeStyle=\'rgba(80,220,80,0.90)\';ctx.lineWidth=2;ctx.setLineDash([4,3]);ctx.stroke();ctx.setLineDash([]);\n    bndPickPts.forEach((p,i)=>{const[cx,cy]=ll2c(p.lat,p.lng);ctx.beginPath();ctx.arc(cx,cy,5,0,Math.PI*2);ctx.fillStyle=i===0?\'rgba(80,220,80,0.95)\':`rgba(255,255,255,0.9)`;ctx.fill();});\n  }else if(boundary.length>=2){\n    ctx.beginPath();\n    boundary.forEach((p,i)=>{const[cx,cy]=f2c(p[0],p[1]);i===0?ctx.moveTo(cx,cy):ctx.lineTo(cx,cy);});\n    ctx.closePath();\n    ctx.strokeStyle=\'rgba(255,255,255,0.80)\';ctx.lineWidth=2;ctx.setLineDash([6,4]);ctx.stroke();ctx.setLineDash([]);\n  }\n  ctx.restore();\n}\n\n/* ── HIT TEST ── */\nlet hovId=null;\nfunction hitTest(mx,my){\n  for(const z of[...zones].reverse()){\n    if(z.status===\'ok\')continue;\n    const[ax,ay]=f2c(z.x1,z.y1),[bx,by]=f2c(z.x2,z.y2);\n    const x1=Math.min(ax,bx),x2=Math.max(ax,bx);\n    const y1=Math.min(ay,by),y2=Math.max(ay,by);\n    if(mx>=x1&&mx<=x2&&my>=y1&&my<=Math.max(y2,y1+6))return z.id;\n  }\n  return null;\n}\n\n/* ── TOOLTIP ── */\nconst SL={sick:\'Больная зона\',warn:\'Под наблюдением\',ok:\'Здорово\'};\nconst TC={sick:\'tt-sick\',warn:\'tt-warn\',ok:\'tt-ok\'};\nfunction showTip(e,id){\n  const z=zones.find(z=>z.id===id);if(!z)return;\n  const st=z.status||\'ok\';\n  document.getElementById(\'tip\').innerHTML=\n    `<strong>${(z.y1||0).toFixed(0)}–${(z.y2||0).toFixed(0)}м вдоль</strong>`+\n    `<span class="tip-tag ${TC[st]}">${SL[st]||st}</span>`+\n    (z.disease?`<div class="tip-row">🔬 <b>${z.disease.replace(/_/g,\' \')}</b></div>`:\'\')+\n    `<div class="tip-row" style="font-size:.64rem;color:var(--t2)">${((z.x2-z.x1)||0).toFixed(1)}м × ${((z.y2-z.y1)||0).toFixed(1)}м</div>`+\n    (z.node?`<div class="tip-row">📡 <b>${z.node}</b></div>`:\'\')+\n    (z.ts?`<div class="tip-row" style="font-size:.62rem;color:var(--t2)">${z.ts.replace(\'T\',\' \')}</div>`:\'\');\n  document.getElementById(\'tip\').style.display=\'block\';\n  moveTip(e);\n}\nfunction moveTip(e){\n  const t=document.getElementById(\'tip\');\n  const tw=t.offsetWidth||200,th=t.offsetHeight||90;\n  t.style.left=Math.min(e.clientX+15,window.innerWidth-tw-8)+\'px\';\n  t.style.top =Math.min(e.clientY+15,window.innerHeight-th-8)+\'px\';\n}\nfunction hideTip(){document.getElementById(\'tip\').style.display=\'none\';}\n\n/* ── SIDEBAR ── */\nfunction setStats(s){\n  document.getElementById(\'c-sick\').textContent=s.sick||0;\n  document.getElementById(\'c-warn\').textContent=s.warn||0;\n  document.getElementById(\'c-ok\').textContent=s.ok||0;\n}\nfunction setRobot(rob){\n  if(rob.x<0&&!rob.lat)return;\n  const firstFix=lastRobotTs===0;\n  trail.push({x:rob.x,y:rob.y,lat:rob.lat,lon:rob.lon});\n  if(trail.length>TRAIL_MAX)trail.shift();\n  robot=rob;lastRobotTs=Date.now();\n  if(firstFix){\n    if(rob.lat&&rob.lon){const z=map.getZoom();map.setView([rob.lat,rob.lon],z<15?17:z);}\n    else if(LAT0!=null)fitView();\n  }\n  let rl=`${(rob.x||0).toFixed(1)}м`;\n  for(let r=0;r<ROWS;r++){\n    if(rob.x>=rX1(r)-pathW*.1&&rob.x<=rX2(r)+pathW*.1){rl=`Р${r+1}`;break;}\n    if(r<ROWS-1&&rob.x>=rX2(r)&&rob.x<=rX1(r+1)){rl=`Р${r+1}–Р${r+2}`;break;}\n  }\n  const ym=(rob.y||0).toFixed(1);\n  document.getElementById(\'r-row\').textContent=rl;\n  document.getElementById(\'r-pos\').textContent=`${ym} м`;\n  document.getElementById(\'r-dir\').textContent=rob.dir>0?\'↓ к концу\':\'↑ к началу\';\n  document.getElementById(\'r-gps\').textContent=(rob.lat&&rob.lon)?\n    `${rob.lat.toFixed(5)}, ${rob.lon.toFixed(5)}`:\'—\';\n  document.getElementById(\'rob-badge\').textContent=`${rl} · ${ym}м`;\n  document.getElementById(\'h-info\').textContent=`${ROWS} рядов · ${zones.length} зон`;\n  requestAnimationFrame(redraw);\n}\nfunction renderNodes(nm){\n  const el=document.getElementById(\'node-list\');el.innerHTML=\'\';\n  const vals=Object.values(nm);\n  document.getElementById(\'nd-cnt\').textContent=vals.length;\n  vals.forEach(n=>{\n    const d=document.createElement(\'div\');d.className=\'node-item\';\n    d.innerHTML=`<div class="n-dot"></div><span class="n-name">${n.name}</span><span class="n-cnt2">${n.count}</span>`;\n    el.appendChild(d);\n  });\n}\nfunction addLog(z){\n  const ll=document.getElementById(\'log-list\');\n  const t=(z.ts||\'\').split(\'T\')[1]||\'\';\n  const el=document.createElement(\'div\');\n  el.className=`le ${z.status||\'ok\'}`;el.dataset.id=z.id;\n  el.innerHTML=\n    `<div class="le-bar"></div>`+\n    `<div class="le-body">`+\n      `<div class="le-top">`+\n        `<span class="le-id">${(z.y1||0).toFixed(0)}–${(z.y2||0).toFixed(0)}м</span>`+\n        `<span class="le-time">${t}</span>`+\n      `</div>`+\n      `<div class="le-sub">${SL[z.status]||z.status}${z.disease?\' · \'+z.disease.replace(/_/g,\' \'):\'\'}\n      </div>`+\n    `</div>`;\n  el.onclick=()=>{selId=z.id;highLog(z.id);};\n  ll.insertBefore(el,ll.firstChild);\n  while(ll.children.length>60)ll.removeChild(ll.lastChild);\n  document.getElementById(\'zn-cnt\').textContent=zones.length;\n  document.getElementById(\'h-info\').textContent=`${ROWS} рядов · ${zones.length} зон`;\n}\nfunction highLog(id){\n  document.querySelectorAll(\'.le\').forEach(el=>el.classList.remove(\'sel\'));\n  const el=document.querySelector(`.le[data-id="${id}"]`);\n  if(el){el.classList.add(\'sel\');el.scrollIntoView({block:\'nearest\'});}\n}\n\n/* ── CONFIG PANEL ── */\nlet cfgOpen=false;\nfunction toggleCfg(){\n  cfgOpen=!cfgOpen;\n  const p=document.getElementById(\'cfg-panel\');\n  if(cfgOpen){\n    if(LAT0!=null)document.getElementById(\'cfg-lat\').value=LAT0.toFixed(6);\n    if(LON0!=null)document.getElementById(\'cfg-lon\').value=LON0.toFixed(6);\n    document.getElementById(\'cfg-w\').value=FW;\n    document.getElementById(\'cfg-h\').value=FH;\n    document.getElementById(\'cfg-r\').value=ROWS;\n    document.getElementById(\'cfg-brg\').value=BEARING;\n    p.style.display=\'flex\';\n  }else{p.style.display=\'none\';}\n}\nfunction applyConfig(){\n  const lat=parseFloat(document.getElementById(\'cfg-lat\').value);\n  const lon=parseFloat(document.getElementById(\'cfg-lon\').value);\n  const brg=parseFloat(document.getElementById(\'cfg-brg\').value)||0;\n  const cfg={\n    field_w_m:parseFloat(document.getElementById(\'cfg-w\').value)||FW,\n    field_h_m:parseFloat(document.getElementById(\'cfg-h\').value)||FH,\n    rows:parseInt(document.getElementById(\'cfg-r\').value)||ROWS,\n    bearing:brg,\n  };\n  if(!isNaN(lat))cfg.lat0=lat;\n  if(!isNaN(lon))cfg.lon0=lon;\n  fetch(\'/config\',{method:\'POST\',headers:{\'Content-Type\':\'application/json\'},body:JSON.stringify(cfg)})\n  .then(r=>r.json()).then(c=>{\n    if(c.lat0!=null)LAT0=c.lat0;\n    if(c.lon0!=null)LON0=c.lon0;\n    if(c.field_w_m!=null)FW=c.field_w_m;\n    if(c.field_h_m!=null)FH=c.field_h_m;\n    if(c.rows!=null)ROWS=c.rows;\n    if(c.bearing!=null)BEARING=c.bearing;\n    updDerived();fitView();toggleCfg();\n  }).catch(console.error);\n}\ndocument.addEventListener(\'click\',e=>{\n  const p=document.getElementById(\'cfg-panel\');\n  const b=document.getElementById(\'cfg-btn\');\n  if(p.style.display===\'flex\'&&!p.contains(e.target)&&!b.contains(e.target))\n    p.style.display=\'none\';\n});\n\n/* ── PICK MODE ── */\nlet pickMode=false;\nfunction startPickOrigin(){\n  pickMode=true;\n  toggleCfg();\n  map.getContainer().style.cursor=\'crosshair\';\n  document.getElementById(\'pick-banner\').textContent=\'Кликните начало поля (левый нижний угол)\';\n  document.getElementById(\'pick-banner\').style.display=\'block\';\n}\nfunction startBearingPick(){\n  bearingPick={active:true,step:1,p1:null};\n  if(cfgOpen)toggleCfg();\n  map.getContainer().style.cursor=\'crosshair\';\n  document.getElementById(\'pick-banner\').textContent=\'Кликните начало ряда…\';\n  document.getElementById(\'pick-banner\').style.display=\'block\';\n}\nfunction startBoundaryPick(){\n  bndPickMode=true;bndPickPts=[];\n  if(cfgOpen)toggleCfg();\n  map.getContainer().style.cursor=\'crosshair\';\n  document.getElementById(\'pick-banner\').textContent=\'Кликайте по краям поля · Enter — завершить\';\n  document.getElementById(\'pick-banner\').style.display=\'block\';\n}\nfunction finishBoundary(){\n  bndPickMode=false;map.getContainer().style.cursor=\'\';\n  document.getElementById(\'pick-banner\').style.display=\'none\';\n  const pts=bndPickPts.map(p=>[p.lat,p.lng]);bndPickPts=[];\n  if(pts.length<3)return;\n  // Compute field origin and size from bearing-aligned polygon extents\n  const clat=pts.reduce((s,p)=>s+p[0],0)/pts.length;\n  const clon=pts.reduce((s,p)=>s+p[1],0)/pts.length;\n  const cosL=Math.cos(clat*Math.PI/180);\n  const b=BEARING*Math.PI/180;\n  const local=pts.map(([lat,lon])=>{\n    const n=(lat-clat)*111320,e=(lon-clon)*111320*cosL;\n    return[-n*Math.sin(b)+e*Math.cos(b),n*Math.cos(b)+e*Math.sin(b)];\n  });\n  const xs=local.map(p=>p[0]),ys=local.map(p=>p[1]);\n  const xmin=Math.min(...xs),xmax=Math.max(...xs);\n  const ymin=Math.min(...ys),ymax=Math.max(...ys);\n  const northO=ymin*Math.cos(b)-xmin*Math.sin(b);\n  const eastO =ymin*Math.sin(b)+xmin*Math.cos(b);\n  const newLat0=clat+northO/111320;\n  const newLon0=clon+eastO/(111320*cosL);\n  const newFW=Math.ceil(xmax-xmin);\n  const newFH=Math.ceil(ymax-ymin);\n  fetch(\'/config\',{method:\'POST\',headers:{\'Content-Type\':\'application/json\'},\n    body:JSON.stringify({boundary:pts,lat0:newLat0,lon0:newLon0,field_w_m:newFW,field_h_m:newFH})})\n  .then(r=>r.json()).then(c=>{\n    if(c.lat0!=null)LAT0=c.lat0;\n    if(c.lon0!=null)LON0=c.lon0;\n    if(c.field_w_m!=null)FW=c.field_w_m;\n    if(c.field_h_m!=null)FH=c.field_h_m;\n    if(c.boundary!=null)boundaryGps=c.boundary;\n    updDerived();fitView();\n  }).catch(console.error);\n}\nfunction clearBoundary(){\n  fetch(\'/config\',{method:\'POST\',headers:{\'Content-Type\':\'application/json\'},body:JSON.stringify({boundary:[]})})\n  .then(r=>r.json()).then(()=>{boundaryGps=[];boundary=[];requestAnimationFrame(redraw);}).catch(console.error);\n}\nfunction finishPick(latlng){\n  pickMode=false;\n  map.getContainer().style.cursor=\'\';\n  document.getElementById(\'pick-banner\').style.display=\'none\';\n  document.getElementById(\'cfg-lat\').value=latlng.lat.toFixed(6);\n  document.getElementById(\'cfg-lon\').value=latlng.lng.toFixed(6);\n  LAT0=latlng.lat;LON0=latlng.lng;\n  toggleCfg();\n  requestAnimationFrame(redraw);\n}\n\n/* ── KEYBOARD ── */\ndocument.addEventListener(\'keydown\',e=>{\n  if(e.target.tagName===\'INPUT\')return;\n  switch(e.key){\n    case\'f\':case\'F\':case\'0\':fitView();break;\n    case\'+\':case\'=\':map.zoomIn();break;\n    case\'-\':map.zoomOut();break;\n    case\'Enter\':\n      if(bndPickMode&&bndPickPts.length>=3)finishBoundary();\n      break;\n    case\'Escape\':\n      selId=null;hideTip();\n      if(bearingPick.active){\n        bearingPick={active:false,step:0,p1:null};\n        map.getContainer().style.cursor=\'\';\n        document.getElementById(\'pick-banner\').style.display=\'none\';\n      }\n      if(bndPickMode){bndPickMode=false;bndPickPts=[];map.getContainer().style.cursor=\'\';document.getElementById(\'pick-banner\').style.display=\'none\';requestAnimationFrame(redraw);}\n      break;\n  }\n});\n\n/* ── BOOT ── */\ninitMap();\nresizeCanvas();\n\nfetch(\'/state\').then(r=>r.json()).then(s=>{\n  const cfg=s.config||{};\n  FW=cfg.field_w_m||500;FH=cfg.field_h_m||500;ROWS=cfg.rows||50;\n  BEARING=cfg.bearing||0;\n  if(cfg.lat0!=null){LAT0=cfg.lat0;}\n  if(cfg.lon0!=null){LON0=cfg.lon0;}\n  boundaryGps=s.boundary||[];\n  zones=s.zones||[];\n  const now=Date.now();\n  zones.forEach(z=>{zoneTs[z.id]=now-5000;});\n  setStats(s.stats||{});renderNodes(s.nodes||{});\n  (s.log||[]).slice().reverse().forEach(addLog);\n  if(s.robot&&(s.robot.x>=0||s.robot.lat))robot=s.robot;\n  updDerived();\n  if(LAT0!=null)fitView();\n}).catch(console.error);\n\nconst es=new EventSource(\'/events\');\nes.addEventListener(\'zone\',e=>{\n  const z=JSON.parse(e.data);\n  zones.push(z);zoneTs[z.id]=Date.now();\n  if(zones.length>500)zones.splice(0,zones.length-500);\n  scanFlash[z.id]={t:Date.now(),cx:(z.x1+z.x2)/2,cy:(z.y1+z.y2)/2};\n  addLog(z);requestAnimationFrame(redraw);\n});\nes.addEventListener(\'clear\',()=>{\n  zones=[];zoneTs={};scanFlash={};trail=[];\n  document.getElementById(\'log-list\').innerHTML=\'\';\n  document.getElementById(\'zn-cnt\').textContent=\'0\';\n  setStats({ok:0,sick:0,warn:0});requestAnimationFrame(redraw);\n});\nes.addEventListener(\'robot\',e=>{setRobot(JSON.parse(e.data));});\nes.addEventListener(\'stats\',e=>setStats(JSON.parse(e.data)));\nes.addEventListener(\'nodes\',e=>renderNodes(JSON.parse(e.data)));\nes.addEventListener(\'config\',e=>{\n  const c=JSON.parse(e.data);\n  if(c.field_w_m!=null)FW=c.field_w_m;\n  if(c.field_h_m!=null)FH=c.field_h_m;\n  if(c.rows!=null)ROWS=c.rows;\n  if(c.bearing!=null)BEARING=c.bearing;\n  if(c.lat0!=null)LAT0=c.lat0;\n  if(c.lon0!=null)LON0=c.lon0;\n  if(c.boundary!=null){boundaryGps=c.boundary;}\n  updDerived();fitView();\n});\nes.onerror=()=>{};\n\nrequestAnimationFrame(loop);\n</script>\n</body>\n</html>'


# ── HTTP ──────────────────────────────────────────────────────────────────────
class _Handler(BaseHTTPRequestHandler):
    def log_message(self, *a): pass

    def do_GET(self):
        if self.path in ("/","index.html"):
            b=_HTML.encode()
            self.send_response(200); self.send_header("Content-Type","text/html;charset=utf-8")
            self.send_header("Content-Length",str(len(b))); self.end_headers(); self.wfile.write(b)
        elif self.path=="/state":
            with _lock:
                state={"zones":list(_zones[-100:]),"log":list(_log[:20]),
                       "nodes":dict(_nodes),"robot":dict(_robot),
                       "config":{"rows":ROWS,"field_w_m":FIELD_W_M,
                                 "field_h_m":FIELD_H_M,
                                 "lat0":LAT0,"lon0":LON0,"bearing":BEARING},
                       "boundary":list(_boundary)}
            state["stats"]=_get_stats()
            b=json.dumps(state,ensure_ascii=False).encode()
            self.send_response(200); self.send_header("Content-Type","application/json")
            self.send_header("Access-Control-Allow-Origin","*")
            self.send_header("Content-Length",str(len(b))); self.end_headers(); self.wfile.write(b)
        elif self.path=="/events":
            self.close_connection=True
            self.send_response(200); self.send_header("Content-Type","text/event-stream")
            self.send_header("Cache-Control","no-cache")
            self.send_header("Access-Control-Allow-Origin","*")
            self.end_headers(); self.wfile.flush()
            self.connection.settimeout(25)
            q=queue.Queue(maxsize=100)
            with _client_lock: _client_qs.append(q)
            try:
                while True:
                    try: msg=q.get(timeout=20)
                    except queue.Empty: msg=": hb\n\n"
                    try: self.connection.sendall(msg.encode() if isinstance(msg,str) else msg)
                    except (OSError,TimeoutError): break
            finally:
                with _client_lock:
                    if q in _client_qs: _client_qs.remove(q)
        else: self.send_error(404)

    def do_POST(self):
        global ROWS, FIELD_W_M, FIELD_H_M, LAT0, LON0, BEARING, _boundary
        if self.path=="/config":
            try:
                length=int(self.headers.get("Content-Length",0))
                body=json.loads(self.rfile.read(length))
            except Exception:
                self.send_error(400); return
            with _lock:
                if "field_w_m" in body: FIELD_W_M=float(body["field_w_m"])
                if "field_h_m" in body: FIELD_H_M=float(body["field_h_m"])
                if "rows"      in body: ROWS=int(body["rows"])
                if "lat0"      in body: LAT0=float(body["lat0"])
                if "lon0"      in body: LON0=float(body["lon0"])
                if "bearing"   in body: BEARING=float(body["bearing"])
                if "boundary"  in body:
                    _boundary.clear()
                    _boundary.extend([float(p[0]),float(p[1])] for p in body["boundary"])
            # Recompute robot local coords from GPS with new params
            rlat, rlon = _robot.get("lat"), _robot.get("lon")
            if rlat and rlon:
                rx, ry = wgs84_to_local(rlat, rlon)
                _robot["x"], _robot["y"] = round(rx, 2), round(ry, 2)
            cfg={"field_w_m":FIELD_W_M,"field_h_m":FIELD_H_M,
                 "rows":ROWS,"lat0":LAT0,"lon0":LON0,"bearing":BEARING,
                 "boundary":list(_boundary)}
            _broadcast("config", cfg)
            if rlat and rlon:
                _broadcast("robot", dict(_robot))
            _save_config()
            b=json.dumps(cfg,ensure_ascii=False).encode()
            self.send_response(200)
            self.send_header("Content-Type","application/json")
            self.send_header("Access-Control-Allow-Origin","*")
            self.send_header("Content-Length",str(len(b)))
            self.end_headers(); self.wfile.write(b)
        else:
            self.send_error(404)


class _HTTP(socketserver.ThreadingMixIn, HTTPServer):
    daemon_threads=True; allow_reuse_address=True


def main():
    global ROWS, COLS, FIELD_W_M, FIELD_H_M, LAT0, LON0, _serial_name
    ap=argparse.ArgumentParser()
    src=ap.add_mutually_exclusive_group(required=True)
    src.add_argument("--demo",  action="store_true")
    src.add_argument("--stdin", action="store_true")
    src.add_argument("--port",  metavar="DEV")
    ap.add_argument("--baud",       type=int,   default=DEFAULT_BAUD)
    ap.add_argument("--name",       default="NodeB", help="Имя этого узла (для ACK)")
    ap.add_argument("--rows",       type=int,   default=DEFAULT_ROWS)
    ap.add_argument("--cols",       type=int,   default=DEFAULT_COLS)
    ap.add_argument("--field-w",    type=float, default=FIELD_W_M, metavar="M")
    ap.add_argument("--field-h",    type=float, default=FIELD_H_M, metavar="M")
    ap.add_argument("--lat0",       type=float, default=None)
    ap.add_argument("--lon0",       type=float, default=None)
    ap.add_argument("--web-port",   type=int,   default=WEB_PORT)
    ap.add_argument("--no-browser", action="store_true")
    args=ap.parse_args()

    ROWS=args.rows; COLS=args.cols
    FIELD_W_M=args.field_w; FIELD_H_M=args.field_h
    _serial_name=args.name

    # Загружаем сохранённый конфиг поля; явные CLI-аргументы имеют приоритет
    _load_config()
    if args.lat0 is not None: LAT0=args.lat0
    if args.lon0 is not None: LON0=args.lon0

    if args.demo:
        t=threading.Thread(target=demo_mode,args=(ROWS,COLS),daemon=True)
    elif args.stdin:
        t=threading.Thread(target=stdin_reader,daemon=True)
    else:
        t=threading.Thread(target=serial_reader,args=(args.port,args.baud),daemon=True)
    t.start()

    srv=_HTTP((WEB_HOST,args.web_port),_Handler)
    print(f"[map] http://localhost:{args.web_port}  ({ROWS} рядов, {FIELD_W_M}×{FIELD_H_M}м)")
    if not args.no_browser:
        threading.Timer(0.5,lambda:webbrowser.open(f"http://{WEB_HOST}:{args.web_port}")).start()
    try: srv.serve_forever()
    except KeyboardInterrupt: print("\n[map] Выход."); srv.shutdown()


if __name__=="__main__": main()
