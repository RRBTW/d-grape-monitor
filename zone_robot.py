#!/usr/bin/env python3
"""
zone_robot.py — NodeA: отправка позиции робота и зон болезней через LoRa.

Протокол (совместим с lora_node.py):
  ROBOT  — компактный пакет типа 'C' (base64 WGS84, без framing)
           Формат: from_id(1) + to_id(1) + 'C'(1) + base64(seq_u16 + n=1_u8 + lat_f32+lon_f32+alt_f32)
           Принимает NodeB, отвечает ACK типа 'K'

  ZONE   — фрейм AA55+CRC16, payload: FROM:NodeA|TO:NodeB|ZONE:{seq},{lat1:.6f},{lon1:.6f},{lat2:.6f},{lon2:.6f},{status}[,{disease}]
           NodeB отвечает ACK:{seq} (тот же framing)

  CLEAR  — фрейм AA55+CRC16, payload: FROM:...|TO:...|CLEAR

  FIELD  — фрейм AA55+CRC16, payload: FROM:...|TO:...|FIELD:{lat0:.6f},{lon0:.6f},{width_m:.1f},{height_m:.1f},{rows}
           Отправляется один раз в начале, настраивает дисплей автоматически.

Запуск:
  python3 zone_robot.py --port /dev/ttyUSB0 --dest NodeB
"""

import argparse, base64, json, math, os, random, re, serial, struct, sys, threading, time

# ── Константы ──────────────────────────────────────────────────────────────────
START_MARKER   = b"\xAA\x55"
INTER_PKT_GAP  = 0.005   # 5 мс = граница пакета E32
RF_MS_PER_BYTE = 3       # мс/байт RF airtime
ACK_TIMEOUT    = 5.0     # с — ждём ACK на ZONE пакет
ACK_RETRIES    = 3

DEMO_DISEASES = [
    "powdery_mildew", "rust", "leaf_spot",
    "blight", "anthracnose", "mosaic_virus", "downy_mildew",
]

DEFAULT_ROWS   = 55
DEFAULT_FW     = 350.0    # ширина поля (м)
DEFAULT_FH     = 450.0    # длина рядов (м)
DEFAULT_LAT0   = 44.710875 # широта начала поля
DEFAULT_LON0   = 37.607814 # долгота начала поля
DEFAULT_ALT0   = 120.0    # высота (м)
ROW_RATIO      = 1.0

_CONFIG_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "vineyard_config.json")


# ── Конфиг поля ────────────────────────────────────────────────────────────────
def _load_config() -> dict:
    """Читает vineyard_config.json рядом со скриптом; возвращает dict или {}."""
    if not os.path.exists(_CONFIG_FILE):
        return {}
    try:
        with open(_CONFIG_FILE) as f:
            d = json.load(f)
        print(f"[robot] Конфиг: ({d.get('lat0'):.5f}°N, {d.get('lon0'):.5f}°E)"
              f"  {d.get('field_w_m')}×{d.get('field_h_m')}м"
              f"  {d.get('rows')}р  {d.get('bearing')}°"
              f"  граница: {len(d.get('boundary') or [])} точек")
        return d
    except Exception as e:
        print(f"[robot] Ошибка чтения конфига: {e}")
        return {}


# ── Полигон поля ────────────────────────────────────────────────────────────────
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


def _boundary_to_local(boundary_gps: list,
                        lat0: float, lon0: float, bearing: float) -> list:
    """Конвертирует GPS-точки границы в локальные метры поля."""
    b = math.radians(bearing)
    cos_lat = math.cos(math.radians(lat0))
    result = []
    for lat, lon in boundary_gps:
        north = (lat - lat0) * 111320.0
        east  = (lon - lon0) * 111320.0 * cos_lat
        xm = -north * math.sin(b) + east * math.cos(b)
        ym =  north * math.cos(b) + east * math.sin(b)
        result.append((xm, ym))
    return result


# ── CRC-16 (CCITT) ─────────────────────────────────────────────────────────────
def _crc16(data: bytes) -> int:
    crc = 0xFFFF
    for b in data:
        crc ^= b << 8
        for _ in range(8):
            crc = ((crc << 1) ^ 0x1021) if (crc & 0x8000) else (crc << 1)
            crc &= 0xFFFF
    return crc


# ── Построение фрейма AA55+CRC ──────────────────────────────────────────────────
def _build_frame(from_name: str, to_name: str, text: str) -> bytes:
    payload = f"FROM:{from_name}|TO:{to_name}|{text}".encode()
    return (START_MARKER
            + struct.pack(">H", len(payload))
            + payload
            + struct.pack(">H", _crc16(payload)))


# ── Задержка на RF airtime ──────────────────────────────────────────────────────
def _rf_wait(written: int, baud: int):
    uart_ms = written * 10 / baud * 1000
    rf_ms   = written * RF_MS_PER_BYTE
    time.sleep((uart_ms + rf_ms) / 1000 + INTER_PKT_GAP)


# ── Конвертация локальных метров → WGS84 (с учётом угла поля) ──────────────────
def _to_wgs84(x_m: float, y_m: float,
              lat0: float, lon0: float, alt0: float,
              bearing: float = 0.0) -> tuple:
    b     = math.radians(bearing)
    north = y_m * math.cos(b) - x_m * math.sin(b)
    east  = y_m * math.sin(b) + x_m * math.cos(b)
    lat   = lat0 + north / 111320.0
    lon   = lon0 + east  / (math.cos(math.radians(lat0)) * 111320.0)
    return lat, lon, alt0


# ── ACK-слушатель ───────────────────────────────────────────────────────────────
_ack_event    = threading.Event()
_ack_last_seq = -1
_ack_lock     = threading.Lock()

def _ack_listener(ser: serial.Serial):
    """Читает входящие фреймы и сигналит _ack_event при получении ACK:{seq}."""
    buf = bytearray()
    last_rx = time.monotonic()
    while True:
        try:
            w = ser.in_waiting
            if w:
                buf.extend(ser.read(w))
                last_rx = time.monotonic()
            elif buf and (time.monotonic() - last_rx) > INTER_PKT_GAP:
                raw = bytes(buf); buf.clear()
                _try_parse_ack(raw)
            else:
                time.sleep(0.001)
        except Exception:
            time.sleep(0.1)

def _try_parse_ack(raw: bytes):
    global _ack_last_seq
    print(f"[robot] RX {len(raw)}B: {raw[:16].hex()}", flush=True)

    # Compact K-packet (no framing)
    if len(raw) >= 3 and chr(raw[2]) == 'K':
        try:
            b64 = raw[3:].decode()
            data = base64.b64decode(b64 + "==")
            seq = struct.unpack_from(">H", data)[0]
            with _ack_lock: _ack_last_seq = seq
            _ack_event.set()
            print(f"[robot] ← ACK (compact) #{seq}")
            return
        except Exception:
            pass

    # AA55-framed packet — may have a Fixed-mode address prefix before the marker
    idx = raw.find(START_MARKER)
    if idx < 0:
        return
    raw = raw[idx:]
    if len(raw) < 6: return
    plen = struct.unpack(">H", raw[2:4])[0]
    if len(raw) < 4 + plen + 2: return
    payload = raw[4:4 + plen]
    crc_recv = struct.unpack(">H", raw[4+plen:4+plen+2])[0]
    if _crc16(payload) != crc_recv: return
    try:
        text = payload.decode()
        m = re.search(r"ACK:(\d+)", text)
        if m:
            seq = int(m.group(1))
            with _ack_lock: _ack_last_seq = seq
            _ack_event.set()
            print(f"[robot] ← ACK #{seq}")
    except Exception:
        pass


# ── Отправка текстового фрейма ──────────────────────────────────────────────────
def _send_text(ser: serial.Serial, baud: int,
               from_name: str, to_name: str, text: str) -> bool:
    frame = _build_frame(from_name, to_name, text)
    try:
        written = ser.write(frame); ser.flush()
        _rf_wait(written, baud)
        return True
    except serial.SerialException as e:
        print(f"[robot] ОШИБКА текст: {e}", file=sys.stderr)
        return False


# ── Отправка позиции робота (compact 'C', WGS84) ───────────────────────────────
def _send_robot_compact(ser: serial.Serial, baud: int,
                        from_id: str, to_id: str,
                        seq: int, lat: float, lon: float, alt: float) -> bool:
    raw = struct.pack(">HBfff", seq & 0xFFFF, 1, lat, lon, alt)
    b64 = base64.b64encode(raw).decode()
    pkt = f"{from_id}{to_id}C{b64}".encode()
    try:
        written = ser.write(pkt); ser.flush()
        _rf_wait(written, baud)
        return True
    except serial.SerialException as e:
        print(f"[robot] ОШИБКА compact: {e}", file=sys.stderr)
        return False


# ── Отправка ZONE с ожиданием ACK ──────────────────────────────────────────────
def _send_zone(ser: serial.Serial, baud: int,
               from_name: str, to_name: str, seq: int,
               lat1: float, lon1: float, lat2: float, lon2: float,
               status: str, disease: str = "") -> bool:
    msg = f"ZONE:{seq},{lat1:.6f},{lon1:.6f},{lat2:.6f},{lon2:.6f},{status}"
    if disease: msg += f",{disease}"

    frame = _build_frame(from_name, to_name, msg)
    for attempt in range(1, ACK_RETRIES + 1):
        _ack_event.clear()
        try:
            written = ser.write(frame); ser.flush()
            _rf_wait(written, baud)
        except serial.SerialException as e:
            print(f"[robot] ОШИБКА zone: {e}", file=sys.stderr)
            return False

        if _ack_event.wait(timeout=ACK_TIMEOUT):
            with _ack_lock:
                ok = (_ack_last_seq == seq)
            if ok:
                return True
            # Чужой ACK — продолжаем ждать (не считаем попытку)
            continue
        print(f"[robot] ✗ Нет ACK для ZONE #{seq} (попытка {attempt}/{ACK_RETRIES})")

    return False


# ── Основной цикл ──────────────────────────────────────────────────────────────
def run(ser: serial.Serial, baud: int,
        name: str, dest: str, rows: int,
        field_w: float, field_h: float,
        lat0: float, lon0: float, alt0: float,
        bearing: float = 0.0,
        boundary_gps: list = None):

    row_w   = field_w / (rows + (rows - 1) / ROW_RATIO)
    path_w  = row_w / ROW_RATIO
    to_id   = dest[-1].upper()

    # Конвертируем границу в локальные метры (если задана)
    poly = _boundary_to_local(boundary_gps, lat0, lon0, bearing) \
           if boundary_gps and len(boundary_gps) >= 3 else None

    # Шаг: 1/12 высоты полигона или поля; x_off сдвигает ряды на левый край полигона
    if poly:
        xs_all = [pt[0] for pt in poly]
        ys_all = [pt[1] for pt in poly]
        x_off  = min(xs_all)
        h_ref  = max(ys_all) - min(ys_all)
    else:
        x_off  = 0.0
        h_ref  = field_h
    STEP_M      = max(4.0, h_ref / 36)
    ZONE_HALF_M = STEP_M * 1.5

    def rx1(r): return x_off + r * (row_w + path_w)
    def rx2(r): return rx1(r) + row_w
    def rcx(r): return rx1(r) + row_w + path_w * 0.5

    print(f"[robot] Старт: {rows} рядов, {field_w}×{field_h}м")
    print(f"[robot] Исток: ({lat0:.5f}°N, {lon0:.5f}°E), высота {alt0:.0f}м")
    if poly:
        print(f"[robot] Полигон: {len(poly)} точек, h_ref={h_ref:.0f}м, шаг={STEP_M:.1f}м")
    print(f"[robot] {name} → {dest}.  Ctrl+C — стоп.")

    field_msg = (f"FIELD:{lat0:.6f},{lon0:.6f},"
                 f"{field_w:.1f},{field_h:.1f},{rows},{bearing:.1f}")
    _send_text(ser, baud, name, dest, field_msg)
    time.sleep(0.3)

    zone_seq  = 0
    robot_seq = 0

    while True:
        _send_text(ser, baud, name, dest, field_msg)
        time.sleep(0.1)
        _send_text(ser, baud, name, dest, "CLEAR")
        time.sleep(0.3)

        p      = 0
        prev_x = None
        prev_y = None

        while p < rows // 2:
            left      = p * 2
            right     = min(p * 2 + 1, rows - 1)
            direction = 1 if p % 2 == 0 else -1
            rx_m      = rcx(left)

            # Обрезаем ряд по контуру поля
            if poly:
                y_lo, y_hi = _poly_y_range(rx_m, poly)
                if y_lo is None:
                    p += 1; continue
                y_lo = max(0.0, y_lo)
                y_hi = min(field_h, y_hi)
                if y_hi - y_lo < STEP_M:
                    p += 1; continue
            else:
                y_lo, y_hi = 0.0, field_h

            y_start = y_lo if direction == 1 else y_hi

            # Разворот от конца предыдущего ряда к началу текущего
            if prev_x is not None:
                dist   = math.hypot(rx_m - prev_x, y_start - prev_y)
                n_turn = max(3, int(dist / STEP_M) + 1)
                for s in range(1, n_turn + 1):
                    t  = s / n_turn
                    tx = prev_x + (rx_m    - prev_x) * t
                    ty = prev_y + (y_start - prev_y) * t
                    la, lo, al = _to_wgs84(tx, ty, lat0, lon0, alt0, bearing)
                    robot_seq = (robot_seq + 1) & 0xFFFF
                    _send_robot_compact(ser, baud, name[0].upper(), to_id,
                                        robot_seq, la, lo, al)
                    time.sleep(0.12)
                print(f"[robot] ↩ Р{left+1}  разворот {n_turn} шагов")

            # Проход вдоль ряда
            y_m = y_start
            while (direction == 1 and y_m <= y_hi) or \
                  (direction == -1 and y_m >= y_lo):
                time.sleep(random.uniform(0.30, 0.70))

                lat, lon, alt = _to_wgs84(rx_m, y_m, lat0, lon0, alt0, bearing)
                robot_seq = (robot_seq + 1) & 0xFFFF
                ok = _send_robot_compact(ser, baud, name[0].upper(), to_id,
                                         robot_seq, lat, lon, alt)
                dir_sym = "↓" if direction > 0 else "↑"
                print(f"[robot] {'✓' if ok else '✗'} ROBOT #{robot_seq}"
                      f"  ({lat:.5f}°N, {lon:.5f}°E)  y={y_m:.1f}м  {dir_sym}")

                if random.random() < 0.20:
                    y1_m = max(y_lo, y_m - ZONE_HALF_M)
                    y2_m = min(y_hi, y_m + ZONE_HALF_M)
                    r1, r2 = random.choice([
                        (left, left), (left, right), (right, right)
                    ])
                    x1_m, x2_m = rx1(r1), rx2(r2)
                    lat1, lon1, _ = _to_wgs84(x1_m, y1_m, lat0, lon0, alt0, bearing)
                    lat2, lon2, _ = _to_wgs84(x2_m, y2_m, lat0, lon0, alt0, bearing)
                    status  = random.choice(["sick", "sick", "sick", "warn"])
                    disease = random.choice(DEMO_DISEASES) if status == "sick" else ""
                    zone_seq = (zone_seq + 1) & 0xFFFF
                    ok = _send_zone(ser, baud, name, dest, zone_seq,
                                    lat1, lon1, lat2, lon2, status, disease)
                    lbl = f"R{r1+1}" if r1 == r2 else f"R{r1+1}-R{r2+1}"
                    print(f"[robot] {'✓' if ok else '✗'} ZONE #{zone_seq}"
                          f"  {lbl}  y={y1_m:.0f}–{y2_m:.0f}м  {status}  {disease or '—'}")

                y_m += STEP_M * direction

            prev_x = rx_m
            prev_y = y_hi if direction == 1 else y_lo
            p += 1


# ── Точка входа ────────────────────────────────────────────────────────────────
def main():
    ap = argparse.ArgumentParser(description="LoRa zone robot (NodeA, WGS84)")
    ap.add_argument("--port",    default="/dev/ttyUSB0", help="Порт LoRa модуля")
    ap.add_argument("--baud",    type=int,   default=115200)
    ap.add_argument("--name",    default="NodeA",  help="Имя этого узла")
    ap.add_argument("--dest",    default="NodeB",  help="Имя получателя")
    ap.add_argument("--rows",    type=int,   default=None)
    ap.add_argument("--field-w", type=float, default=None,  metavar="M")
    ap.add_argument("--field-h", type=float, default=None,  metavar="M")
    ap.add_argument("--lat0",    type=float, default=None,  metavar="DEG")
    ap.add_argument("--lon0",    type=float, default=None,  metavar="DEG")
    ap.add_argument("--alt0",    type=float, default=DEFAULT_ALT0, metavar="M")
    ap.add_argument("--bearing", type=float, default=None,  metavar="DEG",
                    help="Угол поля (°, по часовой от севера)")
    args = ap.parse_args()

    # Загружаем сохранённый конфиг; явные CLI-аргументы перекрывают его
    cfg = _load_config()
    rows       = args.rows    or cfg.get("rows",      DEFAULT_ROWS)
    field_w    = args.field_w or cfg.get("field_w_m", DEFAULT_FW)
    field_h    = args.field_h or cfg.get("field_h_m", DEFAULT_FH)
    lat0       = args.lat0    or cfg.get("lat0",      DEFAULT_LAT0)
    lon0       = args.lon0    or cfg.get("lon0",      DEFAULT_LON0)
    alt0       = args.alt0
    bearing    = args.bearing if args.bearing is not None else cfg.get("bearing", 0.0)
    boundary   = cfg.get("boundary") or []

    print(f"[robot] Открываю {args.port} @ {args.baud}...")
    try:
        ser = serial.Serial(
            port=args.port, baudrate=args.baud,
            bytesize=serial.EIGHTBITS, parity=serial.PARITY_NONE,
            stopbits=serial.STOPBITS_ONE, timeout=0.05, write_timeout=2.0,
        )
    except serial.SerialException as e:
        print(f"[robot] ОШИБКА: {e}", file=sys.stderr)
        sys.exit(1)

    ser.setDTR(False)
    ser.setRTS(False)
    ser.reset_input_buffer()
    ser.reset_output_buffer()
    time.sleep(2.0)

    t = threading.Thread(target=_ack_listener, args=(ser,), daemon=True, name="ACK-RX")
    t.start()

    try:
        run(ser, args.baud, args.name, args.dest,
            rows, field_w, field_h, lat0, lon0, alt0, bearing,
            boundary_gps=boundary)
    except KeyboardInterrupt:
        print("\n[robot] Стоп.")
    finally:
        ser.close()
        print("[robot] Порт закрыт.")


if __name__ == "__main__":
    main()
