#!/usr/bin/env bash
# Запуск системы мониторинга виноградника
# NodeA (/dev/ttyUSB0) — робот   →  NodeB (/dev/ttyUSB1) — база + веб-карта

set -e
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WEB_PORT=${WEB_PORT:-8086}
NODE_A_PORT=${NODE_A_PORT:-/dev/ttyUSB0}
NODE_B_PORT=${NODE_B_PORT:-/dev/ttyUSB1}
BAUD=${BAUD:-115200}

# ── Цвета ──────────────────────────────────────────────────────────────────
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; NC='\033[0m'

info()  { echo -e "${GREEN}[launch]${NC} $*"; }
warn()  { echo -e "${YELLOW}[launch]${NC} $*"; }
error() { echo -e "${RED}[launch]${NC} $*"; }

# ── Аргументы ──────────────────────────────────────────────────────────────
MODE="real"          # real | demo | nodeb | nodea
while [[ $# -gt 0 ]]; do
    case "$1" in
        --demo)     MODE="demo"  ;;
        --nodeb)    MODE="nodeb" ;;   # только NodeB (без робота)
        --nodea)    MODE="nodea" ;;   # только NodeA (робот)
        --port-a)   NODE_A_PORT="$2"; shift ;;
        --port-b)   NODE_B_PORT="$2"; shift ;;
        --baud)     BAUD="$2";        shift ;;
        --web-port) WEB_PORT="$2";    shift ;;
        -h|--help)
            echo "Использование: ./launch.sh [ОПЦИИ]"
            echo ""
            echo "  --demo          демо-режим (без физических LoRa-модулей)"
            echo "  --nodeb         запустить только NodeB (веб-сервер)"
            echo "  --nodea         запустить только NodeA (робот)"
            echo "  --port-a PORT   порт NodeA (по умолч.: /dev/ttyUSB0)"
            echo "  --port-b PORT   порт NodeB (по умолч.: /dev/ttyUSB1)"
            echo "  --baud BAUD     скорость (по умолч.: 115200)"
            echo "  --web-port PORT веб-порт NodeB (по умолч.: 8086)"
            exit 0
            ;;
        *) error "Неизвестный аргумент: $1"; exit 1 ;;
    esac
    shift
done

# ── Проверка зависимостей ──────────────────────────────────────────────────
if ! python3 -c "import serial, flask" 2>/dev/null; then
    warn "Не найдены зависимости. Устанавливаю..."
    pip3 install pyserial flask --quiet
fi

# ── Очистка старых процессов ───────────────────────────────────────────────
cleanup() {
    info "Остановка процессов..."
    [[ -n "$PID_B" ]] && kill "$PID_B" 2>/dev/null
    [[ -n "$PID_A" ]] && kill "$PID_A" 2>/dev/null
    wait 2>/dev/null
    info "Готово."
}
trap cleanup EXIT INT TERM

kill_old() {
    pkill -f "disease_map.py"  2>/dev/null || true
    pkill -f "zone_robot.py"   2>/dev/null || true
    sleep 0.5
    lsof -ti:"$WEB_PORT" | xargs kill -9 2>/dev/null || true
    sleep 0.5
}
kill_old

# ── Запуск ─────────────────────────────────────────────────────────────────
LOG_B="/tmp/vineyard_nodeb.log"
LOG_A="/tmp/vineyard_nodea.log"

if [[ "$MODE" == "demo" ]]; then
    info "Режим: ДЕМО  (порты не используются)"
    python3 -u "$SCRIPT_DIR/disease_map.py" \
        --demo --web-port "$WEB_PORT" \
        >> "$LOG_B" 2>&1 &
    PID_B=$!
    info "NodeB (демо) PID=$PID_B  лог: $LOG_B"

elif [[ "$MODE" == "nodeb" ]]; then
    info "Режим: только NodeB  порт=$NODE_B_PORT"
    python3 -u "$SCRIPT_DIR/disease_map.py" \
        --port "$NODE_B_PORT" --baud "$BAUD" \
        --name NodeB --web-port "$WEB_PORT" \
        >> "$LOG_B" 2>&1 &
    PID_B=$!
    info "NodeB PID=$PID_B  лог: $LOG_B"

elif [[ "$MODE" == "nodea" ]]; then
    info "Режим: только NodeA  порт=$NODE_A_PORT"
    python3 -u "$SCRIPT_DIR/zone_robot.py" \
        --port "$NODE_A_PORT" --baud "$BAUD" \
        --name NodeA --dest NodeB \
        >> "$LOG_A" 2>&1 &
    PID_A=$!
    info "NodeA PID=$PID_A  лог: $LOG_A"

else
    info "Режим: РЕАЛЬНОЕ ЖЕЛЕЗО"
    info "  NodeB ← $NODE_B_PORT @ $BAUD  →  http://localhost:$WEB_PORT"
    info "  NodeA ← $NODE_A_PORT @ $BAUD"

    python3 -u "$SCRIPT_DIR/disease_map.py" \
        --port "$NODE_B_PORT" --baud "$BAUD" \
        --name NodeB --web-port "$WEB_PORT" \
        >> "$LOG_B" 2>&1 &
    PID_B=$!
    info "NodeB PID=$PID_B  лог: $LOG_B"

    sleep 2

    python3 -u "$SCRIPT_DIR/zone_robot.py" \
        --port "$NODE_A_PORT" --baud "$BAUD" \
        --name NodeA --dest NodeB \
        >> "$LOG_A" 2>&1 &
    PID_A=$!
    info "NodeA PID=$PID_A  лог: $LOG_A"
fi

# ── Ожидание готовности веб-сервера ───────────────────────────────────────
if [[ "$MODE" != "nodea" ]]; then
    info "Жду веб-сервер на порту $WEB_PORT..."
    for i in $(seq 1 20); do
        if curl -s "http://localhost:$WEB_PORT/state" > /dev/null 2>&1; then
            info "Карта доступна: http://localhost:$WEB_PORT"
            break
        fi
        sleep 0.5
    done
fi

echo ""
info "Логи:"
info "  NodeB: tail -f $LOG_B"
[[ -n "$PID_A" ]] && info "  NodeA: tail -f $LOG_A"
echo ""
info "Нажмите Ctrl+C для остановки."

# ── Ожидание ──────────────────────────────────────────────────────────────
wait
