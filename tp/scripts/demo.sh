#!/usr/bin/env bash
# Guided demo of the whole system on one machine.
#
# Starts 4 payment processors and 2 stations, then drives a client through:
#   1. renting a bike at station 1 (rental saga + 2PC-replicated payment)
#   2. riding to station 2 and returning it there (cross-station return)
#   3. killing the payment leader and watching the Bully election pick a new one
#   4. renting again, now paid through the new leader
#
# Usage: scripts/demo.sh            (from the tp folder, after `cargo build`)
#        docker compose up --build  (from the repo root, no Rust needed)

set -u

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${BIN:-$ROOT/target/debug}"
CFG="$ROOT/src/bin"
LOGDIR="$(mktemp -d)"

export TOKEN_SECRET="${TOKEN_SECRET:-demo-secret}"
export PROCESADOR_PAGOS_ADDRS="${PROCESADOR_PAGOS_ADDRS:-127.0.0.1:9091,127.0.0.1:9092,127.0.0.1:9093,127.0.0.1:9094}"

BOLD=$'\e[1m'; CYAN=$'\e[36m'; DIM=$'\e[2m'; RESET=$'\e[0m'

declare -A PIDS FIFO OUT
HOLDERS=()

for b in procesador_pagos sede cliente; do
    [[ -x "$BIN/$b" ]] || { echo "Missing $BIN/$b. Build first: (cd \"$ROOT\" && cargo build)"; exit 1; }
done

start() {  # start <bin> <config relative to src/bin> <label>
    local fifo="$LOGDIR/$3.in"
    mkfifo "$fifo"
    sleep 100000 > "$fifo" &
    HOLDERS+=($!)
    ( cd "$ROOT" && exec "$BIN/$1" "$CFG/$2" ) < "$fifo" > "$LOGDIR/$3.out" 2>&1 &
    PIDS[$3]=$!
    FIFO[$3]="$fifo"
    OUT[$3]="$LOGDIR/$3.out"
    echo "  ${DIM}started $3 (pid ${PIDS[$3]})${RESET}"
}

stop() { [[ -n "${PIDS[$1]:-}" ]] && kill "${PIDS[$1]}" 2>/dev/null; unset 'PIDS[$1]'; }

cleanup() {
    for id in "${!PIDS[@]}"; do kill "${PIDS[$id]}" 2>/dev/null; done
    for h in "${HOLDERS[@]:-}"; do kill "$h" 2>/dev/null; done
}
trap cleanup EXIT

# send <label> <command>: type a command into a process CLI and show what it printed back.
send() {
    local before; before=$(wc -l < "${OUT[$1]}")
    echo "${CYAN}$1>${RESET} $2"
    echo "$2" > "${FIFO[$1]}"
    sleep "${3:-1.5}"
    tail -n +"$((before + 1))" "${OUT[$1]}" | sed 's/\x1b\[[0-9;]*m//g' | grep -vE '^\s*$|^ ' | sed 's/^/    /'
}

step() { echo; echo "${BOLD}== $1${RESET}"; }

show_log() {  # show_log <file> <regex>
    grep -hE "$2" "$1" 2>/dev/null | sed 's/^/    /'
}

rm -f "$ROOT"/estado_sede_*.json "$ROOT"/estado_procesador_*.json "$ROOT"/estado_cliente_*.json
rm -rf "$ROOT/logs"

if [[ -x "$BIN/dashboard" ]]; then
    "$BIN/dashboard" "${DASHBOARD_ADDR:-127.0.0.1:8000}" > "$LOGDIR/dashboard.out" 2>&1 &
    PIDS[dashboard]=$!
    echo "${BOLD}Live dashboard: http://localhost:8000${RESET} (open it now to watch the demo)"
    [[ "${DEMO_KEEP:-0}" == "1" ]] && sleep 10
fi

step "Starting the payment cluster: 4 nodes, the highest id wins the Bully election"
start procesador_pagos procesador_pagos/lider.json proc1
start procesador_pagos procesador_pagos/replica.json proc2
start procesador_pagos procesador_pagos/replica3.json proc3
start procesador_pagos procesador_pagos/replica4.json proc4
sleep 5
show_log "$ROOT/logs/procesador4.log" "Gane la eleccion"

step "Starting two stations; they find each other through UDP heartbeats"
start sede sede/sede1.json station1
start sede sede/sede2.json station2
sleep 4
start cliente cliente/cliente.json client
sleep 1

step "1. Rent a bike at station 1 (saga: reserve slot -> pre-authorize payment -> confirm)"
send client "mover 30.6037 40.3816"
send client "conectar_sede 1"
send client "solicitar_bici" 3

step "2. Ride to station 2 and return the bike there"
send client "mover 80.6090 100.3920"
send client "conectar_sede 2"
send client "devolver_bici" 3
echo "  station 2 validated the rental token on its own, then told station 1:"
show_log "$ROOT/logs/sede2.log" "notificar devolucion"
show_log "$ROOT/logs/sede1.log" "notificaci.{1,2}n de devoluci"

step "3. Kill the payment leader (node 4)"
stop proc4
echo "  waiting ~25s for the replicas to notice and run a Bully election..."
sleep 25
show_log "$ROOT/logs/procesador3.log" "Gane la eleccion" | tail -1
show_log "$ROOT/logs/procesador2.log" "nuevo lider es 3"

step "4. Rent again; the payment now goes through the new leader"
send client "conectar_sede 2"
send client "solicitar_bici" 3
send client "ver_dinero"

echo
echo "${BOLD}Done.${RESET} Full process output is in $LOGDIR, node logs in $ROOT/logs."
if [[ "${DEMO_KEEP:-0}" == "1" ]]; then
    echo "The cluster keeps running so you can explore the dashboard at http://localhost:8000. Ctrl-C to stop."
    while true; do sleep 3600; done
fi
