#!/usr/bin/env python3
"""Chaos test: run the real cluster under load while killing and restarting nodes,
then check that the system ended in a consistent state.

What it does
  * starts 4 payment processors and 3 stations, each station seeded with known bikes
  * runs several clients that keep renting at one station and returning at another
  * meanwhile a "nemesis" kills the payment leader, kills random processors and
    stations, and takes stations offline, restarting/healing them later
  * at the end it heals everything, lets the system settle, and checks invariants

Invariants
  1. No bike is in two places at once (two slots, or a slot and a client).
  2. No bike is lost: every bike we seeded is in a slot or in a client's hands.
  3. Every processor ends with the same payment ledger (same ids, same pago_id).
  4. No payment request is recorded twice in a ledger.
  5. No 2PC transaction is left prepared or in flight once the cluster is healed.

Usage (from the tp folder, after `cargo build`):
    python3 scripts/chaos.py [--seed N] [--duration SECONDS] [--clients N]
Exit code 0 means every invariant held.
"""

import argparse
import json
import os
import random
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BIN = Path(os.environ.get("BIN", ROOT / "target" / "debug"))
CFG = ROOT / "src" / "bin"

PROCESSORS = {1: "lider.json", 2: "replica.json", 3: "replica3.json", 4: "replica4.json"}
STATIONS = {1: (30.6037, 40.3816), 2: (80.6090, 100.3920), 3: (-34.6150, -58.4000)}
SLOTS_PER_STATION = 20
BIKES_PER_STATION = 12

ANSI = re.compile(r"\x1b\[[0-9;]*m")


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


class Node:
    """A running binary whose CLI we drive through stdin."""

    def __init__(self, label, binary, config, logdir):
        self.label, self.binary, self.config = label, binary, config
        self.out_path = logdir / f"{label}.out"
        self.proc = None
        self.lock = threading.Lock()

    def start(self):
        out = open(self.out_path, "a")
        self.proc = subprocess.Popen(
            [str(BIN / self.binary), str(self.config)],
            cwd=ROOT, stdin=subprocess.PIPE, stdout=out, stderr=subprocess.STDOUT,
            text=True, env=os.environ.copy(),
        )

    def alive(self):
        return self.proc is not None and self.proc.poll() is None

    def kill(self):
        if self.alive():
            self.proc.send_signal(signal.SIGKILL)
            self.proc.wait()

    def send(self, line):
        with self.lock:
            if not self.alive():
                return False
            try:
                self.proc.stdin.write(line + "\n")
                self.proc.stdin.flush()
                return True
            except (BrokenPipeError, OSError):
                return False

    def output(self):
        try:
            return ANSI.sub("", self.out_path.read_text(errors="replace"))
        except FileNotFoundError:
            return ""


class Client(threading.Thread):
    """Rents at a random station, rides a few seconds, returns at another one."""

    def __init__(self, node, rng, stop):
        super().__init__(daemon=True)
        self.node, self.rng, self.stop = node, rng, stop
        self.stats = Counter()

    def wait_for(self, pattern, since, timeout):
        deadline = time.time() + timeout
        while time.time() < deadline and not self.stop.is_set():
            text = self.node.output()[since:]
            m = re.search(pattern, text)
            if m:
                return m
            time.sleep(0.2)
        return None

    def go_to(self, station):
        x, y = STATIONS[station]
        self.node.send(f"mover {x} {y}")
        mark = len(self.node.output())
        self.node.send(f"conectar_sede {station}")
        return self.wait_for(r"Conectado a sede|Error:", mark, 5) is not None

    def run(self):
        holding = False
        while not self.stop.is_set():
            if not self.node.alive():
                return
            if not holding:
                station = self.rng.choice(list(STATIONS))
                self.go_to(station)
                mark = len(self.node.output())
                self.node.send("solicitar_bici")
                m = self.wait_for(r"Alquiler confirmado|Alquiler rechazado|Error:|Ya tenes una bici", mark, 20)
                if m and m.group(0) in ("Alquiler confirmado", "Ya tenes una bici"):
                    holding = True
                    self.stats["rented"] += 1
                else:
                    self.stats["rent_failed"] += 1
                    time.sleep(1)
            else:
                time.sleep(self.rng.uniform(1, 5))
                station = self.rng.choice(list(STATIONS))
                self.go_to(station)
                mark = len(self.node.output())
                self.node.send("devolver_bici")
                m = self.wait_for(r"Devolucion exitosa|Devolucion rechazada|Error:|No tengo bici", mark, 20)
                if m and m.group(0) in ("Devolucion exitosa", "No tengo bici"):
                    holding = False
                    self.stats["returned"] += 1
                else:
                    self.stats["return_failed"] += 1
                    time.sleep(1)


class Cluster:
    def __init__(self, logdir, n_clients, seed):
        self.logdir = logdir
        self.procs = {i: Node(f"proc{i}", "procesador_pagos", CFG / "procesador_pagos" / c, logdir)
                      for i, c in PROCESSORS.items()}
        self.stations = {}
        for i in STATIONS:
            cfg = logdir / f"sede{i}.json"
            x, y = STATIONS[i]
            cfg.write_text(json.dumps({"id": i, "coord_x": x, "coord_y": y}))
            self.stations[i] = Node(f"sede{i}", "sede", cfg, logdir)
        self.clients = {}
        sedes = [{"sede_id": i, "coord_x": x, "coord_y": y} for i, (x, y) in STATIONS.items()]
        for k in range(n_clients):
            cid = 500 + k
            cfg = logdir / f"cliente{cid}.json"
            x, y = STATIONS[1]
            cfg.write_text(json.dumps({"cliente_id": cid, "coord_x": x, "coord_y": y,
                                       "dinero": 1_000_000.0, "sedes": sedes}))
            self.clients[cid] = Node(f"cliente{cid}", "cliente", cfg, logdir)
        self.seeded_bikes = set()
        self.rng = random.Random(seed)

    def clean_state(self):
        for pattern in ("estado_sede_*.json", "estado_procesador_*.json", "estado_cliente_*.json"):
            for f in ROOT.glob(pattern):
                f.unlink()
        shutil.rmtree(ROOT / "logs", ignore_errors=True)

    def seed_stations(self):
        """Write each station's snapshot up front so we know exactly which bikes exist."""
        for i in STATIONS:
            slots = []
            for s in range(1, SLOTS_PER_STATION + 1):
                if s <= BIKES_PER_STATION:
                    bike = f"{i}-{s}"
                    self.seeded_bikes.add(bike)
                    slots.append({"Disponible": {"bici_id": bike}})
                else:
                    slots.append("Vacio")
            snapshot = {"slots": slots, "pending_reservas": [], "alquileres_activos": [],
                        "devoluciones_recibidas": [], "pagos_pendientes": [],
                        "notificaciones_pendientes": []}
            (ROOT / f"estado_sede_{i}.json").write_text(json.dumps(snapshot))

    def stop_all(self):
        for n in [*self.clients.values(), *self.stations.values(), *self.procs.values()]:
            n.kill()

    def leader(self):
        """Best guess of the current payment leader, from the processors' own logs."""
        best = None
        for i, node in self.procs.items():
            if not node.alive():
                continue
            path = ROOT / "logs" / f"procesador{i}.log"
            try:
                lines = path.read_text(errors="replace").splitlines()
            except FileNotFoundError:
                continue
            role = None
            for line in lines:
                if "me proclamo LIDER" in line:
                    role = "leader"
                elif "el nuevo lider es" in line or "lo adopto como mi lider" in line or "me subordino" in line:
                    role = "replica"
            if role == "leader":
                best = i
        return best


def nemesis(cluster, stop, events):
    rng = cluster.rng
    down_until = {}
    while not stop.is_set():
        time.sleep(rng.uniform(4, 9))
        if stop.is_set():
            break
        now = time.time()
        for key, (until, action) in list(down_until.items()):
            if now >= until:
                action()
                events.append(f"heal {key}")
                log(f"nemesis: heal {key}")
                del down_until[key]

        down_procs = sum(1 for k in down_until if k.startswith("proc"))
        choice = rng.choice(["kill_leader", "kill_proc", "kill_station", "offline_station", "nothing"])
        if choice == "kill_leader" and down_procs < 2:
            leader = cluster.leader()
            if leader and f"proc{leader}" not in down_until:
                node = cluster.procs[leader]
                node.kill()
                down_until[f"proc{leader}"] = (now + rng.uniform(5, 25), node.start)
                events.append(f"kill leader proc{leader}")
                log(f"nemesis: kill payment leader proc{leader}")
        elif choice == "kill_proc" and down_procs < 2:
            i = rng.choice(list(cluster.procs))
            if f"proc{i}" not in down_until:
                node = cluster.procs[i]
                node.kill()
                down_until[f"proc{i}"] = (now + rng.uniform(5, 25), node.start)
                events.append(f"kill proc{i}")
                log(f"nemesis: kill proc{i}")
        elif choice == "kill_station":
            i = rng.choice(list(cluster.stations))
            if f"sede{i}" not in down_until and f"offline{i}" not in down_until:
                node = cluster.stations[i]
                node.kill()
                down_until[f"sede{i}"] = (now + rng.uniform(3, 12), node.start)
                events.append(f"kill sede{i}")
                log(f"nemesis: kill station {i}")
        elif choice == "offline_station":
            i = rng.choice(list(cluster.stations))
            if f"sede{i}" not in down_until and f"offline{i}" not in down_until:
                node = cluster.stations[i]
                node.send("offline")
                down_until[f"offline{i}"] = (now + rng.uniform(3, 12), lambda n=node: n.send("online"))
                events.append(f"offline sede{i}")
                log(f"nemesis: station {i} offline")

    for key, (_, action) in down_until.items():
        action()
        log(f"nemesis: heal {key}")


def read_json(path):
    try:
        return json.loads(path.read_text())
    except (FileNotFoundError, json.JSONDecodeError):
        return None


def check(cluster):
    failures = []

    # --- bikes ---
    where = {}
    dupes = []

    def place(bike, location):
        if bike in where:
            dupes.append(f"{bike} is in {where[bike]} and in {location}")
        where[bike] = location

    for i in STATIONS:
        snap = read_json(ROOT / f"estado_sede_{i}.json") or {}
        for n, slot in enumerate(snap.get("slots", []), start=1):
            if isinstance(slot, dict):
                state, data = next(iter(slot.items()))
                place(data["bici_id"], f"station {i} slot {n} ({state})")
    for cid in cluster.clients:
        state = read_json(ROOT / f"estado_cliente_{cid}.json") or {}
        bike = (state.get("bici_activa") or {}).get("bici_id")
        if bike:
            place(bike, f"client {cid}")

    if dupes:
        failures.append("bike in two places: " + "; ".join(dupes[:5]))
    missing = cluster.seeded_bikes - set(where)
    if missing:
        failures.append(f"bikes lost: {sorted(missing)[:10]} ({len(missing)} total)")
    extra = set(where) - cluster.seeded_bikes
    if extra:
        failures.append(f"bikes that were never seeded: {sorted(extra)[:10]}")

    # --- payments ---
    ledgers = {}
    for i in PROCESSORS:
        snap = read_json(ROOT / f"estado_procesador_{i}.json") or {}
        pagos = snap.get("pagos_procesados", [])
        counts = Counter(p["payment_request_id"] for p in pagos)
        doubled = [k for k, c in counts.items() if c > 1]
        if doubled:
            failures.append(f"proc{i} recorded {len(doubled)} payment requests twice, e.g. {doubled[0]}")
        ledgers[i] = {p["payment_request_id"]: (p["pago_id"], p["tipo"], p["estado"], p["monto"]) for p in pagos}
        if snap.get("transacciones_en_curso"):
            failures.append(f"proc{i} has {len(snap['transacciones_en_curso'])} 2PC transactions still in flight")
        if snap.get("preparados_replica"):
            failures.append(f"proc{i} has {len(snap['preparados_replica'])} prepared but undecided payments")

    reference_id = max(ledgers, key=lambda i: len(ledgers[i]))
    reference = ledgers[reference_id]
    for i, ledger in ledgers.items():
        if ledger == reference:
            continue
        only_ref = set(reference) - set(ledger)
        only_me = set(ledger) - set(reference)
        differ = [k for k in set(reference) & set(ledger) if reference[k] != ledger[k]]
        failures.append(
            f"proc{i} ledger differs from proc{reference_id}: missing {len(only_ref)}, "
            f"extra {len(only_me)}, different {len(differ)}"
        )

    return failures, len(reference), len(where)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", type=int, default=int(time.time()))
    ap.add_argument("--duration", type=int, default=120)
    ap.add_argument("--clients", type=int, default=6)
    ap.add_argument("--settle", type=int, default=45, help="seconds to wait after healing")
    args = ap.parse_args()

    for b in ("procesador_pagos", "sede", "cliente"):
        if not (BIN / b).exists():
            sys.exit(f"missing {BIN / b}; run `cargo build` first")

    os.environ.setdefault("TOKEN_SECRET", "chaos-secret")
    os.environ.setdefault("PROCESADOR_PAGOS_ADDRS", ",".join(f"127.0.0.1:909{i}" for i in PROCESSORS))

    logdir = Path(tempfile.mkdtemp(prefix="chaos-"))
    log(f"seed {args.seed}, {args.clients} clients, {args.duration}s of chaos, output in {logdir}")
    cluster = Cluster(logdir, args.clients, args.seed)
    cluster.clean_state()
    cluster.seed_stations()

    try:
        for node in cluster.procs.values():
            node.start()
        time.sleep(6)
        for node in cluster.stations.values():
            node.start()
        time.sleep(4)

        stop = threading.Event()
        workers = []
        for k, node in enumerate(cluster.clients.values()):
            node.start()
            workers.append(Client(node, random.Random(args.seed * 1000 + k), stop))
        time.sleep(1)
        for w in workers:
            w.start()

        events = []
        nem_stop = threading.Event()
        nem = threading.Thread(target=nemesis, args=(cluster, nem_stop, events), daemon=True)
        nem.start()

        time.sleep(args.duration)
        log("stopping the nemesis and healing every node")
        nem_stop.set()
        nem.join()
        for node in [*cluster.procs.values(), *cluster.stations.values()]:
            if not node.alive():
                node.start()
        for node in cluster.stations.values():
            node.send("online")

        log("letting clients finish their rides")
        time.sleep(10)
        stop.set()
        for w in workers:
            w.join(timeout=25)

        log(f"waiting {args.settle}s for queues to flush and replicas to converge")
        time.sleep(args.settle)

        failures, n_payments, n_bikes = check(cluster)
        stats = sum((w.stats for w in workers), Counter())
        log(f"rentals {stats['rented']}, returns {stats['returned']}, "
            f"failed rents {stats['rent_failed']}, failed returns {stats['return_failed']}, "
            f"payments in ledger {n_payments}, bikes accounted for {n_bikes}/{len(cluster.seeded_bikes)}, "
            f"faults injected {sum(1 for e in events if not e.startswith('heal'))}")
        if failures:
            for f in failures:
                log(f"FAIL: {f}")
            log(f"reproduce with --seed {args.seed}; process output in {logdir}, node logs in {ROOT / 'logs'}")
            return 1
        log("OK: all invariants held")
        return 0
    finally:
        cluster.stop_all()


if __name__ == "__main__":
    sys.exit(main())
