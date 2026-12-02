# Distributed bike sharing

[![CI](https://github.com/Jmenechian/distributed-bike-sharing/actions/workflows/ci.yml/badge.svg)](https://github.com/Jmenechian/distributed-bike-sharing/actions/workflows/ci.yml)

A bike rental system for a city with no central server. Every client, station and payment processor runs as its own process, and they talk over TCP and UDP. Built in Rust with Actix and Tokio by a team of three for Programación Concurrente (Concurrent Programming) at FIUBA, University of Buenos Aires.

**Highlights**

- **Peer-to-peer stations.** There is no coordinator. Stations share availability through UDP heartbeats, and you can rent a bike at one station and return it at any other.
- **Rentals are sagas.** Reserve a slot, pre-authorize the payment, hand the client a signed receipt, confirm. If a step fails, the earlier ones are compensated.
- **Tamper-proof rental tokens.** The receipt is encrypted and authenticated with ChaCha20-Poly1305, so any station can validate a return locally, even when the original station is down.
- **Replicated payments.** Payment processors elect a leader with the Bully algorithm, and the leader replicates every operation with two-phase commit.
- **Crash recovery.** Every station and processor writes a JSON snapshot atomically (temp file + rename) after each change, and on restart it resolves any rental or 2PC transaction that was left halfway.
- **Offline mode.** A station that loses its connection keeps renting and accepting returns, queues what it couldn't send, and flushes the queue when it's back online.
- **Theft detection.** A bike not returned in time is marked as stolen and the deposit is captured. If it shows up later, the theft is reverted and the deposit refunded.

## Try it

The fastest way is Docker. One command builds everything and runs a narrated scenario: rent a bike, return it at a different station, kill the payment leader, watch the election, and rent again through the new leader.

```bash
docker compose up --build
```

Without Docker, you need a recent stable Rust toolchain (edition 2024):

```bash
cd tp
cargo build
scripts/demo.sh
```

To drive the system by hand, see [Running it manually](#running-it-manually).

### Live dashboard

![Dashboard during a chaos run: the payment leader just died and station 2 is offline](docs/dashboard.png)

The Docker demo also serves a live dashboard at http://localhost:8000. It shows every payment processor with its role and ledger size, each station's slots and open rentals, queued notifications and payments, and a feed of what just happened: elections, nodes going down, rentals, thefts, and 2PC commits. It's most fun next to the chaos test:

```bash
cd tp && cargo build
target/debug/dashboard &            # http://localhost:8000
python3 scripts/chaos.py
```

Each station and processor serves its own state as JSON on a small read-only HTTP endpoint (stations on port `1008<id>`, processors on their public port + 1000), and the `dashboard` binary polls them all once a second.

## Architecture

```mermaid
flowchart LR
    C1["Client"] -- "TCP · JSON" --> S1
    C2["Client"] -- "TCP · JSON" --> S2

    subgraph Stations["Stations (peers, no coordinator)"]
        S1["Station 1<br/>slots are Actix actors"]
        S2["Station 2<br/>slots are Actix actors"]
        S1 <-- "UDP heartbeats<br/>TCP return notifications" --> S2
    end

    subgraph Payments["Payment processors"]
        L["Leader"]
        R1["Replica"]
        R2["Replica"]
        R3["Replica"]
        L -- "2PC over TCP" --> R1 & R2 & R3
        L <-. "Bully over UDP" .-> R1 & R2 & R3
    end

    S1 -- "TCP · JSON" --> L
    S2 -- "TCP · JSON" --> L
```

| Process | Role | Talks to |
| --- | --- | --- |
| `cliente` | The user's app (CLI). Keeps its active rental receipt and known stations on disk. | Stations over TCP |
| `sede` | A station. Owns a set of slots, each one an Actix actor, and runs the rental and return flows. | Clients and other stations over TCP, heartbeats over UDP, payment leader over TCP |
| `procesador_pagos` | A payment processor node. Only the leader accepts payments; replicas vote in 2PC. | Stations over TCP, other processors over TCP (2PC) and UDP (Bully) |
| `dashboard` | Web page with the live state of the whole cluster. | Every node's status endpoint over HTTP |

All messages are newline-delimited JSON. Actix actor addresses never cross a process boundary: inside a station the slots are actors, and between processes everything goes over sockets.

### Renting a bike (saga)

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Station
    participant Slot as Slot actor
    participant P as Payment leader

    C->>S: SolicitarBici
    S->>Slot: Reservar (Disponible → Reservado)
    S->>P: PreAutorizarPago (deposit)
    alt payment rejected or no processor reachable
        S->>Slot: Cancelar (→ Disponible)
        S-->>C: AlquilerRechazado
    else payment accepted
        S-->>C: ComprobanteAlquilerEmitido (signed token)
        C->>S: AckComprobanteAlquiler
        S->>Slot: Confirmar (Reservado → Vacio)
        S->>S: persist AlquilerActivo, schedule theft check
        S-->>C: AlquilerConfirmado
    end
```

The client gets the signed receipt **before** the slot is confirmed. With it, the bike can be returned at any station, which checks the token on its own and then notifies the original station. If that station is unreachable, the notification is queued and retried.

### Returning at another station

```mermaid
sequenceDiagram
    participant C as Client
    participant B as Station B (return)
    participant P as Payment leader
    participant A as Station A (origin)

    C->>B: DevolverBici (with token)
    B->>B: validate token (ChaCha20-Poly1305)
    B->>P: CobrarPago (time used)
    B->>B: lock bike in an empty slot, persist
    B->>P: ReembolsarPago (deposit back)
    B-->>C: DevolucionOk
    B->>A: NotificarDevolucion
    alt A is reachable
        A->>A: close rental (or revert a theft)
        A-->>B: AckDevolucion
    else A is down or offline
        B->>B: queue it, retry when A is back
    end
```

### Payment cluster: Bully election and two-phase commit

Each processor sends heartbeats over UDP. When replicas stop hearing from the leader for 15 seconds, they run a Bully election and the highest live id wins. The new leader announces itself with a `Coordinador` message, merges the payment ledgers of every live node, and then resolves any 2PC transaction the old leader left prepared by asking the others whether they saw a commit.

A few rules keep the cluster from ending up with two leaders or diverging ledgers:

- A node that starts or comes back from a crash always runs an election instead of trusting the role in its config file.
- A `Coordinador` from a lower id is never accepted: the higher node answers with its own election, as Bully requires.
- A replica only votes to commit a payment proposed by the leader it currently follows, so a stale leader can't push payments through.
- When a replica comes back, the leader exchanges ledgers with it, so it catches up on payments committed while it was down. Every node stores the leader's exact record of each payment.

```mermaid
sequenceDiagram
    participant S as Station
    participant L as Leader
    participant R as Replicas

    S->>L: CobrarPago
    L->>R: PrepararPago
    R-->>L: VotoPago (commit / abort)
    alt every live replica votes commit
        L->>R: CommitPago
        L-->>S: PagoAceptado
    else any abort or timeout
        L->>R: AbortPago
        L-->>S: PagoRechazado
    end
```

Every payment carries a `payment_request_id`, so a station can safely retry the same request against a new leader without charging twice.

## Testing

```bash
cd tp
cargo test                          # 154 unit and integration tests
cargo clippy --all-targets -- -D warnings
```

There are also black-box end-to-end scripts that start the real binaries, drive their CLIs and check the logs and snapshots:

| Script | What it checks | Time |
| --- | --- | --- |
| `scripts/test_eleccion_simple.sh` | The leader dies and the highest id takes over | ~40 s |
| `scripts/test_eleccion_cascada.sh` | Leaders die one after another and the election cascades | ~1 min |
| `scripts/test_robos_e2e.sh` | Theft detection, deposit capture and refund, cross-station returns, offline queueing | ~6 min |

| `scripts/test_eleccion_reingreso.sh` | A dead leader comes back and takes over again; a node whose config says "leader" comes back and doesn't claim it | ~1 min |

### Chaos test

`scripts/chaos.py` runs the whole cluster under load while it breaks things, then checks that the system ended in a consistent state:

```bash
python3 scripts/chaos.py --seed 7 --duration 120
```

Six clients keep renting at one station and returning at another. Meanwhile a nemesis kills the payment leader, kills random processors and stations, and takes stations offline, restarting them seconds later. At the end everything is healed and the script checks that:

1. no bike is in two places at once,
2. no bike is lost (each seeded bike is in a slot or with a client),
3. every processor has the same payment ledger,
4. no payment request was recorded twice,
5. no 2PC transaction is left prepared or in flight.

Pass `--seed` to replay the same sequence of faults. This test is what found the bugs fixed in the payment cluster: replicas recorded different ids for the same payment, a replica that had been down never caught up on what it missed, and a station retrying a slow payment made the leader record it twice.

The scripts bind fixed ports, so run them one at a time. CI runs all of the above on every push and pull request.

## Running it manually

From the `tp` folder, copy `.env.example` to `.env` (it sets `TOKEN_SECRET` and the payment processor addresses), then start each process in its own terminal: processors first, then stations, then clients.

```bash
cargo run --bin procesador_pagos src/bin/procesador_pagos/lider.json
cargo run --bin procesador_pagos src/bin/procesador_pagos/replica.json
cargo run --bin procesador_pagos src/bin/procesador_pagos/replica3.json
cargo run --bin procesador_pagos src/bin/procesador_pagos/replica4.json

cargo run --bin sede src/bin/sede/sede1.json
cargo run --bin sede src/bin/sede/sede2.json

cargo run --bin cliente src/bin/cliente/cliente.json
```

Useful client commands: `mover <x> <y>`, `conectar_sede <n>`, `solicitar_bici`, `devolver_bici`, `info_bicis`, `pedir_sedes`, `ver_dinero`. Stations accept `info`, `offline` and `online`. Type `ver_comandos` in any process for the full list.

## Project layout

```
tp/
├── src/
│   ├── bin/cliente/            client app
│   ├── bin/sede/               station app: rentals, returns, payments, peer network, snapshots
│   ├── bin/procesador_pagos/   payment processor: Bully, 2PC, ledger
│   ├── bin/dashboard/          live web dashboard
│   ├── messages/               wire messages between each pair of apps
│   ├── slot.rs                 slot actor and its state machine
│   └── token.rs                rental token encryption and validation
└── scripts/                    demo and end-to-end tests
docs/informe.md                 full design report (Spanish)
```

## Design report

The full design report, written for the course, is in [docs/informe.md](docs/informe.md) (Spanish). It covers every message, the state machines, persistence and recovery, and 13 sequence diagrams of edge cases such as two clients racing for the last slot or a late return after a theft was confirmed.

## Team

Built with Emiliano Gomez and Guido Mazzucco.

My part (Javier Menechian) was the station and client apps: renting and returning bikes, heartbeats between stations, notifying the original station when a bike is returned somewhere else, rental token validation, theft detection, station snapshots, and the offline/online mode with reconnection.
