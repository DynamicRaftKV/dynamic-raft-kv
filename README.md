<div align="center">

<h1>
Dynamic Raft KV
</h1>

<h3>A fault-tolerant distributed key-value store — Raft consensus, built from scratch in Go</h3>

<p>
  <a href="https://github.com/DynamicRaftKV/dynamic-raft-kv/issues"><img src="https://img.shields.io/github/issues/DynamicRaftKV/dynamic-raft-kv?style=flat-square&color=e94560" alt="Issues"/></a>
  <a href="https://github.com/DynamicRaftKV/dynamic-raft-kv/milestones"><img src="https://img.shields.io/github/milestones/open/DynamicRaftKV/dynamic-raft-kv?style=flat-square&color=0f3460" alt="Milestones"/></a>
  <a href="https://github.com/orgs/DynamicRaftKV/projects/3"><img src="https://img.shields.io/badge/Project%20Board-Live-brightgreen?style=flat-square&logo=github" alt="Project Board"/></a>
  <a href="LICENSE"><img src="https://img.shields.io/github/license/DynamicRaftKV/dynamic-raft-kv?style=flat-square&color=533483" alt="License"/></a>
  <img src="https://img.shields.io/badge/go-1.27+-00ADD8?style=flat-square&logo=go&logoColor=white" alt="Go Version"/>
  <img src="https://img.shields.io/badge/gRPC-Protocol%20Buffers-4285F4?style=flat-square&logo=google&logoColor=white" alt="gRPC"/>
  <img src="https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square&logo=docker&logoColor=white" alt="Docker"/>
</p>

<p>
  <a href="#-what-is-this">What is this?</a> ·
  <a href="#-architecture">Architecture</a> ·
  <a href="#-raft-internals">Raft Internals</a> ·
  <a href="#-quick-start">Quick Start</a> ·
  <a href="#%EF%B8%8F-docker-cluster">Docker Cluster</a> ·
  <a href="#-api-reference">API Reference</a> ·
  <a href="#-project-roadmap">Roadmap</a> ·
  <a href="#-team">Team</a>
</p>

---

</div>

## Current implementation status — 4 December 2026

The standalone KV engine (Stage 2), from-scratch Raft core (Stage 3), gRPC/HTTP/CLI networking (Stage 4), WAL + snapshots + compaction + crash recovery (Stage 5), dynamic joint-consensus membership (Stage 6), observability + fault lab (Stage 7), and interactive 10-module cluster console + Phase 1–8 verification/benchmark/demonstration framework are implemented and locally tested.

- **Observability & Topology:** Real SSE event stream, per-request lifecycle tracing, live RPC animations, WAL frame (`RAFTKV01`) & log commit/snapshot split inspector.
- **Dynamic Membership & Fault Lab:** Learner admission, snapshot catch-up, joint-consensus promotion, permanent voter removal, node crash/restart supervision, network partition & per-peer delay/jitter/drop injection (`-EnableFaults` / `RAFTKV_DEMO_FAULTS=1`).
- **Verification & Durability (Phases 5–6):** Disposable temp-directory storage durability suite (`POST /demo/api/cluster/storage/verify`, 9/9 checks) and seeded deterministic Raft consensus/fault simulation suite (`POST /demo/api/cluster/verify`, 13/13 checks including Election Safety, **Leader Append-Only**, Log Matching, Leader Completeness, State Machine Safety, Quorum Commitment, Conflict Repair, Dynamic Membership, Crash Recovery, Concurrent Ops, Network Partitions, Snapshot Recovery, and Multi-Round Deterministic Simulation) with JSON & Markdown export.
- **Performance & Guided Demo (Phases 7–8):** Bounded concurrent workload runner (`POST /demo/api/cluster/benchmark`, `/benchmark/cancel`) comparing Healthy vs Partitioned Follower vs Artificial Network Latency with JSON/Markdown export, plus an 11-step automated **Guided Demonstration** in Live Cluster with safe fault/process auto-recovery and final evidence export.

> **Verification & CI note:** On Windows, `go vet ./...`, all 9 Go packages (`internal/raft`, `internal/storage`, `internal/state`, `internal/api`, `internal/observability`, `internal/transport`, `cmd/raftctl`, `cmd/raftkv`, `internal/demo`), Node model tests (`29/29`), and headless Edge browser E2E checks pass locally. Running the Go `-race` detector (`make race`) requires a CGO/gcc toolchain on Ubuntu CI (`ubuntu-latest` workflow in `.github/workflows/ci.yml`).

### Quick launch (Fault-Enabled Local Showcase Console)

```powershell
# Windows (PowerShell)
go build -o bin/raftkv.exe ./cmd/raftkv
go build -o bin/raftctl.exe ./cmd/raftctl
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-local-demo.ps1 -EnableFaults
```

```sh
# Linux / macOS
make build
RAFTKV_DEMO_FAULTS=1 bash scripts/run-local-demo.sh
```

Then open **`http://127.0.0.1:8080/demo/#cluster`** (use the served URL, not `file://`).

To run consensus & verification tests directly:

```sh
go test -v ./internal/raft -run TestPhase6
go test ./...
node --test internal/demo/cluster-model.test.cjs internal/demo/process-model.test.cjs
```

## 🧠 What is this?

**Dynamic Raft KV** is a distributed, strongly-consistent key-value store built **from scratch in Go** — no Raft libraries, no shortcuts. It is a ground-up implementation of the [Raft consensus algorithm](https://raft.github.io/raft.pdf) (Ongaro & Ousterhout, 2014) applied to a practical key-value database.

> **This is not a toy.** It is a 9-stage engineering project targeting production-level correctness: leader election, log replication, crash recovery, state snapshotting, dynamic cluster membership, fault injection, and full observability.

### ✨ Key Properties

| Property | Description |
|:---|:---|
| **Strong Consistency** | Reads/writes use quorum commitment and ordered application; followers may lag |
| **Fault Tolerance** | A 3-node cluster tolerates 1 simultaneous failure; a 5-node cluster tolerates 2 |
| **Automatic Leader Failover** | Randomized elections; no fixed failover-time SLA is claimed |
| **Crash Recovery** | WAL + persistent state means a restarted node replays its log and rejoins the cluster |
| **Dynamic Membership** | Nodes can join, leave, or be promoted without downtime (Stages 6+) |
| **Fully Observable** | Prometheus metrics, structured logging, and health endpoints (Stage 7) |

---

## 🏗️ Architecture

Each node in the cluster runs an identical process: an HTTP API, a Raft consensus engine, a state machine (the KV store), and persistent storage. All writes flow through the elected leader.

### High-Level System View

```mermaid
flowchart TD
    Client(["👤 Client\n(curl / CLI / SDK)"])

    subgraph Cluster["RaftKV Cluster — Docker Compose"]
        direction TB

        subgraph N1["📦 raftkv-node1"]
            H1["HTTP API\n:8081"] --> R1[["RaftNode\n(Leader / Follower)"]]
            R1 --> KV1[("KVStore\nmap[string]string")]
            R1 --> WAL1[("Storage / WAL\n/data/node1/")]
            R1 --> G1["gRPC Transport\n:9001"]
        end

        subgraph N2["📦 raftkv-node2"]
            H2["HTTP API\n:8082"] --> R2[["RaftNode\n(Leader / Follower)"]]
            R2 --> KV2[("KVStore\nmap[string]string")]
            R2 --> WAL2[("Storage / WAL\n/data/node2/")]
            R2 --> G2["gRPC Transport\n:9002"]
        end

        subgraph N3["📦 raftkv-node3"]
            H3["HTTP API\n:8083"] --> R3[["RaftNode\n(Leader / Follower)"]]
            R3 --> KV3[("KVStore\nmap[string]string")]
            R3 --> WAL3[("Storage / WAL\n/data/node3/")]
            R3 --> G3["gRPC Transport\n:9003"]
        end

        G1 <-- "AppendEntries\nRequestVote (gRPC)" --> G2
        G1 <-- "AppendEntries\nRequestVote (gRPC)" --> G3
        G2 <-- "AppendEntries\nRequestVote (gRPC)" --> G3
    end

    Client -- "PUT / GET / DELETE\nHTTP/JSON" --> H1
    Client -. "HTTP :8082" .-> H2
    Client -. "HTTP :8083" .-> H3

    style Cluster fill:#0d1117,stroke:#30363d,stroke-width:2px,color:#c9d1d9
    style N1 fill:#161b22,stroke:#e94560,stroke-width:2px,color:#c9d1d9
    style N2 fill:#161b22,stroke:#0f3460,stroke-width:2px,color:#c9d1d9
    style N3 fill:#161b22,stroke:#0f3460,stroke-width:2px,color:#c9d1d9
```

### Component Breakdown

| Component | Role | Technology |
|:---|:---|:---|
| **HTTP API** | Client-facing REST interface. Forwards writes to Raft; redirects clients to leader if needed | Go `net/http` |
| **RaftNode** | Core consensus engine. Manages elections, log replication, heartbeats, and commit tracking | Pure Go |
| **StateMachine / KVStore** | The actual database — a `map[string]string` that receives committed log entries | Go map |
| **Storage / WAL** | Persists `currentTerm`, `votedFor`, and log entries to disk for crash recovery | CRC-framed JSON WAL records |
| **GRPCTransport** | Node-to-node communication for `RequestVote` and `AppendEntries` RPCs | gRPC + Protobuf |

---

## 🔬 Raft Internals

### Node State Machine

Every `RaftNode` transitions between three states. The transition logic is the heart of the Raft algorithm:

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Follower : Node starts\n(load persisted state)

    state Follower {
        [*] --> WaitingForHeartbeat
        WaitingForHeartbeat --> WaitingForHeartbeat : AppendEntries received\n(reset election timer)
    }

    state Candidate {
        [*] --> RequestingVotes
        RequestingVotes --> RequestingVotes : Timeout, no winner\n(increment term, retry)
    }

    state Leader {
        [*] --> SendingHeartbeats
        SendingHeartbeats --> SendingHeartbeats : Heartbeat interval\nor client Propose()
    }

    Follower --> Candidate : Election timeout\n(no heartbeat received)\nIncrement term, vote for self
    Candidate --> Leader : Majority votes received\nBegin heartbeats immediately
    Candidate --> Follower : Valid leader found\nor higher term seen
    Leader --> Follower : Higher term discovered\nStep down immediately
```

| State | Behaviour |
|:---:|:---|
| **Follower** | Waits for heartbeats. Votes in elections. Never accepts writes directly. |
| **Candidate** | Requests votes from all peers. Increments term, votes for itself. |
| **Leader** | Accepts all writes. Replicates entries to followers. Sends heartbeats every ~100ms. |

### Write Path — PUT Request Flow

```mermaid
sequenceDiagram
    autonumber
    actor Client
    participant HTTP as HTTP API<br/>(Leader Node)
    participant Leader as RaftNode<br/>(Leader)
    participant Log as Replicated Log
    participant SM as KVStore
    participant F1 as RaftNode<br/>(Follower 1)
    participant F2 as RaftNode<br/>(Follower 2)

    rect rgb(15, 52, 96)
        Note over Client,F2: Normal Write — Client → Leader
        Client->>+HTTP: PUT /kv/user:123<br/>{"value": "Aran"}
        HTTP->>+Leader: Propose(SET user:123 "Aran")
        Leader->>Log: Append entry {idx:1, term:1, cmd}
        Note over Leader: Entry appended locally.<br/>Not yet committed.
        par Replicate in parallel
            Leader->>+F1: AppendEntries (gRPC)
            F1->>F1: Validate & append to log
            F1-->>-Leader: {success: true}
        and
            Leader->>+F2: AppendEntries (gRPC)
            F2->>F2: Validate & append to log
            F2-->>-Leader: {success: true}
        end
        Note over Leader: Majority (3/3) confirmed.<br/>Advance commitIndex = 1.
        Leader->>+SM: Apply(entry)
        SM-->>-Leader: {success}
        Leader-->>-HTTP: Committed at index 1, term 1
        HTTP-->>-Client: HTTP 200 {"status":"ok","index":1,"term":1}
    end

    rect rgb(26, 26, 46)
        Note over Client,F2: Follower Redirect — Client hits wrong node
        Client->>+F1: PUT /kv/user:456 {"value":"Priya"}
        F1-->>-Client: HTTP 307 {"leader":"node1:8081"}
        Note over Client: Client retries with Leader
    end
```

### The Replicated Log

Committed entries are replicated to a voting quorum before success; lagging followers catch up later:

```mermaid
flowchart LR
    subgraph Log["Replicated Log (all 3 nodes hold identical copy)"]
        direction LR
        E1["Index 1\nTerm 1\nSET user:123\n'Aran'\n✅ committed"]
        E2["Index 2\nTerm 1\nSET config:x\n'true'\n✅ committed"]
        E3["Index 3\nTerm 2\nDELETE user:456\n\n✅ committed"]
        E4["Index 4\nTerm 2\nSET z\n'99'\n🔄 pending"]
        E1 --> E2 --> E3 --> E4
    end
    style Log fill:#0d1117,stroke:#30363d,color:#c9d1d9
    style E1 fill:#0f3460,stroke:#e94560,color:#c9d1d9
    style E2 fill:#0f3460,stroke:#e94560,color:#c9d1d9
    style E3 fill:#0f3460,stroke:#e94560,color:#c9d1d9
    style E4 fill:#161b22,stroke:#666,color:#888
```

> A write is **committed** only when a majority of nodes (≥2 of 3) have appended it to their local log. This guarantees no committed entry is ever lost, even if up to `(n-1)/2` nodes fail simultaneously.

---

## ⚡ Quick Start

### Prerequisites

- Go 1.27+
- Docker (only for the later container deployment; local processes work without it)
- `protoc` 33.0 (only if regenerating gRPC contracts)

### Build & Test

```sh
# Clone the repository
git clone https://github.com/DynamicRaftKV/dynamic-raft-kv.git
cd dynamic-raft-kv

# Build binaries, vet, run tests, check race conditions
make build vet test race

# Start node 1 of the checked-in durable three-node configuration
./bin/raftkv --node-id node1 --cluster-config configs/local-three-node.json --data-dir data/node1 --http-addr 127.0.0.1:8101 --grpc-addr 127.0.0.1:9101
# Start node2 and node3 in separate terminals; see docs/stage5-status.md
```

### Configuration

| Flag | Environment Variable | Default | Description |
|:---|:---|:---:|:---|
| `--node-id` | `RAFTKV_NODE_ID` | `node1` | Unique name for this node |
| `--peers` | `RAFTKV_PEERS` | `""` | Legacy reserved scaffold flag; not durable membership configuration |
| `--cluster-config` | `RAFTKV_CLUSTER_CONFIG` | `""` | JSON peer configuration; enables durable Raft mode |
| `--data-dir` | `RAFTKV_DATA_DIR` | `./data` | Directory for WAL and snapshot files |
| `--http-addr` | `RAFTKV_HTTP_ADDR` | `:8001` | Client-facing HTTP address |
| `--grpc-addr` | `RAFTKV_GRPC_ADDR` | `:9001` | Inter-node gRPC address |

---

## 🖥️ Demo UI

A local demo mode showcases the in-memory KV engine, snapshot capture, and architecture overview:

```sh
make demo
# Open: http://127.0.0.1:8080/demo/
```

> **Note:** The demo UI is for local presentation only. It does **not** implement consensus or replication. Data is held in-memory and lost on restart.

**Demo capabilities:**
- ✅ Interactive `PUT` / `GET` / `DELETE` on the in-memory KV store
- ✅ Live key inspection and value browsing
- ✅ Snapshot capture, download, and restore
- ✅ Architecture visualisation panels

---

## 🐳 Docker Cluster

Compose now runs durable Raft with separate volumes and an explicit seed
configuration. Profiles node4/node5 start joining processes; admission and
promotion still use the membership API. The [Stage 7–8 runbook](docs/stage7-8-status.md)
contains the real-operation, leader-kill and full-restart acceptance command.
For the browser console without Docker, run `make demo-cluster` and open
[localhost](http://127.0.0.1:8080/demo/#cluster).

The scaffold maps HTTP ports 8001–8005 and gRPC ports 9001–9005, with a separate
named volume per service. Container acceptance and release reviews are tracked separately from configuration changes.

---

## 📡 API Reference

The following endpoints work in `--cluster-config` mode. GET, PUT and DELETE
all go through Raft. Followers redirect with HTTP 307 when the leader is known.
Use `raftctl` for bounded automatic leader redirects.

```sh
./bin/raftctl --endpoint http://127.0.0.1:8101 put user:123 Aran
# {"op":"PUT"}
./bin/raftctl --endpoint http://127.0.0.1:8102 get user:123
# {"op":"GET","found":true,"value":"Aran"}
./bin/raftctl --endpoint http://127.0.0.1:8101 delete user:123
# {"op":"DELETE"}
curl http://127.0.0.1:8101/cluster/status
```

Missing GET returns HTTP 404 with `{"op":"GET"}`. A proposal timeout means the
outcome may be unknown. `/cluster/join` and `/cluster/remove` remain 501.
See [the HTTP/CLI contract](docs/api.md) for validation, limits and errors.

---

## 🛠️ Development

### Generating gRPC Contracts

```sh
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.10
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1

make generate        # Regenerate from .proto files
make check-generated # Verify generated files match committed versions
```

### Tech Stack

| Layer | Technology |
|:---|:---|
| Language | Go 1.27 |
| Consensus | Raft — from-scratch implementation |
| Transport | gRPC + Protocol Buffers v3 |
| Client API | HTTP/JSON REST |
| Persistence | Write-Ahead Log (WAL) — JSON on disk |
| Containerisation | Docker + Docker Compose |
| Observability | Prometheus metrics (Stage 7) |
| Testing | Go `testing`, race detector, fault injection |

---

## 🗺️ Project Roadmap

The project is structured as 9 stages, tracked on the [GitHub Project Board](https://github.com/orgs/DynamicRaftKV/projects/3):

| Stage | Theme | Key Deliverables | Status |
|:---:|:---|:---|:---:|
| **1** | Foundation & System Design | SDD, Protobuf contracts, core interfaces, ADRs | 🔄 In Progress |
| **2** | Standalone KV Engine | In-memory KV, deterministic state machine, KV Snapshot/Restore | Implemented and tested |
| **3** | Raft Core | Election, replication, commit/application, in-process failure tests | Implemented; team review pending |
| **4** | Networking & Client | gRPC transport, consensus HTTP, follower redirect, CLI | Integrated; Compose acceptance pending |
| **5** | Durability & Snapshots | WAL, log compaction, InstallSnapshot RPC, crash recovery, durability suite | ✅ Implemented & tested |
| **6** | Dynamic Membership | Joint consensus, learner nodes, safe admission/promotion/removal | ✅ Implemented & tested |
| **7** | Reliability & Observability | SSE events, request tracing, Fault Lab, deterministic fault simulator | ✅ Implemented & tested |
| **8** | Integration, Benchmarks & Demo | Compare-all benchmark runner, 11-step guided demo, E2E browser checks | ✅ Implemented & tested (Ubuntu `-race` CI pending push) |
| **9** | Stretch Goals | Read leases, pipelining, multi-Raft, TLS | 🔮 Future |

> 📋 View the full breakdown of **39 Epics** and **161 Tasks** on the [**Live Project Board →**](https://github.com/orgs/DynamicRaftKV/projects/3)

---

## Project board & roadmap

This project is actively managed using **GitHub Projects v2**:

- 📋 **Project Tracker:** [RaftKV — Dynamic Raft Key-Value Store](https://github.com/orgs/DynamicRaftKV/projects/3)
- 🗺️ **Full Roadmap:** [docs/project/ROADMAP.md](docs/project/ROADMAP.md)
- 🎯 **Milestones & Deliverables:** [GitHub Milestones](https://github.com/DynamicRaftKV/dynamic-raft-kv/milestones)

> Stage = Milestone · Phase = Epic issue · Task = Issue. Each task carries owner, estimate, SDD reference, and acceptance criteria.

---

## 📚 Further Reading

| Document | Description |
|:---|:---|
| [📖 Complete Project Guide](raft_kv_complete_guide.md) | 1700-line deep-dive: what is Raft, why it exists, how it works |
| [📐 System Design Diagrams](raftkv_diagrams.md) | 6 UML/Mermaid diagrams: class, data flow, use case, sequence, state, deployment |
| [📋 Implementation Plan](docs/implementation-plan.md) | Primary specification: all stages, tasks, acceptance criteria |
| [⚖️ Contracts & Interfaces](docs/contracts.md) | Interface decisions and architectural contract decisions |
| [🌐 HTTP API Spec](docs/api.md) | Full HTTP endpoint specification |

---

## 📄 License

This project is licensed under the **MIT License** — see [LICENSE](LICENSE) for details.

---

<div align="center">

Built with ❤️ by **DynamicRaftKV** ·
[Project Board](https://github.com/orgs/DynamicRaftKV/projects/3) ·
[Open Issues](https://github.com/DynamicRaftKV/dynamic-raft-kv/issues) ·
[Milestones](https://github.com/DynamicRaftKV/dynamic-raft-kv/milestones)

</div>
