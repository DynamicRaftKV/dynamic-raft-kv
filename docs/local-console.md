# Local console

Build using `make build`, then run `bash scripts/run-local-demo.sh` from the
repository. Open http://127.0.0.1:8080/demo/#cluster (not the HTML file).

The script starts nodes 1–3 on HTTP ports 8101–8103 and gRPC ports 9101–9103.
Node4 starts in joining mode on 8104/9104. The console uses 8080/9080. Its
allowlist is `configs/local-demo-nodes.json`; this does not modify membership.
Raft data and node logs remain in `data/demo-cluster/`. Existing membership is
recovered on restart. Stop the script with Ctrl-C; it stops the processes it owns.

## Interface

- **Live cluster:** real leader, term, voter count, commit/applied indices and
  learner lag. Updates every two seconds while visible.
- **Replicated commands:** PUT/GET/DELETE go to the observed leader through the
  normal Raft HTTP API. Try key `greeting`, then GET it.
- **Membership:** select node4, Join as learner, wait for catch-up, then Promote
  to voter. Wait for Stable before another change. A joining process that was
  previously promoted will already be a voter after restart.
- **Remove member:** requires confirmation and quorum. Removed IDs cannot be
  reused. Removal is permanent membership administration, not a crash test.
- **KV workspace / Snapshots:** isolated, memory-only state and capture/restore.
  These controls do not restore arbitrary data into the durable cluster.

Live snapshots and WAL recovery happen in the backend. The console does not add
a bulk listing endpoint, metrics that are not implemented, arbitrary snapshot
restoration, or simulated process failure. The optional manager kills and restarts real, console-managed processes. Node failures/elections become visible
when an actual node process stops. PID files identify the locally launched nodes;
restart a node with the same flags/data directory, retaining `--join` for node4.

The bridge only routes to configured nodes, refuses redirected requests and
blocks browser cross-site mutations. Keep this development console bound to
127.0.0.1. It is not an authenticated remote administration service.

## Automatic node creation and visible tests

The launcher now enables the local process manager with `--demo-node-seed
configs/local-three-node.json --demo-node-dir data/demo-managed`. This requires
the console HTTP listener to bind to 127.0.0.1. Each Create node assigns a random
unique identity and two available loopback ports, persists the registry, and
starts a joining process with its own durable directory. Membership is changed
separately through the existing Raft APIs. Repeat to grow beyond the original
four cards; practical capacity is limited by this machine, ports and resources.

See [the step-by-step demonstration](frontend-demonstration.md).

Only console-managed children have process controls. Existing processes are not
adopted or killed. A normal console shutdown stops its children; enabled children
restart with their saved identities, ports and data when the console reopens.
An explicitly crashed child stays stopped until Restart process is selected.
Do not remove the registry or data to restart a member. A removed member ID must
never be reused. If the console itself is forcibly killed, children may remain
alive: stop those known processes before reopening the manager. Occupied saved
ports produce an error; they are never silently changed.

The manager is a local development convenience, not a distributed orchestrator.
Docker Compose remains a separate deployment/acceptance path.

### Fault Lab

For a fault-enabled Windows session, stop the previous demo from its launcher,
then run these commands from the Go module directory in a fresh PowerShell window.

```powershell
go build -o bin/raftkv.exe ./cmd/raftkv
$env:RAFTKV_DEMO_FAULTS = '1'
.\scripts\run-local-demo.ps1
```

On Unix, rebuild the local binary and run
`RAFTKV_DEMO_FAULTS=1 bash scripts/run-local-demo.sh`. The console and nodes
read this setting at startup and require HTTP bound to 127.0.0.1.

In **Fault Lab**, select a follower, set the duration, and click **Partition node**.
This blocks incoming and outgoing Raft RPCs on that node. HTTP status stays
reachable. In a healthy three-voter cluster, issue a PUT and compare applied
indices. Click **Heal all faults** and watch the follower catch up.

For one-way loss or latency, select a source node and outbound destination,
then set the drop percentage, base delay, and maximum random extra delay.
Each node holds one rule. A new rule replaces it, and each rule expires after
1–120 seconds. Heal All contacts every configured and managed peer. The console
reports any peer that fails to acknowledge. Restarting a node clears its rule.

The local demo launchers use `--demo-seed-data-dir data/demo-cluster` to supervise the three bootstrap voters and the fourth join candidate. Seed data and assigned ports survive crash and restart. Console-only deployments can omit this flag to keep externally launched peers outside process supervision.

### Verification, Benchmarks & Guided Demo Endpoints

- **`POST /demo/api/cluster/storage/verify`**: Executes the 9-check disk WAL, corruption, snapshot, and compaction suite in an isolated `t.TempDir`-style temp directory.
- **`POST /demo/api/cluster/verify`**: Runs the 13-check Raft consensus & seeded deterministic fault simulator (`seed`, `rounds`, `drop_rate_pct`, `?format=markdown`).
- **`POST /demo/api/cluster/benchmark` & `/demo/api/cluster/benchmark/cancel`**: Bounded concurrent KV load generator comparing `healthy`, `partitioned_follower`, `artificial_latency`, and `compare_all` (`1..200` ops, `1..16` concurrency, `0..250` ms artificial delay, automatic fault heal and `bench-*` key cleanup, JSON/Markdown download).
- **Guided 11-step demo (`#cluster`)**: Interactive controller chaining cluster startup, KV CRUD, SSE traces, temporary learner join/promote, leader crash failover, minority partition/heal, WAL/snapshot inspection, durability verification, invariant verification, and benchmark evidence export with **Safe recover & reset**.
