# Frontend demonstration

Open http://127.0.0.1:8080/demo/#cluster while the local demo launcher is running.
Use the served page, not the HTML file. Reload an old tab to load new controls.

1. Show **Current leader**, **Voting members**, **Membership: Stable**, and the
   quorum message. Reachability alone does not prove consensus progress.
2. Click **1 · Test PUT / GET / DELETE**. Show Passed and its evidence list:
   committed PUT, exact GET, DELETE, then GET 404. Every run uses a new key.
3. Click **Create node**. Show its unique ID, assigned HTTP/gRPC ports, and
   **Not a member** status. The new node is selected under Membership.
4. Under Membership, choose **Join as learner**, then **Apply membership
   change**. Wait for **Learner**, **0 behind**, and **Stable**. The voter count
   does not increase yet. Joining may catch up through a snapshot.
5. Choose **Promote to voter**, apply, and wait for Stable. The voter count
   increases by one. Repeat steps 3–5 to add more nodes, one change at a time.
6. Click **2 · Check replication progress**. It verifies a write/read and waits
   for every admitted node to apply through the captured commit index, then
   checks the retained value and cleans up. Applied indices are progress
   evidence, not independent state hashes or a proof of all Raft properties.
7. Select a console-created member under Membership. Click **3 · Restart
   selected managed node**, accept the confirmation, and show the evidence:
   acknowledged write, process offline, restart/catch-up, exact retained read,
   and cleanup. The test refuses to run without enough other reachable voters.
8. For a slower visual demonstration, use that node card's **Crash process**,
   observe Offline, run a replicated command while a majority remains, then
   **Restart process** and watch it catch up. Its ID, ports and data stay the same.
   Only if the crashed node was leader should an election be expected.

Do not use Remove member as a crash button: it changes consensus membership
and permanently retires that ID. Externally started nodes deliberately have no
process controls. Use their own terminals when demonstrating leader failure.

## Results and limits

On 2026-11-05, browser checks passed for CRUD, automatic creation, learner join,
voter promotion, and replication across five voters. The live API crash/restart
check verified Offline, recovery with the same identity/ports, applied-index
catch-up, and the existing `demo-welcome` value. The guided restart UI also completed with Passed and all six evidence steps
visible after the native confirmation. Go build/vet/test/race passed, including manager
ownership, distinct ports, persistent registry, and reopen intent tests.

These are real local processes. This is not unlimited scaling, a remote node
provisioner, a replacement for Docker Compose, or exhaustive failure testing.
Timeouts can leave an operation's outcome unknown; inspect status before retrying.

## Optional automatic membership flow (25 November 2026)

In Live cluster, select **Automatically join and promote to voter**, then click
**Create node**. The console assigns ports and starts a durable process, admits
it as a learner, waits for a same-term caught-up observation and stable
membership, then requests promotion. The backend still enforces promotion and
joint-consensus safety. Success appears only after stable voter membership is
observed. Leave the checkbox off to perform join and promotion manually.

In Membership, choose a node and click **Remove selected member**, then confirm
in the page. Wait for the stable-removal message. This retires the ID, preserves
its files and does not stop its process; process crash/restart remains separate.
A timeout or leader change stops the automatic sequence without retrying the
mutation: inspect the node and continue manually. Do not create another node
just to retry an uncertain join. Refreshing/closing the browser interrupts the
workflow; any already-created process or committed membership persists.

Stages 7 and 8 are not marked finally complete. Their implementation evidence is
shown separately from outstanding consensus reviews, scheduled-run evidence,
fresh-checkout demo acceptance, report/presentation acceptance and release gates.

Verified locally on 25 November: browser automatic creation, learner catch-up
and promotion grew five voters to six; in-page confirmed removal restored five.
The guided replication test then passed PUT, GET, all five admitted nodes'
applied-index progress, retained-value GET, DELETE and missing-key GET.
A retired process continued campaigning with higher terms; leader detection now
excludes nonmembers from term comparisons while retaining outgoing joint voters.
Seven dashboard model tests cover this behavior and promotion gating. This is
local demonstration evidence, not final release acceptance or proof of all faults.

## Automated Phases 5–8 Console Workflows (4 December 2026)

1. **Storage Durability Verification (`Logs & WAL` -> `Run durability suite`):** Executes 9 isolated temp-directory checks covering WAL magic header recovery, partial-write frame trimming, CRC corruption rejection, snapshot installation, log compaction, crash restart, and committed-vs-uncommitted tail isolation without mutating live cluster state.
2. **Deterministic Raft Verification Center (`Verification` -> `Run all live checks` or `Run simulation suite`):** Runs 7 live checks alongside the 13 backend checks (`Seed` & `Rounds` configurable), explicitly proving Election Safety, **Leader Append-Only**, Log Matching, Leader Completeness, State Machine Safety, Quorum Commitment, Log Conflict Resolution, Dynamic Membership, WAL Crash Recovery, Concurrent Operations, Network Partitions, Snapshot Recovery, and Deterministic Fault Simulation. Downloadable as JSON or Markdown.
3. **Performance & Stress Benchmarking (`Performance` -> `Compare all 3` / `Run measured workload`):** Executes bounded workloads (`1..200` ops, `1..16` concurrency, `PUT+GET`, `PUT only`, `GET only`, or `Mixed CRUD`) using dedicated self-cleaning `bench-*` keys across **Healthy Cluster**, **Partitioned Follower**, and **Artificial Network Latency (`delay_ms` ± `jitter_ms`)**. Displays throughput, success rate, failures, timeouts, P50/P95/P99 latency, and leader commit/WAL/election/replication deltas, with cancellation (`Cancel`) and JSON/Markdown download.
4. **Guided 11-Step Automated Demonstration (`Live cluster` -> `Phase 8 — Guided 11-step demonstration`):** Runs or steps interactively (`Run all 11 steps` / `Step next` / `Stop` / `Safe recover & reset`) through:
   1. Cluster startup & leader election
   2. Replicated PUT / GET / DELETE
   3. Live request lifecycle & RPC animations
   4. Learner admission & promotion
   5. Leader crash & re-election (then safe temp node cleanup)
   6. Network partition & minority write rejection
   7. Partition healing & log reconciliation
   8. WAL recovery, snapshots & log compaction
   9. Storage durability verification (9/9)
   10. Automated Raft invariant verification (13/13)
   11. Performance benchmarking & final Evidence JSON/Markdown export.

   Any failure or user stop invokes **auto-recovery** to heal injected faults, restart stopped managed nodes, retire any temporary demo member, and clean up `guided-*` keys so the demonstration cluster never stays broken.
