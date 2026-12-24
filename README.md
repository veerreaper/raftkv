# RaftKV

![raftkv local demo](docs/demo.gif)


[![CI](https://github.com/veerreaper/raftkv/actions/workflows/ci.yml/badge.svg)](https://github.com/veerreaper/raftkv/actions/workflows/ci.yml)

A Rust implementation of Raft protocol transitions, durable journals, and a replicated key-value state machine, with reproducible fault scenarios.

**Development version.** Use synthetic data on a trusted development machine. Both peer and client traffic use unauthenticated loopback TCP.

Distributed writes must survive leader failure without changing committed history. RaftKV makes the protocol transitions and their tests inspectable. It currently provides a small simulation and persistence library for studying those behaviors.

## Quickstart

Install Rust 1.97 or later, then:

```sh
git clone https://github.com/veerreaper/raftkv.git
cd raftkv
cargo run --locked
cargo test --locked
```

The demo writes `message=survived failover`, stops node 0, elects node 1, and commits a read through node 1. Expected output includes `Value(Some("survived failover"))`.

## Architecture

Run `cargo run --locked -- visualize target/replay.html` and open that file in your browser for the recorded five-node failover replay. It includes play/pause, a timeline slider, keyboard stepping, speed selection, and light/dark themes. States come from the Rust simulator; the separate live lab below supports interactive faults.

```mermaid
flowchart LR
  Client[KV commands] --> Leader[Leader progress]
  Leader --> Protocol[Vote and append transitions]
  Protocol --> Durable[Durable protocol wrapper]
  Durable --> Journal[Locked append-only journal]
  Protocol --> Simulation[Deterministic cluster harness]
  Protocol --> Committed[Committed log]
  Committed --> KV[KV state and client sessions]
```

## Design decisions

- The protocol core has no I/O. `DurableNode` is the persistence boundary and flushes state before returning protocol responses. Low-level `Node` callers must handle persistence themselves.
- Journal records contain complete node state. This makes recovery straightforward but causes substantial write amplification. Incremental records and compaction remain required for a production storage path.
- Reads are replicated commands. A client may return a read result only after its log entry is committed and applied. This is more expensive than ReadIndex; the current demo follows this path.
- Each client has one outstanding request and monotonically increasing sequence numbers. Repeated requests return the cached result; stale sequences and conflicting reuse are rejected by the state machine.
- The harness uses synchronous delivery. Its results do not establish correctness under arbitrary delayed or reordered RPCs.

## Test evidence

`tests/queued_network.rs` independently schedules requests and replies with seeded drops, duplication, and reordering. Set `RAFTKV_ASYNC_SEEDS=10000` to run the CI workload (500 actions per seed). It checks historical election safety, committed-prefix agreement, leader completeness, and log matching, and rejects runs that never elect or commit. This harness currently keeps nodes in memory; it does not combine queued delivery with disk failure.

`cargo build --locked --release` followed by `python scripts/tcp_failover.py` starts five loopback TCP processes and kills the leader during a ten-write workload. It checks the previous value of each write, a higher-term replacement leader, a replicated read, duplicate CAS, deletion and an absent read. It retries during elections. This allows a temporary pause in acknowledgments. The script uses temporary journals and cleans up its processes.

### Use the client

Run each of the first three commands in a separate terminal from the repository root. Use another terminal for the Python client.

```sh
cargo run --locked -- serve 0 a.journal 0=127.0.0.1:9010 1=127.0.0.1:9011 2=127.0.0.1:9012
cargo run --locked -- serve 1 b.journal 0=127.0.0.1:9010 1=127.0.0.1:9011 2=127.0.0.1:9012
cargo run --locked -- serve 2 c.journal 0=127.0.0.1:9010 1=127.0.0.1:9011 2=127.0.0.1:9012
python scripts/client.py 9010,9011,9012 42 1 put city Delhi
python scripts/client.py 9010,9011,9012 42 2 cas city Delhi Pune
python scripts/client.py 9010,9011,9012 42 3 get city
python scripts/client.py 9010,9011,9012 42 4 delete city
```

Use a distinct numeric client ID and increase the sequence after each completed operation. Keep both numbers and the command identical on timeout. PUT and DELETE return the prior value. CAS accepts a dash for absence. Requests are capped at 256 KiB and each node admits up to 64 pending clients. Stop each node with Ctrl+C and reuse the same journals and membership for restart.

The `automatic_cluster` integration test drives five durable event engines with logical time, commits a write, drops the leader, waits for an automatic replacement, commits a read, and reopens the original journal before checking catch-up.

`history::check` provides a bounded exhaustive checker for up to 64 completed operations, with an independent sequential KV model and real-time precedence constraints. It returns an explicit inconclusive result on search-budget exhaustion. Pending operations and large production histories remain unsupported.

`cargo test --locked` runs protocol, codec, persistence, KV retry, leader crash, and partition scenarios. The seeded test runs 10,000 seeds, each with 100 campaign, proposal, replication, crash, restart, partition, or heal actions. It checks election safety among live nodes, matching log prefixes, and agreement of overlapping committed prefixes after each action. These checks do not replace a history linearizability checker or a formal proof.

The journal test truncates the final record at each byte boundary and checks recovery of the previous complete state. This is file truncation injection, not a process-kill or physical power-loss test. See [verification notes](docs/verification.md).

## Remaining requirements

- Authenticated remote deployment and concurrent network I/O. Slow peers can delay the single-threaded event loop. Completion currently replays retained commands for every result.
- Physical journal reclamation, chunked snapshot transfer, automatic compaction policy, and bounded session retention. Embedded checkpoints, retained-prefix compaction, and single-frame follower snapshot installation are implemented and tested; see [checkpoint details](docs/checkpoints.md).
- Combine queued network faults with persistent crash/restart integration.
- Broader linearizability history coverage, slow-disk and clock-skew scenarios, and sanitizer checks.
- Live browser visualizer, trace playback, hero recording, measured benchmarks, and deployment documentation.

The original portfolio brief is not yet complete. No throughput, availability, or production-readiness claim is made.

## Development

`make dev` runs the demo. `make test` runs tests. `make check` checks formatting, Clippy, tests, and a release build. On systems without Make, use the equivalent Cargo commands in the Makefile.

See [CONTRIBUTING.md](CONTRIBUTING.md), [SECURITY.md](SECURITY.md), and [CHANGELOG.md](CHANGELOG.md). Licensed under MIT.

### Why an isolated leader cannot commit alone

Run `cargo run --locked --release -- lab` and open http://127.0.0.1:7879. The browser sends a bounded list of steps to a private loopback simulator. It replays each sequence from scratch and checks safety after every step. This mode has no access to live servers or journals.

1. Elect node 0, write once and replicate twice. The second round carries the updated commit index to followers.
2. Partition node 0. A local write there cannot gather a majority.
3. Elect node 1. Write and replicate twice on the majority side.
4. Heal and replicate from node 1 until the logs converge. Use Stop and Restart to take individual nodes offline.

The slider can branch from any earlier state. Reset after 128 actions. Packet animations illustrate synchronous election or replication rounds. They do not measure network latency. The separate queued-network test covers delayed and duplicated delivery.
