# RaftKV

[![CI](https://github.com/veerreaper/raftkv/actions/workflows/ci.yml/badge.svg)](https://github.com/veerreaper/raftkv/actions/workflows/ci.yml)

A Rust implementation of Raft protocol transitions, durable journals, and a replicated key-value state machine, with reproducible fault scenarios.

**Development version: not production-ready.** Network services, snapshots, queued network simulation, and the visualizer are still being implemented. The executable currently runs an in-process five-node demonstration.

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

`cargo test --locked` runs protocol, codec, persistence, KV retry, leader crash, and partition scenarios. The seeded test runs 10,000 seeds, each with 100 campaign, proposal, replication, crash, restart, partition, or heal actions. It checks election safety among live nodes, matching log prefixes, and agreement of overlapping committed prefixes after each action. These checks do not replace a history linearizability checker or a formal proof.

The journal test truncates the final record at each byte boundary and checks recovery of the previous complete state. This is file truncation injection, not a process-kill or physical power-loss test. See [verification notes](docs/verification.md).

## Remaining requirements

- Automatic randomized elections, node runtime, authenticated remote deployment, and end-to-end network cluster tests. The current TCP transport provides bounded RPC framing, per-I/O timeouts, durable dispatch, and loopback-only connections.
- Snapshots, log compaction, snapshot installation, and bounded session retention.
- Queued message delay/drop/duplication/reordering simulation and persistent crash/restart integration.
- Linearizability history checker, slow-disk and clock-skew scenarios, and sanitizer checks.
- Live browser visualizer, trace playback, hero recording, measured benchmarks, and deployment documentation.

The original portfolio brief is not yet complete. No throughput, availability, or production-readiness claim is made.

## Development

`make dev` runs the demo. `make test` runs tests. `make check` checks formatting, Clippy, tests, and a release build. On systems without Make, use the equivalent Cargo commands in the Makefile.

See [CONTRIBUTING.md](CONTRIBUTING.md), [SECURITY.md](SECURITY.md), and [CHANGELOG.md](CHANGELOG.md). Licensed under MIT.
