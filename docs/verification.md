# Verification and paper mapping

Reference: [Ongaro and Ousterhout, extended Raft paper](https://raft.github.io/raft.pdf).

| Paper topic | Current implementation | Missing evidence |
|---|---|---|
| Section 5.2, elections | `Node::campaign`, `request_vote`, `Progress::vote_reply` | Random timers, delayed messages, complete leader-history invariant |
| Section 5.3, replication | `append_entries`, leader next/match tracking | Real transport and exhaustive interleavings |
| Section 5.4, safety | Log freshness votes, current-term commit restriction | Linearizability checker and leader completeness history |
| Persistent state in Figure 2 | Journal and `DurableNode` | Process kill tests and filesystem power-loss validation |
| Section 7, compaction | Not implemented | Snapshot format and install protocol |
| Section 8, client interactions | Replicated reads and client sequence deduplication | Network client retry lifecycle and retention |

## Scope of current fault testing

The deterministic harness retains term, vote and logs in memory across simulated restarts. The journal is tested separately. It must be integrated with the harness before claiming persistent cluster crash coverage. Network actions currently deliver a request and reply synchronously. A seed reproduces this limited action schedule, not arbitrary asynchronous schedules.

## Known design risks

Full-state journal records grow with the log and are capped at 64 MiB. Parent directory entries are not explicitly synced. The journal detects accidental corruption using a non-cryptographic checksum and rejects corrupt complete records; it does not provide tamper resistance. The storage format is not yet stable.

## Bugs found by simulation

No simulation-found bug is recorded yet. Passing the current tests is limited evidence, not proof of absence of bugs.
