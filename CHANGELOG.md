# Changelog

## Unreleased
- Add loopback KV client requests and verify writes across a five-process leader crash.
- Add bounded client admission and completion only after commit/application, including retry and leadership-loss behavior; network client integration remains pending.
- Extend simulator replication and invariants to compacted logs; test leader failover and recovery of a replica missing all pre-snapshot writes.
- Persist embedded checkpoints and compact committed in-memory prefixes while preserving absolute log indexes; physical journal reclamation remains pending.
- Add immutable checkpoint files with applied index, term, bounded decoding, corruption detection, and committed-suffix recovery.
- Add bounded application snapshot encoding and restoration with client retry records; Raft log compaction and snapshot transfer remain pending.
- Add a five-process TCP election-failover script to Windows and Linux CI.
- Add durable automatic elections and a bounded client-history checker.
- Add bounded binary RPC framing and loopback TCP transport with durable dispatch.
- Add vote and append transitions, leader progress and quorum commit tracking.
- Add locked durable journals and protocol persistence wrapper.
- Add KV operations, request deduplication and a failover demo.
- Add 10,000-seed synchronous fault harness and local tests.
- Add Windows and Linux CI checks and explicit development limitations.
