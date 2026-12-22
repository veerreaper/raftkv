# Checkpoint format and recovery

`Checkpoint::capture` captures the application state at its applied index and records the corresponding log term. It rejects application state beyond the committed log. Callers must supply application state actually derived from that node's log; the capture function cannot prove provenance.

The binary file contains an eight-byte `RKCP0001` format marker, little-endian 64-bit index, term and payload length, the application snapshot, and an eight-byte non-cryptographic checksum over the header and payload. Decoding is bounded to a 64 MiB application payload. The checksum detects accidental damage; it does not authenticate a sender or resist deliberate modification.

`write_new` creates a new file exclusively and syncs its contents. It never overwrites an older checkpoint. A failed write may leave a partial file which `read` rejects. Parent-directory durability and atomic activation through a manifest are not implemented yet. The journal remains authoritative; this API does not delete or compact log entries.

`replay_suffix` verifies the checkpoint index and term against the node's committed log, then applies later committed entries. Tests compare this recovery path to full log replay, reject every truncated prefix and single-byte corruption of a fixture, and verify that an existing checkpoint cannot be overwritten.

`DurableNode::compact` now embeds the checkpoint and its boundary in the next durable journal record and removes the committed prefix from the retained in-memory log. Absolute log indexes remain unchanged. `restore_application` loads that embedded checkpoint and applies the committed suffix. Older journal records without the snapshot extension remain readable. An integration test compacts a node, closes and reopens it, appends a later entry at its absolute index, and checks application recovery and deduplication.

Followers can now install checkpoints through the durable boundary and the snapshot RPC. The leader selects snapshot transfer when a follower's next index precedes its retained-log boundary. A successful response advances replication progress, after which ordinary append RPCs transfer the suffix. `tests/tcp_snapshot.rs` exercises this path over loopback TCP and verifies restored application results. Installation ignores snapshots older than the committed position and rejects stale leader terms.

Transfer currently sends a snapshot in one frame. The complete checkpoint must fit within the 8 MiB RPC limit (minus 21 bytes of framing metadata), even though the standalone checkpoint codec permits larger local artifacts. Chunked transfer is pending; large local checkpoints cannot currently catch up remote followers. The journal remains append-only: older records are not physically reclaimed. Remaining work includes journal rewrite/rotation and crash injection around compaction. Full production snapshot support is still incomplete.
