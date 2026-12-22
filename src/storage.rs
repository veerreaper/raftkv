//! Append-only durable state journal. A torn final record is discarded on recovery.
//! An exclusive file lock is held for the journal lifetime.
use crate::{Entry, Node, Role};
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

const LIMIT: usize = 64 * 1024 * 1024;
const MAGIC: &[u8; 8] = b"RAFTKV01";

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid Raft journal")
}
fn put(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}
fn number(input: &mut &[u8]) -> io::Result<u64> {
    let bytes = input.get(..8).ok_or_else(invalid)?;
    let value = u64::from_le_bytes(bytes.try_into().map_err(|_| invalid())?);
    *input = &input[8..];
    Ok(value)
}
fn checksum(bytes: &[u8]) -> u64 {
    // Non-cryptographic corruption detection only.
    bytes.iter().fold(0xcbf29ce484222325, |sum, byte| {
        (sum ^ u64::from(*byte)).wrapping_mul(0x100000001b3)
    })
}
fn encode(node: &Node) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    put(&mut out, node.id);
    put(&mut out, node.term);
    out.push(u8::from(node.voted_for.is_some()));
    put(&mut out, node.voted_for.unwrap_or(0));
    put(&mut out, node.commit as u64);
    put(&mut out, node.log.len() as u64);
    for entry in &node.log {
        if out
            .len()
            .saturating_add(entry.command.len())
            .saturating_add(16)
            > LIMIT
        {
            return Err(invalid());
        }
        put(&mut out, entry.term);
        put(&mut out, entry.command.len() as u64);
        out.extend_from_slice(&entry.command);
    }
    out.extend_from_slice(b"SNAP0001");
    put(&mut out, node.base_index as u64);
    put(&mut out, node.base_term);
    put(&mut out, node.checkpoint.len() as u64);
    out.extend_from_slice(&node.checkpoint);
    if out.len() > LIMIT {
        return Err(invalid());
    }
    Ok(out)
}
fn decode(mut bytes: &[u8]) -> io::Result<Node> {
    let id = number(&mut bytes)?;
    let term = number(&mut bytes)?;
    let flag = *bytes.first().ok_or_else(invalid)?;
    bytes = &bytes[1..];
    if flag > 1 {
        return Err(invalid());
    }
    let vote = number(&mut bytes)?;
    let commit = usize::try_from(number(&mut bytes)?).map_err(|_| invalid())?;
    let count = usize::try_from(number(&mut bytes)?).map_err(|_| invalid())?;
    if count > bytes.len() / 16 {
        return Err(invalid());
    }
    let mut log = Vec::with_capacity(count);
    for _ in 0..count {
        let entry_term = number(&mut bytes)?;
        let length = usize::try_from(number(&mut bytes)?).map_err(|_| invalid())?;
        let command = bytes.get(..length).ok_or_else(invalid)?.to_vec();
        bytes = &bytes[length..];
        if entry_term > term {
            return Err(invalid());
        }
        log.push(Entry {
            term: entry_term,
            command,
        });
    }
    let (base_index, base_term, checkpoint) = if bytes.is_empty() {
        (0, 0, Vec::new())
    } else {
        if bytes.get(..8) != Some(b"SNAP0001".as_slice()) {
            return Err(invalid());
        }
        bytes = &bytes[8..];
        let index = usize::try_from(number(&mut bytes)?).map_err(|_| invalid())?;
        let base_term = number(&mut bytes)?;
        let length = usize::try_from(number(&mut bytes)?).map_err(|_| invalid())?;
        let checkpoint = bytes.get(..length).ok_or_else(invalid)?.to_vec();
        bytes = &bytes[length..];
        if index > 0 {
            let parsed = crate::checkpoint::Checkpoint::decode(&checkpoint)?;
            if parsed.index != index || parsed.term != base_term {
                return Err(invalid());
            }
        } else if base_term != 0 {
            return Err(invalid());
        }
        (index, base_term, checkpoint)
    };
    let last_index = base_index.checked_add(log.len()).ok_or_else(invalid)?;
    if !bytes.is_empty() || commit > last_index || commit < base_index || base_term > term {
        return Err(invalid());
    }
    Ok(Node {
        id,
        term,
        voted_for: if flag == 1 { Some(vote) } else { None },
        log,
        commit,
        role: Role::Follower,
        base_index,
        base_term,
        checkpoint,
    })
}

pub struct Journal {
    file: File,
    poisoned: bool,
}
impl Journal {
    pub fn open(path: impl AsRef<Path>, id: u64) -> io::Result<(Self, Node)> {
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)?;
        file.try_lock().map_err(io::Error::other)?;
        let mut recovered = Node::new(id);
        let total = file.metadata()?.len();
        let mut offset = 0u64;
        while offset < total {
            if total - offset < 24 {
                break;
            }
            let mut header = [0u8; 24];
            file.read_exact(&mut header)?;
            if &header[..8] != MAGIC {
                return Err(invalid());
            }
            let length = u64::from_le_bytes(header[8..16].try_into().map_err(|_| invalid())?);
            let expected = u64::from_le_bytes(header[16..24].try_into().map_err(|_| invalid())?);
            if length > LIMIT as u64 {
                return Err(invalid());
            }
            if total - offset - 24 < length {
                break;
            }
            let mut payload = vec![0; length as usize];
            file.read_exact(&mut payload)?;
            if checksum(&payload) != expected {
                return Err(invalid());
            }
            recovered = decode(&payload)?;
            if recovered.id != id {
                return Err(invalid());
            }
            offset += 24 + length;
        }
        file.set_len(offset)?;
        file.seek(SeekFrom::Start(offset))?;
        file.sync_all()?;
        Ok((
            Self {
                file,
                poisoned: false,
            },
            recovered,
        ))
    }

    /// Persist before sending an RPC response. After an I/O failure reopen the journal.
    pub fn persist(&mut self, node: &Node) -> io::Result<()> {
        if self.poisoned {
            return Err(io::Error::other("journal requires recovery"));
        }
        let payload = encode(node)?;
        let mut record = Vec::with_capacity(payload.len() + 24);
        record.extend_from_slice(MAGIC);
        put(&mut record, payload.len() as u64);
        put(&mut record, checksum(&payload));
        record.extend_from_slice(&payload);
        self.poisoned = true;
        self.file.write_all(&record)?;
        self.file.sync_all()?;
        self.poisoned = false;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn every_torn_tail_recovers_previous_acknowledged_state() {
        let path = std::env::temp_dir().join(format!("raftkv-journal-{}", std::process::id()));
        let mut first = Node::new(7);
        first.campaign();
        let mut second = first.clone();
        second.campaign();
        let record = |node: &Node| {
            let payload = encode(node).unwrap();
            let mut result = MAGIC.to_vec();
            put(&mut result, payload.len() as u64);
            put(&mut result, checksum(&payload));
            result.extend(payload);
            result
        };
        let prefix = record(&first);
        let tail = record(&second);
        for cut in 0..=tail.len() {
            let mut bytes = prefix.clone();
            bytes.extend_from_slice(&tail[..cut]);
            std::fs::write(&path, bytes).unwrap();
            let (journal, recovered) = Journal::open(&path, 7).unwrap();
            assert_eq!(recovered.term, if cut == tail.len() { 2 } else { 1 });
            assert_eq!(recovered.voted_for, Some(7));
            drop(journal);
        }
        std::fs::remove_file(path).unwrap();
    }
    #[test]
    fn malformed_payload_is_rejected() {
        for length in 0..41 {
            assert!(decode(&vec![0; length]).is_err());
        }
    }
}
