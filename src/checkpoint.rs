//! Immutable checkpoint artifacts. A later manifest/compaction layer selects active files.
use crate::{Node, kv::StateMachine};
use std::{
    fs::{File, OpenOptions},
    io::{self, Read, Write},
    path::Path,
};

const LIMIT: usize = 64 * 1024 * 1024;
const MAGIC: &[u8; 8] = b"RKCP0001";

pub struct Checkpoint {
    pub index: usize,
    pub term: u64,
    pub application: StateMachine,
}
fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
fn checksum(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf29ce484222325, |value, byte| {
        (value ^ u64::from(*byte)).wrapping_mul(0x100000001b3)
    })
}
impl Checkpoint {
    pub fn capture(node: &Node, application: &StateMachine) -> io::Result<Self> {
        if application.applied > node.commit || node.commit > node.log.len() {
            return Err(invalid("snapshot is beyond committed log"));
        }
        let index = application.applied;
        let term = if index == 0 {
            0
        } else {
            node.log[index - 1].term
        };
        Ok(Self {
            index,
            term,
            application: application.clone(),
        })
    }
    pub fn encode(&self) -> io::Result<Vec<u8>> {
        if self.application.applied != self.index || (self.index == 0 && self.term != 0) {
            return Err(invalid("checkpoint metadata mismatch"));
        }
        let payload = self.application.snapshot().map_err(invalid)?;
        let mut bytes = MAGIC.to_vec();
        bytes.extend((self.index as u64).to_le_bytes());
        bytes.extend(self.term.to_le_bytes());
        bytes.extend((payload.len() as u64).to_le_bytes());
        bytes.extend(payload);
        let sum = checksum(&bytes);
        bytes.extend(sum.to_le_bytes());
        Ok(bytes)
    }
    pub fn decode(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() < 40 || bytes.len() > LIMIT + 40 || &bytes[..8] != MAGIC {
            return Err(invalid("checkpoint format"));
        }
        let integer = |offset: usize| {
            u64::from_le_bytes(
                bytes[offset..offset + 8]
                    .try_into()
                    .expect("checked header"),
            )
        };
        let index = usize::try_from(integer(8)).map_err(|_| invalid("index overflow"))?;
        let term = integer(16);
        let length = usize::try_from(integer(24)).map_err(|_| invalid("length overflow"))?;
        if length > LIMIT || length + 40 != bytes.len() {
            return Err(invalid("checkpoint length"));
        }
        if checksum(&bytes[..bytes.len() - 8]) != integer(bytes.len() - 8) {
            return Err(invalid("checkpoint checksum"));
        }
        let application =
            StateMachine::restore_snapshot(&bytes[32..32 + length]).map_err(invalid)?;
        if application.applied != index || (index == 0 && term != 0) {
            return Err(invalid("checkpoint metadata mismatch"));
        }
        Ok(Self {
            index,
            term,
            application,
        })
    }
    /// Create a fresh immutable artifact; never overwrite a previous checkpoint.
    /// A partial artifact is rejected on load. No active manifest is changed here.
    pub fn write_new(&self, path: impl AsRef<Path>) -> io::Result<()> {
        let bytes = self.encode()?;
        let mut file = OpenOptions::new().write(true).create_new(true).open(path)?;
        file.write_all(&bytes)?;
        file.sync_all()
    }
    pub fn read(path: impl AsRef<Path>) -> io::Result<Self> {
        let file = File::open(path)?;
        let mut bytes = Vec::new();
        file.take((LIMIT + 41) as u64).read_to_end(&mut bytes)?;
        Self::decode(&bytes)
    }
    pub fn replay_suffix(mut self, node: &Node) -> io::Result<StateMachine> {
        if self.index > node.commit
            || (self.index > 0
                && node.log.get(self.index - 1).map(|entry| entry.term) != Some(self.term))
        {
            return Err(invalid("checkpoint does not match committed log"));
        }
        self.application.apply_committed(node).map_err(invalid)?;
        Ok(self.application)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Entry,
        kv::{Command, Operation},
    };
    fn fixture() -> (Node, StateMachine) {
        let mut node = Node::new(1);
        node.term = 2;
        let mut app = StateMachine::default();
        for sequence in 1..=4 {
            let command = Command {
                client: 1,
                sequence,
                operation: Operation::Put("key".into(), format!("v{sequence}")),
            };
            node.log.push(Entry {
                term: 2,
                command: command.encode(),
            });
            if sequence <= 2 {
                app.apply(command);
            }
        }
        node.commit = 4;
        (node, app)
    }
    #[test]
    fn checkpoint_plus_suffix_equals_full_replay() {
        let (node, app) = fixture();
        let encoded = Checkpoint::capture(&node, &app).unwrap().encode().unwrap();
        let restored = Checkpoint::decode(&encoded)
            .unwrap()
            .replay_suffix(&node)
            .unwrap();
        let mut complete = StateMachine::default();
        complete.apply_committed(&node).unwrap();
        assert_eq!(restored, complete);
        for length in 0..encoded.len() {
            assert!(Checkpoint::decode(&encoded[..length]).is_err());
        }
        for offset in 0..encoded.len() {
            let mut corrupt = encoded.clone();
            corrupt[offset] ^= 1;
            assert!(Checkpoint::decode(&corrupt).is_err());
        }
    }
    #[test]
    fn mismatched_log_is_rejected() {
        let (mut node, app) = fixture();
        let checkpoint = Checkpoint::capture(&node, &app).unwrap();
        node.log[1].term = 1;
        assert!(checkpoint.replay_suffix(&node).is_err());
    }
    #[test]
    fn persisted_checkpoint_cannot_overwrite_previous_artifact() {
        let (node, app) = fixture();
        let checkpoint = Checkpoint::capture(&node, &app).unwrap();
        let path = std::env::temp_dir().join(format!("raftkv-checkpoint-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        checkpoint.write_new(&path).unwrap();
        assert_eq!(
            checkpoint.write_new(&path).unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(Checkpoint::read(&path).unwrap().application, app);
        std::fs::remove_file(path).unwrap();
    }
}
