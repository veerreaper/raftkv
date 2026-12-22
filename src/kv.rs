//! Deterministic KV application. Reads must also pass through the replicated log.
use std::collections::BTreeMap;
mod snapshot;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Operation {
    Get(String),
    Put(String, String),
    Delete(String),
    CompareAndSwap(String, Option<String>, Option<String>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Command {
    pub client: u64,
    pub sequence: u64,
    pub operation: Operation,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Value(Option<String>),
    Swapped(bool),
    StaleRequest,
    ReusedSequence,
}

#[derive(Default, Clone, Debug, PartialEq, Eq)]
pub struct StateMachine {
    values: BTreeMap<String, String>,
    sessions: BTreeMap<u64, (Command, Outcome)>,
    pub applied: usize,
}

impl StateMachine {
    pub fn apply_committed(&mut self, node: &crate::Node) -> Result<Vec<Outcome>, &'static str> {
        if node.commit > node.last_index() || self.applied > node.commit {
            return Err("invalid applied index");
        }
        let mut outcomes = Vec::new();
        while self.applied < node.commit {
            let entry = node
                .entry_at(self.applied + 1)
                .ok_or("application needs snapshot before retained log")?;
            let command = Command::decode(&entry.command)?;
            outcomes.push(self.apply(command));
        }
        Ok(outcomes)
    }
    /// Apply once per committed log position, in increasing order.
    /// Clients keep a single outstanding request and increase their sequence monotonically.
    pub fn apply(&mut self, command: Command) -> Outcome {
        self.applied += 1;
        if let Some((previous, outcome)) = self.sessions.get(&command.client) {
            if command.sequence < previous.sequence {
                return Outcome::StaleRequest;
            }
            if command.sequence == previous.sequence {
                return if command == *previous {
                    outcome.clone()
                } else {
                    Outcome::ReusedSequence
                };
            }
        }
        let outcome = match &command.operation {
            Operation::Get(key) => Outcome::Value(self.values.get(key).cloned()),
            Operation::Put(key, value) => {
                Outcome::Value(self.values.insert(key.clone(), value.clone()))
            }
            Operation::Delete(key) => Outcome::Value(self.values.remove(key)),
            Operation::CompareAndSwap(key, expected, replacement) => {
                let matches = self.values.get(key) == expected.as_ref();
                if matches {
                    match replacement {
                        Some(value) => {
                            self.values.insert(key.clone(), value.clone());
                        }
                        None => {
                            self.values.remove(key);
                        }
                    }
                }
                Outcome::Swapped(matches)
            }
        };
        self.sessions
            .insert(command.client, (command, outcome.clone()));
        outcome
    }
}

impl Command {
    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = b"KV01".to_vec();
        bytes.extend(self.client.to_le_bytes());
        bytes.extend(self.sequence.to_le_bytes());
        fn field(bytes: &mut Vec<u8>, value: Option<&str>) {
            bytes.push(u8::from(value.is_some()));
            if let Some(value) = value {
                bytes.extend((value.len() as u64).to_le_bytes());
                bytes.extend(value.as_bytes());
            }
        }
        match &self.operation {
            Operation::Get(key) => {
                bytes.push(0);
                field(&mut bytes, Some(key));
            }
            Operation::Put(key, value) => {
                bytes.push(1);
                field(&mut bytes, Some(key));
                field(&mut bytes, Some(value));
            }
            Operation::Delete(key) => {
                bytes.push(2);
                field(&mut bytes, Some(key));
            }
            Operation::CompareAndSwap(key, old, new) => {
                bytes.push(3);
                field(&mut bytes, Some(key));
                field(&mut bytes, old.as_deref());
                field(&mut bytes, new.as_deref());
            }
        }
        bytes
    }

    pub fn decode(mut bytes: &[u8]) -> Result<Self, &'static str> {
        fn take<'a>(bytes: &mut &'a [u8], count: usize) -> Result<&'a [u8], &'static str> {
            let result = bytes.get(..count).ok_or("truncated command")?;
            *bytes = &bytes[count..];
            Ok(result)
        }
        fn integer(bytes: &mut &[u8]) -> Result<u64, &'static str> {
            Ok(u64::from_le_bytes(
                take(bytes, 8)?.try_into().map_err(|_| "integer")?,
            ))
        }
        fn field(bytes: &mut &[u8]) -> Result<Option<String>, &'static str> {
            match take(bytes, 1)?[0] {
                0 => Ok(None),
                1 => {
                    let count = usize::try_from(integer(bytes)?).map_err(|_| "length")?;
                    if count > 1024 * 1024 {
                        return Err("field too large");
                    }
                    Ok(Some(
                        std::str::from_utf8(take(bytes, count)?)
                            .map_err(|_| "utf8")?
                            .to_owned(),
                    ))
                }
                _ => Err("field flag"),
            }
        }
        if take(&mut bytes, 4)? != b"KV01" {
            return Err("version");
        }
        let client = integer(&mut bytes)?;
        let sequence = integer(&mut bytes)?;
        let tag = take(&mut bytes, 1)?[0];
        let key = field(&mut bytes)?.ok_or("missing key")?;
        let operation = match tag {
            0 => Operation::Get(key),
            1 => Operation::Put(key, field(&mut bytes)?.ok_or("missing value")?),
            2 => Operation::Delete(key),
            3 => Operation::CompareAndSwap(key, field(&mut bytes)?, field(&mut bytes)?),
            _ => return Err("operation"),
        };
        if !bytes.is_empty() {
            return Err("trailing data");
        }
        Ok(Self {
            client,
            sequence,
            operation,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn retry_cas_returns_original_result_without_second_mutation() {
        let mut state = StateMachine::default();
        let request = Command {
            client: 1,
            sequence: 1,
            operation: Operation::CompareAndSwap("key".into(), None, Some("first".into())),
        };
        assert_eq!(state.apply(request.clone()), Outcome::Swapped(true));
        state.apply(Command {
            client: 2,
            sequence: 1,
            operation: Operation::Put("key".into(), "second".into()),
        });
        assert_eq!(state.apply(request), Outcome::Swapped(true));
        assert_eq!(
            state.apply(Command {
                client: 1,
                sequence: 2,
                operation: Operation::Get("key".into())
            }),
            Outcome::Value(Some("second".into()))
        );
    }
    #[test]
    fn command_codec_handles_unicode_and_rejects_all_truncations() {
        let command = Command {
            client: 9,
            sequence: 88,
            operation: Operation::CompareAndSwap("खर्च".into(), Some("old".into()), None),
        };
        let bytes = command.encode();
        assert_eq!(Command::decode(&bytes).unwrap(), command);
        for length in 0..bytes.len() {
            assert!(Command::decode(&bytes[..length]).is_err());
        }
        let mut trailing = bytes;
        trailing.push(0);
        assert!(Command::decode(&trailing).is_err());
    }
}
