//! Application snapshot codec, including cached client results.
use super::{Command, Operation, Outcome, StateMachine};

const LIMIT: usize = 64 * 1024 * 1024;
fn put(out: &mut Vec<u8>, value: usize) {
    out.extend((value as u64).to_le_bytes());
}
fn field(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), &'static str> {
    if out.len().saturating_add(8).saturating_add(bytes.len()) > LIMIT {
        return Err("snapshot too large");
    }
    put(out, bytes.len());
    out.extend(bytes);
    Ok(())
}
fn take<'a>(input: &mut &'a [u8], size: usize) -> Result<&'a [u8], &'static str> {
    let bytes = input.get(..size).ok_or("truncated snapshot")?;
    *input = &input[size..];
    Ok(bytes)
}
fn number(input: &mut &[u8]) -> Result<usize, &'static str> {
    usize::try_from(u64::from_le_bytes(
        take(input, 8)?.try_into().map_err(|_| "number")?,
    ))
    .map_err(|_| "number overflow")
}
fn bytes<'a>(input: &mut &'a [u8]) -> Result<&'a [u8], &'static str> {
    let size = number(input)?;
    take(input, size)
}
fn string(input: &mut &[u8]) -> Result<String, &'static str> {
    Ok(std::str::from_utf8(bytes(input)?)
        .map_err(|_| "invalid UTF-8")?
        .to_owned())
}

impl StateMachine {
    pub fn snapshot(&self) -> Result<Vec<u8>, &'static str> {
        let mut out = b"KVSNAP01".to_vec();
        put(&mut out, self.applied);
        put(&mut out, self.values.len());
        for (key, value) in &self.values {
            field(&mut out, key.as_bytes())?;
            field(&mut out, value.as_bytes())?;
        }
        put(&mut out, self.sessions.len());
        for (command, outcome) in self.sessions.values() {
            field(&mut out, &command.encode())?;
            match outcome {
                Outcome::Value(None) => out.push(0),
                Outcome::Value(Some(value)) => {
                    out.push(1);
                    field(&mut out, value.as_bytes())?;
                }
                Outcome::Swapped(false) => out.push(2),
                Outcome::Swapped(true) => out.push(3),
                _ => return Err("invalid cached outcome"),
            }
        }
        if out.len() > LIMIT {
            return Err("snapshot too large");
        }
        Ok(out)
    }

    /// Decode fully before replacing live state. Transport/storage adds integrity protection.
    pub fn restore_snapshot(mut input: &[u8]) -> Result<Self, &'static str> {
        if input.len() > LIMIT || take(&mut input, 8)? != b"KVSNAP01" {
            return Err("snapshot version or size");
        }
        let applied = number(&mut input)?;
        let count = number(&mut input)?;
        if count > input.len() / 16 {
            return Err("invalid value count");
        }
        let mut state = Self {
            applied,
            ..Self::default()
        };
        for _ in 0..count {
            let key = string(&mut input)?;
            let value = string(&mut input)?;
            if state.values.insert(key, value).is_some() {
                return Err("duplicate snapshot key");
            }
        }
        let count = number(&mut input)?;
        if count > applied || count > input.len() / 9 {
            return Err("invalid session count");
        }
        for _ in 0..count {
            let command = Command::decode(bytes(&mut input)?)?;
            let outcome = match take(&mut input, 1)?[0] {
                0 => Outcome::Value(None),
                1 => Outcome::Value(Some(string(&mut input)?)),
                2 => Outcome::Swapped(false),
                3 => Outcome::Swapped(true),
                _ => return Err("invalid outcome"),
            };
            if matches!(command.operation, Operation::CompareAndSwap(..))
                != matches!(outcome, Outcome::Swapped(_))
            {
                return Err("outcome does not match operation");
            }
            if state
                .sessions
                .insert(command.client, (command, outcome))
                .is_some()
            {
                return Err("duplicate client");
            }
        }
        if !input.is_empty() {
            return Err("trailing snapshot bytes");
        }
        Ok(state)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn repeated_restore_preserves_subsequent_command_results() {
        let mut uninterrupted = StateMachine::default();
        let mut restored = StateMachine::default();
        for sequence in 1..=1000 {
            let key = format!("key-{}", sequence % 17);
            let operation = match sequence % 4 {
                0 => Operation::Put(key, format!("value-{sequence}")),
                1 => Operation::Get(key),
                2 => Operation::Delete(key),
                _ => Operation::CompareAndSwap(key, None, Some("created".into())),
            };
            let command = Command {
                client: sequence % 7,
                sequence,
                operation,
            };
            assert_eq!(
                uninterrupted.apply(command.clone()),
                restored.apply(command)
            );
            if sequence % 13 == 0 {
                restored = StateMachine::restore_snapshot(&restored.snapshot().unwrap()).unwrap();
            }
            assert_eq!(uninterrupted, restored);
        }
    }
    #[test]
    fn restore_retains_values_and_original_retry_outcome() {
        let mut original = StateMachine::default();
        let request = Command {
            client: 1,
            sequence: 1,
            operation: Operation::CompareAndSwap("key".into(), None, Some("first".into())),
        };
        original.apply(request.clone());
        original.apply(Command {
            client: 2,
            sequence: 1,
            operation: Operation::Put("key".into(), "changed".into()),
        });
        let snapshot = original.snapshot().unwrap();
        let mut restored = StateMachine::restore_snapshot(&snapshot).unwrap();
        assert_eq!(restored, original);
        assert_eq!(restored.apply(request), Outcome::Swapped(true));
        assert_eq!(
            restored.apply(Command {
                client: 1,
                sequence: 2,
                operation: Operation::Get("key".into())
            }),
            Outcome::Value(Some("changed".into()))
        );
    }
    #[test]
    fn truncated_and_extended_snapshots_rejected() {
        let snapshot = StateMachine::default().snapshot().unwrap();
        for length in 0..snapshot.len() {
            assert!(StateMachine::restore_snapshot(&snapshot[..length]).is_err());
        }
        let mut extended = snapshot;
        extended.push(0);
        assert!(StateMachine::restore_snapshot(&extended).is_err());
    }
    #[test]
    fn large_declared_count_rejected_without_allocation() {
        let mut snapshot = StateMachine::default().snapshot().unwrap();
        snapshot[16..24].copy_from_slice(&u64::MAX.to_le_bytes());
        assert!(StateMachine::restore_snapshot(&snapshot).is_err());
    }
}
