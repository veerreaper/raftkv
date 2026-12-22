//! Bounded client admission and commit-gated completion for the node runtime.
use crate::{
    Role,
    checkpoint::Checkpoint,
    durable::DurableNode,
    kv::{Command, Outcome, StateMachine},
};
use std::{collections::BTreeMap, io};

#[derive(Debug, PartialEq, Eq)]
pub enum Completion {
    Pending,
    Committed(Outcome),
    RetryUnknown,
}

struct Ticket {
    command: Command,
    index: usize,
    term: u64,
}

pub struct Clients {
    pending: BTreeMap<u64, Ticket>,
    limit: usize,
}

impl Clients {
    pub fn new(limit: usize) -> Self {
        Self {
            pending: BTreeMap::new(),
            limit,
        }
    }
    /// One outstanding request per client; repeated identical submission is idempotent.
    pub fn submit(&mut self, node: &mut DurableNode, command: Command) -> io::Result<usize> {
        if let Some(ticket) = self.pending.get(&command.client) {
            if ticket.command == command {
                return Ok(ticket.index);
            }
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "client already has an outstanding request",
            ));
        }
        if self.pending.len() >= self.limit {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "client admission limit",
            ));
        }
        let bytes = command.encode();
        Command::decode(&bytes)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        if bytes.len() > crate::wire::MAX_FRAME / 2 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "client command too large",
            ));
        }
        let index = node.propose(bytes)?;
        self.pending.insert(
            command.client,
            Ticket {
                command,
                index,
                term: node.state().term,
            },
        );
        Ok(index)
    }
    /// Unknown means the caller must retry the same client/sequence, not assume failure.
    pub fn poll(&mut self, node: &DurableNode, client: u64) -> io::Result<Completion> {
        node.healthy()?;
        let ticket = self
            .pending
            .get(&client)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no pending client request"))?;
        let state = node.state();
        let result = if state.commit >= ticket.index {
            if state.entry_at(ticket.index).is_none_or(|entry| {
                entry.term != ticket.term || entry.command != ticket.command.encode()
            }) {
                Completion::RetryUnknown
            } else {
                // Reconstruct exactly through this request, not a later request's result.
                let mut application = if state.checkpoint.is_empty() {
                    StateMachine::default()
                } else {
                    Checkpoint::decode(&state.checkpoint)?.application
                };
                let mut result = None;
                while application.applied < ticket.index {
                    let entry = state
                        .entry_at(application.applied + 1)
                        .ok_or_else(|| io::Error::other("missing committed entry"))?;
                    let command = Command::decode(&entry.command).map_err(io::Error::other)?;
                    result = Some(application.apply(command));
                }
                Completion::Committed(
                    result.ok_or_else(|| io::Error::other("missing application result"))?,
                )
            }
        } else if state.role != Role::Leader || state.term != ticket.term {
            Completion::RetryUnknown
        } else {
            Completion::Pending
        };
        if result != Completion::Pending {
            self.pending.remove(&client);
        }
        Ok(result)
    }
    pub fn abandon(&mut self, client: u64) {
        self.pending.remove(&client);
    }
}
