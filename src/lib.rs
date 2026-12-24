//! Raft protocol state transitions. Transport and durable storage are separate layers.
//! Callers must durably persist term, vote and log before sending RPC responses.

pub mod checkpoint;
pub mod client;
pub mod durable;
pub mod engine;
pub mod history;
pub mod kv;
pub mod leader;
pub mod runtime;
pub mod simulation;
pub mod storage;
pub mod timer;
pub mod transport;
pub mod visual;
pub mod wire;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub term: u64,
    pub command: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Clone, Debug)]
pub struct Node {
    pub id: u64,
    pub term: u64,
    pub voted_for: Option<u64>,
    pub log: Vec<Entry>,
    pub commit: usize,
    pub role: Role,
    pub base_index: usize,
    pub base_term: u64,
    pub checkpoint: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct VoteRequest {
    pub term: u64,
    pub candidate: u64,
    pub last_index: usize,
    pub last_term: u64,
}

#[derive(Clone, Debug)]
pub struct AppendRequest {
    pub term: u64,
    pub previous_index: usize,
    pub previous_term: u64,
    pub entries: Vec<Entry>,
    pub leader_commit: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reply {
    pub term: u64,
    pub accepted: bool,
}

impl Node {
    /// Install a validated leader checkpoint without rolling back committed state.
    pub fn install_snapshot(
        &mut self,
        leader_term: u64,
        bytes: &[u8],
    ) -> Result<Reply, &'static str> {
        if leader_term < self.term {
            return Ok(Reply {
                term: self.term,
                accepted: false,
            });
        }
        let snapshot = checkpoint::Checkpoint::decode(bytes).map_err(|_| "invalid snapshot")?;
        if snapshot.term > leader_term {
            return Err("snapshot term exceeds leader term");
        }
        self.observe_term(leader_term);
        self.role = Role::Follower;
        if snapshot.index <= self.commit {
            return Ok(Reply {
                term: self.term,
                accepted: true,
            });
        }
        if self.term_at(snapshot.index) == Some(snapshot.term) {
            self.log.drain(..snapshot.index - self.base_index);
        } else {
            self.log.clear();
        }
        self.base_index = snapshot.index;
        self.base_term = snapshot.term;
        self.commit = snapshot.index;
        self.checkpoint = bytes.to_vec();
        Ok(Reply {
            term: self.term,
            accepted: true,
        })
    }
    /// Absolute index of the final log entry; zero denotes the initial boundary.
    pub fn last_index(&self) -> usize {
        self.base_index + self.log.len()
    }
    pub fn term_at(&self, index: usize) -> Option<u64> {
        if index == self.base_index {
            Some(self.base_term)
        } else {
            self.entry_at(index).map(|entry| entry.term)
        }
    }
    pub fn entry_at(&self, index: usize) -> Option<&Entry> {
        index
            .checked_sub(self.base_index)?
            .checked_sub(1)
            .and_then(|offset| self.log.get(offset))
    }
    pub fn entries_after(&self, index: usize) -> Option<&[Entry]> {
        self.log.get(index.checked_sub(self.base_index)?..)
    }
    /// Compact only after a validated application checkpoint has been captured.
    /// Persist this entire state before acknowledging further protocol operations.
    pub fn compact(&mut self, checkpoint: &checkpoint::Checkpoint) -> Result<(), &'static str> {
        if checkpoint.index < self.base_index
            || checkpoint.index > self.commit
            || self.term_at(checkpoint.index) != Some(checkpoint.term)
        {
            return Err("checkpoint does not match committed prefix");
        }
        let encoded = checkpoint.encode().map_err(|_| "invalid checkpoint")?;
        self.log.drain(..checkpoint.index - self.base_index);
        self.base_index = checkpoint.index;
        self.base_term = checkpoint.term;
        self.checkpoint = encoded;
        Ok(())
    }
    pub fn new(id: u64) -> Self {
        Self {
            id,
            term: 0,
            voted_for: None,
            log: Vec::new(),
            commit: 0,
            role: Role::Follower,
            base_index: 0,
            base_term: 0,
            checkpoint: Vec::new(),
        }
    }

    fn observe_term(&mut self, term: u64) {
        if term > self.term {
            self.term = term;
            self.voted_for = None;
            self.role = Role::Follower;
        }
    }

    pub fn campaign(&mut self) -> VoteRequest {
        self.term = self.term.checked_add(1).expect("term exhausted");
        self.role = Role::Candidate;
        self.voted_for = Some(self.id);
        VoteRequest {
            term: self.term,
            candidate: self.id,
            last_index: self.last_index(),
            last_term: self.term_at(self.last_index()).expect("last log term"),
        }
    }

    pub fn request_vote(&mut self, request: &VoteRequest) -> Reply {
        self.observe_term(request.term);
        let local = (
            self.term_at(self.last_index()).expect("last log term"),
            self.last_index(),
        );
        let eligible = self.voted_for.is_none() || self.voted_for == Some(request.candidate);
        let accepted = request.term == self.term
            && eligible
            && (request.last_term, request.last_index) >= local;
        if accepted {
            self.voted_for = Some(request.candidate);
        }
        Reply {
            term: self.term,
            accepted,
        }
    }

    pub fn append_entries(&mut self, request: &AppendRequest) -> Reply {
        self.observe_term(request.term);
        if request.term < self.term {
            return Reply {
                term: self.term,
                accepted: false,
            };
        }
        self.role = Role::Follower;
        let previous_matches = self.term_at(request.previous_index) == Some(request.previous_term);
        if !previous_matches {
            return Reply {
                term: self.term,
                accepted: false,
            };
        }
        for (offset, entry) in request.entries.iter().enumerate() {
            let absolute = request.previous_index + offset;
            let index = absolute - self.base_index;
            if let Some(existing) = self.log.get(index)
                && existing.term != entry.term
            {
                // A valid Raft leader cannot overwrite a committed entry.
                if absolute < self.commit {
                    return Reply {
                        term: self.term,
                        accepted: false,
                    };
                }
                self.log.truncate(index);
            }
            if index == self.log.len() {
                self.log.push(entry.clone());
            }
        }
        // A delayed short RPC must not commit an unverified suffix.
        self.commit = self.commit.max(
            request
                .leader_commit
                .min(request.previous_index + request.entries.len()),
        );
        Reply {
            term: self.term,
            accepted: true,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn absolute_log_accessors_handle_initial_and_out_of_range_boundaries() {
        let mut node = Node::new(1);
        assert_eq!(node.last_index(), 0);
        assert_eq!(node.term_at(0), Some(0));
        assert_eq!(node.entry_at(0), None);
        assert_eq!(node.entries_after(0), Some(&[][..]));
        node.log = vec![entry(2), entry(3)];
        assert_eq!(node.last_index(), 2);
        assert_eq!(node.term_at(1), Some(2));
        assert_eq!(node.entry_at(2), Some(&entry(3)));
        assert_eq!(node.entries_after(1), Some(&[entry(3)][..]));
        assert_eq!(node.term_at(3), None);
        assert_eq!(node.entry_at(usize::MAX), None);
        assert_eq!(node.entries_after(usize::MAX), None);
    }
    fn entry(term: u64) -> Entry {
        Entry {
            term,
            command: vec![term as u8],
        }
    }

    #[test]
    fn votes_once_per_term_and_checks_log_freshness() {
        let mut node = Node::new(1);
        node.log = vec![entry(2)];
        let mut vote = VoteRequest {
            term: 3,
            candidate: 2,
            last_index: 9,
            last_term: 1,
        };
        assert!(!node.request_vote(&vote).accepted);
        vote.last_term = 2;
        assert!(node.request_vote(&vote).accepted);
        vote.candidate = 3;
        assert!(!node.request_vote(&vote).accepted);
        vote.term = 4;
        assert!(node.request_vote(&vote).accepted);
    }

    #[test]
    fn stale_append_cannot_demote_candidate() {
        let mut node = Node::new(1);
        node.campaign();
        let request = AppendRequest {
            term: 0,
            previous_index: 0,
            previous_term: 0,
            entries: vec![],
            leader_commit: 0,
        };
        assert!(!node.append_entries(&request).accepted);
        assert_eq!(node.role, Role::Candidate);
    }

    #[test]
    fn conflicting_suffix_replaced_but_short_heartbeat_preserves_suffix() {
        let mut node = Node::new(1);
        node.log = vec![entry(1), entry(2), entry(2)];
        let mut request = AppendRequest {
            term: 3,
            previous_index: 1,
            previous_term: 1,
            entries: vec![],
            leader_commit: 3,
        };
        assert!(node.append_entries(&request).accepted);
        assert_eq!(node.log.len(), 3);
        assert_eq!(node.commit, 1);
        request.entries = vec![entry(3)];
        assert!(node.append_entries(&request).accepted);
        assert_eq!(node.log, vec![entry(1), entry(3)]);
        assert_eq!(node.commit, 2);
    }
}
pub mod lab;
