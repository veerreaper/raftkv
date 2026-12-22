//! Durable protocol boundary: no successful reply escapes before persistence.
use crate::{AppendRequest, Node, Reply, VoteRequest, leader::Progress, storage::Journal};
use std::{io, path::Path};

pub struct DurableNode {
    node: Node,
    progress: Progress,
    journal: Journal,
    failed: bool,
}

impl DurableNode {
    pub fn open(
        path: impl AsRef<Path>,
        id: u64,
        members: impl IntoIterator<Item = u64>,
    ) -> io::Result<Self> {
        let (journal, node) = Journal::open(path, id)?;
        let progress = Progress::new(members, &node)
            .map_err(|message| io::Error::new(io::ErrorKind::InvalidInput, message))?;
        Ok(Self {
            node,
            progress,
            journal,
            failed: false,
        })
    }
    pub fn state(&self) -> &Node {
        &self.node
    }
    pub fn replication_message(&self, peer: u64) -> io::Result<Option<crate::wire::Message>> {
        self.healthy()?;
        if self.progress.needs_snapshot(&self.node, peer) {
            return Ok(Some(crate::wire::Message::Snapshot {
                term: self.node.term,
                data: self.node.checkpoint.clone(),
            }));
        }
        Ok(self
            .progress
            .append_request(&self.node, peer)
            .map(crate::wire::Message::Append))
    }
    pub fn install_snapshot(&mut self, term: u64, bytes: &[u8]) -> io::Result<Reply> {
        self.healthy()?;
        let reply = self
            .node
            .install_snapshot(term, bytes)
            .map_err(|message| io::Error::new(io::ErrorKind::InvalidData, message))?;
        self.persist()?;
        Ok(reply)
    }
    pub fn compact(&mut self, application: &crate::kv::StateMachine) -> io::Result<()> {
        self.healthy()?;
        let checkpoint = crate::checkpoint::Checkpoint::capture(&self.node, application)?;
        self.node.compact(&checkpoint).map_err(io::Error::other)?;
        self.persist()
    }
    pub fn restore_application(&self) -> io::Result<crate::kv::StateMachine> {
        self.healthy()?;
        if !self.node.checkpoint.is_empty() {
            crate::checkpoint::Checkpoint::decode(&self.node.checkpoint)?.replay_suffix(&self.node)
        } else {
            let mut app = crate::kv::StateMachine::default();
            app.apply_committed(&self.node).map_err(io::Error::other)?;
            Ok(app)
        }
    }
    pub(crate) fn healthy(&self) -> io::Result<()> {
        if self.failed {
            Err(io::Error::other(
                "node stopped after persistence failure; reopen to recover",
            ))
        } else {
            Ok(())
        }
    }
    fn persist(&mut self) -> io::Result<()> {
        self.failed = true;
        self.journal.persist(&self.node)?;
        self.failed = false;
        Ok(())
    }
    pub fn campaign(&mut self) -> io::Result<VoteRequest> {
        self.healthy()?;
        let request = self.progress.campaign(&mut self.node);
        self.persist()?;
        Ok(request)
    }
    pub fn request_vote(&mut self, request: &VoteRequest) -> io::Result<Reply> {
        self.healthy()?;
        let reply = self.node.request_vote(request);
        self.persist()?;
        Ok(reply)
    }
    pub fn append_entries(&mut self, request: &AppendRequest) -> io::Result<Reply> {
        self.healthy()?;
        let reply = self.node.append_entries(request);
        self.persist()?;
        Ok(reply)
    }
    pub fn vote_reply(&mut self, peer: u64, term: u64, reply: &Reply) -> io::Result<()> {
        self.healthy()?;
        self.progress.vote_reply(&mut self.node, peer, term, reply);
        self.persist()
    }
    pub fn propose(&mut self, command: Vec<u8>) -> io::Result<usize> {
        self.healthy()?;
        let index = self
            .progress
            .propose(&mut self.node, command)
            .map_err(io::Error::other)?;
        self.persist()?;
        Ok(index)
    }
    pub fn append_request(&self, peer: u64) -> io::Result<Option<AppendRequest>> {
        self.healthy()?;
        Ok(self.progress.append_request(&self.node, peer))
    }
    pub fn append_reply(
        &mut self,
        peer: u64,
        request: &AppendRequest,
        reply: &Reply,
    ) -> io::Result<()> {
        self.healthy()?;
        self.progress
            .append_reply(&mut self.node, peer, request, reply);
        self.persist()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Entry, Role};
    #[test]
    fn acknowledged_vote_and_log_survive_reopen() {
        let path = std::env::temp_dir().join(format!("raftkv-durable-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        {
            let mut node = DurableNode::open(&path, 1, [1, 2, 3]).unwrap();
            assert!(
                node.request_vote(&VoteRequest {
                    term: 4,
                    candidate: 2,
                    last_index: 0,
                    last_term: 0
                })
                .unwrap()
                .accepted
            );
            assert!(
                node.append_entries(&AppendRequest {
                    term: 4,
                    previous_index: 0,
                    previous_term: 0,
                    entries: vec![Entry {
                        term: 4,
                        command: b"persisted".to_vec()
                    }],
                    leader_commit: 1
                })
                .unwrap()
                .accepted
            );
        }
        {
            let mut recovered = DurableNode::open(&path, 1, [1, 2, 3]).unwrap();
            assert_eq!(recovered.state().term, 4);
            assert_eq!(recovered.state().commit, 1);
            assert_eq!(recovered.state().log[0].command, b"persisted");
            assert_eq!(recovered.state().role, Role::Follower);
            assert!(
                !recovered
                    .request_vote(&VoteRequest {
                        term: 4,
                        candidate: 3,
                        last_index: 1,
                        last_term: 4
                    })
                    .unwrap()
                    .accepted
            );
        }
        std::fs::remove_file(path).unwrap();
    }
}
