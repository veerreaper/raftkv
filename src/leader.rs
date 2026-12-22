//! Fixed-membership leader progress. Replies are tied to their original requests.
use crate::{AppendRequest, Entry, Node, Reply, Role, VoteRequest};
use std::collections::{BTreeMap, BTreeSet};

pub struct Progress {
    members: BTreeSet<u64>,
    votes: BTreeSet<u64>,
    next: BTreeMap<u64, usize>,
    matched: BTreeMap<u64, usize>,
}

impl Progress {
    pub fn needs_snapshot(&self, node: &Node, peer: u64) -> bool {
        node.role == Role::Leader
            && peer != node.id
            && self
                .next
                .get(&peer)
                .is_some_and(|next| *next < node.base_index)
    }
    pub fn new(members: impl IntoIterator<Item = u64>, node: &Node) -> Result<Self, &'static str> {
        let members: BTreeSet<_> = members.into_iter().collect();
        if !members.contains(&node.id) {
            return Err("local node missing from membership");
        }
        Ok(Self {
            members,
            votes: BTreeSet::new(),
            next: BTreeMap::new(),
            matched: BTreeMap::new(),
        })
    }

    pub fn campaign(&mut self, node: &mut Node) -> VoteRequest {
        self.votes.clear();
        self.next.clear();
        self.matched.clear();
        let request = node.campaign();
        self.votes.insert(node.id);
        self.promote(node);
        request
    }

    fn promote(&mut self, node: &mut Node) {
        if node.role == Role::Candidate && self.votes.len() > self.members.len() / 2 {
            node.role = Role::Leader;
            for peer in &self.members {
                self.next.insert(*peer, node.last_index());
                self.matched.insert(*peer, 0);
            }
        }
    }

    pub fn vote_reply(&mut self, node: &mut Node, peer: u64, term: u64, reply: &Reply) {
        if !self.members.contains(&peer) {
            return;
        }
        node.observe_term(reply.term);
        if node.role != Role::Candidate || term != node.term || reply.term != node.term {
            return;
        }
        if reply.accepted {
            self.votes.insert(peer);
            self.promote(node);
        }
    }

    pub fn propose(&mut self, node: &mut Node, command: Vec<u8>) -> Result<usize, &'static str> {
        if node.role != Role::Leader {
            return Err("not leader");
        }
        node.log.push(Entry {
            term: node.term,
            command,
        });
        self.advance_commit(node);
        Ok(node.last_index())
    }

    pub fn append_request(&self, node: &Node, peer: u64) -> Option<AppendRequest> {
        if node.role != Role::Leader || peer == node.id {
            return None;
        }
        let next = *self.next.get(&peer)?;
        Some(AppendRequest {
            term: node.term,
            previous_index: next,
            previous_term: node.term_at(next)?,
            entries: node.entries_after(next)?.to_vec(),
            leader_commit: node.commit,
        })
    }

    pub fn append_reply(
        &mut self,
        node: &mut Node,
        peer: u64,
        request: &AppendRequest,
        reply: &Reply,
    ) {
        if !self.members.contains(&peer) || peer == node.id {
            return;
        }
        node.observe_term(reply.term);
        if node.role != Role::Leader || request.term != node.term || reply.term != node.term {
            return;
        }
        if reply.accepted {
            let acknowledged = request.previous_index + request.entries.len();
            let matched = self.matched.entry(peer).or_default();
            *matched = (*matched).max(acknowledged);
            self.next.insert(peer, *matched);
            self.advance_commit(node);
        } else if self.next.get(&peer) == Some(&request.previous_index) {
            let floor = *self.matched.get(&peer).unwrap_or(&0);
            self.next
                .insert(peer, request.previous_index.saturating_sub(1).max(floor));
        }
    }

    fn advance_commit(&self, node: &mut Node) {
        for index in (node.commit + 1..=node.last_index()).rev() {
            let acknowledgments = self
                .members
                .iter()
                .filter(|peer| {
                    **peer == node.id || self.matched.get(peer).copied().unwrap_or(0) >= index
                })
                .count();
            if acknowledgments > self.members.len() / 2 && node.term_at(index) == Some(node.term) {
                node.commit = index;
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn elected() -> (Node, Progress) {
        let mut node = Node::new(1);
        let mut progress = Progress::new([1, 2, 3], &node).unwrap();
        let request = progress.campaign(&mut node);
        progress.vote_reply(
            &mut node,
            2,
            request.term,
            &Reply {
                term: request.term,
                accepted: true,
            },
        );
        (node, progress)
    }

    #[test]
    fn duplicate_votes_do_not_form_quorum() {
        let mut node = Node::new(1);
        let mut progress = Progress::new([1, 2, 3, 4, 5], &node).unwrap();
        let request = progress.campaign(&mut node);
        for _ in 0..10 {
            progress.vote_reply(
                &mut node,
                2,
                request.term,
                &Reply {
                    term: request.term,
                    accepted: true,
                },
            );
        }
        assert_eq!(node.role, Role::Candidate);
    }

    #[test]
    fn majority_ack_commits_and_higher_term_demotes() {
        let (mut node, mut progress) = elected();
        let mut follower = Node::new(2);
        progress.propose(&mut node, b"write".to_vec()).unwrap();
        assert_eq!(node.commit, 0);
        let request = progress.append_request(&node, 2).unwrap();
        let reply = follower.append_entries(&request);
        progress.append_reply(&mut node, 2, &request, &reply);
        assert_eq!(node.commit, 1);
        progress.append_reply(
            &mut node,
            2,
            &request,
            &Reply {
                term: 9,
                accepted: false,
            },
        );
        assert_eq!(node.role, Role::Follower);
        assert!(progress.propose(&mut node, vec![]).is_err());
    }

    #[test]
    fn old_term_entry_requires_current_term_entry_to_commit() {
        let mut node = Node::new(1);
        node.term = 1;
        node.log.push(Entry {
            term: 1,
            command: vec![1],
        });
        let mut progress = Progress::new([1, 2, 3], &node).unwrap();
        let vote = progress.campaign(&mut node);
        progress.vote_reply(
            &mut node,
            2,
            vote.term,
            &Reply {
                term: vote.term,
                accepted: true,
            },
        );
        let request = progress.append_request(&node, 2).unwrap();
        progress.append_reply(
            &mut node,
            2,
            &request,
            &Reply {
                term: vote.term,
                accepted: true,
            },
        );
        assert_eq!(node.commit, 0);
        progress.propose(&mut node, vec![]).unwrap();
        let request = progress.append_request(&node, 2).unwrap();
        progress.append_reply(
            &mut node,
            2,
            &request,
            &Reply {
                term: vote.term,
                accepted: true,
            },
        );
        assert_eq!(node.commit, 2);
    }
}
