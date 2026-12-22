//! Event-driven integration of durable protocol state and election timers.
use crate::{
    Reply,
    durable::DurableNode,
    timer::{Action, Timer},
    wire::Message,
};
use std::io;

pub struct Engine {
    pub node: DurableNode,
    timer: Timer,
    peers: Vec<u64>,
}
impl Engine {
    /// Peers must match the fixed membership supplied to DurableNode::open.
    pub fn new(node: DurableNode, timer: Timer, peers: Vec<u64>) -> Self {
        Self { node, timer, peers }
    }
    pub fn tick(&mut self, now: u64) -> io::Result<Vec<(u64, Message)>> {
        let action = self
            .timer
            .poll(now, &self.node.state().role)
            .map_err(io::Error::other)?;
        let mut outgoing = Vec::new();
        match action {
            Some(Action::Campaign) => {
                let request = self.node.campaign()?;
                for peer in &self.peers {
                    if *peer != self.node.state().id {
                        outgoing.push((*peer, Message::Vote(request.clone())));
                    }
                }
            }
            Some(Action::Heartbeat) => {
                for peer in &self.peers {
                    if let Some(request) = self.node.replication_message(*peer)? {
                        outgoing.push((*peer, request));
                    }
                }
            }
            None => {}
        }
        Ok(outgoing)
    }
    pub fn receive(&mut self, now: u64, request: Message) -> io::Result<Reply> {
        match request {
            Message::Snapshot { term, data } => {
                let current = term >= self.node.state().term;
                let reply = self.node.install_snapshot(term, &data)?;
                if current {
                    self.timer.contact(now).map_err(io::Error::other)?;
                }
                Ok(reply)
            }
            Message::Vote(vote) => {
                let reply = self.node.request_vote(&vote)?;
                if reply.accepted {
                    self.timer.contact(now).map_err(io::Error::other)?;
                }
                Ok(reply)
            }
            Message::Append(append) => {
                let current = append.term >= self.node.state().term;
                let reply = self.node.append_entries(&append)?;
                if current {
                    self.timer.contact(now).map_err(io::Error::other)?;
                }
                Ok(reply)
            }
            Message::Response(_) => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected request",
            )),
        }
    }
    pub fn response(&mut self, peer: u64, request: &Message, reply: &Reply) -> io::Result<()> {
        match request {
            Message::Snapshot { term, data } => {
                let snapshot = crate::checkpoint::Checkpoint::decode(data)?;
                let acknowledged = crate::AppendRequest {
                    term: *term,
                    previous_index: snapshot.index,
                    previous_term: snapshot.term,
                    entries: Vec::new(),
                    leader_commit: snapshot.index,
                };
                self.node.append_reply(peer, &acknowledged, reply)
            }
            Message::Vote(vote) => self.node.vote_reply(peer, vote.term, reply),
            Message::Append(append) => self.node.append_reply(peer, append, reply),
            Message::Response(_) => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected original request",
            )),
        }
    }
}
