//! Synchronous deterministic transport harness; time and queued delivery are future layers.
use crate::{Node, Role, leader::Progress};

pub struct Cluster {
    pub nodes: Vec<Node>,
    progress: Vec<Progress>,
    alive: Vec<bool>,
    links: Vec<Vec<bool>>,
}

impl Cluster {
    pub fn is_alive(&self, id: usize) -> bool {
        self.alive[id]
    }
    pub fn new(size: usize) -> Self {
        assert!(size > 0);
        let nodes: Vec<_> = (0..size).map(|id| Node::new(id as u64)).collect();
        let progress = nodes
            .iter()
            .map(|node| Progress::new(0..size as u64, node).unwrap())
            .collect();
        Self {
            nodes,
            progress,
            alive: vec![true; size],
            links: vec![vec![true; size]; size],
        }
    }
    fn connected(&self, a: usize, b: usize) -> bool {
        self.alive[a] && self.alive[b] && self.links[a][b]
    }
    pub fn crash(&mut self, id: usize) {
        self.alive[id] = false;
    }
    pub fn restart(&mut self, id: usize) {
        self.alive[id] = true;
        self.nodes[id].role = Role::Follower;
        self.progress[id] = Progress::new(0..self.nodes.len() as u64, &self.nodes[id]).unwrap();
    }
    pub fn partition(&mut self, left: &[usize]) {
        for a in 0..self.nodes.len() {
            for b in 0..self.nodes.len() {
                self.links[a][b] = left.contains(&a) == left.contains(&b);
            }
        }
    }
    pub fn heal(&mut self) {
        for row in &mut self.links {
            row.fill(true);
        }
    }
    pub fn campaign(&mut self, candidate: usize) {
        if !self.alive[candidate] {
            return;
        }
        let request = self.progress[candidate].campaign(&mut self.nodes[candidate]);
        for peer in 0..self.nodes.len() {
            if peer == candidate || !self.connected(candidate, peer) {
                continue;
            }
            let reply = self.nodes[peer].request_vote(&request);
            self.progress[candidate].vote_reply(
                &mut self.nodes[candidate],
                peer as u64,
                request.term,
                &reply,
            );
        }
    }
    pub fn propose(&mut self, leader: usize, command: Vec<u8>) -> Result<usize, &'static str> {
        if !self.alive[leader] {
            return Err("node stopped");
        }
        self.progress[leader].propose(&mut self.nodes[leader], command)
    }
    pub fn replicate(&mut self, leader: usize) {
        for peer in 0..self.nodes.len() {
            if peer == leader || !self.connected(leader, peer) {
                continue;
            }
            if self.progress[leader].needs_snapshot(&self.nodes[leader], peer as u64) {
                let term = self.nodes[leader].term;
                let data = self.nodes[leader].checkpoint.clone();
                let checkpoint =
                    crate::checkpoint::Checkpoint::decode(&data).expect("valid leader checkpoint");
                let reply = self.nodes[peer]
                    .install_snapshot(term, &data)
                    .expect("valid snapshot installation");
                let acknowledged = crate::AppendRequest {
                    term,
                    previous_index: checkpoint.index,
                    previous_term: checkpoint.term,
                    entries: Vec::new(),
                    leader_commit: checkpoint.index,
                };
                self.progress[leader].append_reply(
                    &mut self.nodes[leader],
                    peer as u64,
                    &acknowledged,
                    &reply,
                );
                continue;
            }
            if let Some(request) =
                self.progress[leader].append_request(&self.nodes[leader], peer as u64)
            {
                let reply = self.nodes[peer].append_entries(&request);
                self.progress[leader].append_reply(
                    &mut self.nodes[leader],
                    peer as u64,
                    &request,
                    &reply,
                );
            }
        }
    }
    pub fn check_safety(&self) -> Result<(), String> {
        for (a, first) in self.nodes.iter().enumerate() {
            for (b, second) in self.nodes.iter().enumerate().skip(a + 1) {
                if self.alive[a]
                    && self.alive[b]
                    && first.role == Role::Leader
                    && second.role == Role::Leader
                    && first.term == second.term
                {
                    return Err(format!("two leaders in term {}", first.term));
                }
                let start = first.base_index.max(second.base_index);
                let end = first.last_index().min(second.last_index());
                let mut matching_prefix = first.term_at(start) == second.term_at(start);
                if start <= first.commit.min(second.commit) && !matching_prefix {
                    return Err("committed snapshot boundary diverged".into());
                }
                for index in start + 1..=end {
                    let same = first.entry_at(index) == second.entry_at(index);
                    if index <= first.commit.min(second.commit) && !same {
                        return Err("committed logs diverged".into());
                    }
                    matching_prefix &= same;
                    if first.term_at(index) == second.term_at(index) && !matching_prefix {
                        return Err("log matching violation".into());
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn five_nodes_continue_after_leader_crash() {
        let mut cluster = Cluster::new(5);
        cluster.campaign(0);
        cluster.propose(0, b"before".to_vec()).unwrap();
        cluster.replicate(0);
        cluster.replicate(0);
        assert_eq!(cluster.nodes[0].commit, 1);
        cluster.crash(0);
        cluster.campaign(1);
        cluster.propose(1, b"after".to_vec()).unwrap();
        cluster.replicate(1);
        cluster.replicate(1);
        assert_eq!(cluster.nodes[1].commit, 2);
        cluster.restart(0);
        cluster.replicate(1);
        cluster.replicate(1);
        assert_eq!(cluster.nodes[0].log, cluster.nodes[1].log);
        cluster.check_safety().unwrap();
    }
    #[test]
    fn minority_leader_cannot_commit_and_conflict_is_repaired() {
        let mut cluster = Cluster::new(5);
        cluster.campaign(0);
        cluster.partition(&[0, 1]);
        cluster.propose(0, b"uncommitted".to_vec()).unwrap();
        cluster.replicate(0);
        assert_eq!(cluster.nodes[0].commit, 0);
        cluster.campaign(2);
        cluster.propose(2, b"committed".to_vec()).unwrap();
        cluster.replicate(2);
        cluster.replicate(2);
        cluster.heal();
        for _ in 0..4 {
            cluster.replicate(2);
        }
        assert_eq!(cluster.nodes[0].log, cluster.nodes[2].log);
        cluster.check_safety().unwrap();
    }
    #[test]
    fn ten_thousand_seeded_fault_sequences() {
        for seed in 1..=10_000u64 {
            let mut state = seed;
            let mut cluster = Cluster::new(5);
            for step in 0..100 {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                let node = ((state >> 32) % 5) as usize;
                match state % 7 {
                    0 => cluster.campaign(node),
                    1 => {
                        let _ = cluster.propose(node, format!("{seed}:{step}").into_bytes());
                    }
                    2 => cluster.replicate(node),
                    3 => cluster.crash(node),
                    4 => cluster.restart(node),
                    5 => cluster.partition(&[node, (node + 1) % 5]),
                    _ => cluster.heal(),
                }
                cluster
                    .check_safety()
                    .unwrap_or_else(|error| panic!("seed={seed} step={step}: {error}"));
            }
        }
    }
}
