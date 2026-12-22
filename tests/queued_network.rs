//! Seeded asynchronous RPC delivery with loss, duplication and reordering.
use raftkv::{AppendRequest, Node, Reply, Role, VoteRequest, leader::Progress};
use std::collections::BTreeMap;

#[derive(Clone)]
enum Packet {
    Vote(usize, usize, VoteRequest),
    Voted(usize, usize, u64, Reply),
    Append(usize, usize, AppendRequest),
    Appended(usize, usize, AppendRequest, Reply),
}

fn random(state: &mut u64) -> u64 {
    *state = state
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    *state >> 16
}

#[test]
fn delayed_duplicated_reordered_rpcs_preserve_safety() {
    let seeds = std::env::var("RAFTKV_ASYNC_SEEDS")
        .ok()
        .map(|s| s.parse().expect("integer seed count"))
        .unwrap_or(1000u64);
    let mut elected_terms = 0;
    let mut committed_positions = 0;
    for seed in 1..=seeds {
        let mut rng = seed;
        let mut nodes: Vec<_> = (0..5).map(Node::new).collect();
        let mut progress: Vec<_> = nodes
            .iter()
            .map(|node| Progress::new(0..5, node).unwrap())
            .collect();
        let mut queue = Vec::new();
        let mut elected = BTreeMap::new();
        let mut committed: BTreeMap<usize, raftkv::Entry> = BTreeMap::new();
        for step in 0..500 {
            let actor = (random(&mut rng) % 5) as usize;
            match random(&mut rng) % 40 {
                0 => {
                    let request = progress[actor].campaign(&mut nodes[actor]);
                    for peer in 0..5 {
                        if peer != actor {
                            queue.push(Packet::Vote(actor, peer, request.clone()));
                        }
                    }
                }
                1..=4 => {
                    if nodes[actor].role == Role::Leader {
                        progress[actor]
                            .propose(&mut nodes[actor], format!("{seed}:{step}").into_bytes())
                            .unwrap();
                    }
                }
                5..=9 => {
                    for peer in 0..5 {
                        if let Some(request) =
                            progress[actor].append_request(&nodes[actor], peer as u64)
                        {
                            queue.push(Packet::Append(actor, peer, request));
                        }
                    }
                }
                _ => {
                    if !queue.is_empty() {
                        let index = (random(&mut rng) as usize) % queue.len();
                        let packet = queue.swap_remove(index);
                        if random(&mut rng).is_multiple_of(5) {
                            continue;
                        } // Drop.
                        if random(&mut rng).is_multiple_of(10) {
                            queue.push(packet.clone());
                        }
                        match packet {
                            Packet::Vote(from, to, request) => {
                                let reply = nodes[to].request_vote(&request);
                                queue.push(Packet::Voted(to, from, request.term, reply));
                            }
                            Packet::Voted(from, to, term, reply) => {
                                progress[to].vote_reply(&mut nodes[to], from as u64, term, &reply)
                            }
                            Packet::Append(from, to, request) => {
                                let reply = nodes[to].append_entries(&request);
                                queue.push(Packet::Appended(to, from, request, reply));
                            }
                            Packet::Appended(from, to, request, reply) => progress[to]
                                .append_reply(&mut nodes[to], from as u64, &request, &reply),
                        }
                    }
                }
            }
            for node in &nodes {
                if node.role == Role::Leader {
                    if let Some(previous) = elected.insert(node.term, node.id) {
                        assert_eq!(
                            previous, node.id,
                            "election safety: seed={seed} step={step}"
                        );
                    }
                    for (index, entry) in &committed {
                        if node.term > entry.term {
                            assert_eq!(
                                node.log.get(*index),
                                Some(entry),
                                "leader completeness: seed={seed} step={step}"
                            );
                        }
                    }
                }
                for (index, entry) in node.log[..node.commit].iter().enumerate() {
                    if let Some(previous) = committed.insert(index, entry.clone()) {
                        assert_eq!(
                            previous, *entry,
                            "state machine safety: seed={seed} step={step}"
                        );
                    }
                }
            }
            for a in 0..5 {
                for b in a + 1..5 {
                    for index in 0..nodes[a].log.len().min(nodes[b].log.len()) {
                        if nodes[a].log[index].term == nodes[b].log[index].term {
                            assert_eq!(
                                nodes[a].log[..=index],
                                nodes[b].log[..=index],
                                "log matching: seed={seed} step={step}"
                            );
                        }
                    }
                }
            }
        }
        elected_terms += elected.len();
        committed_positions += committed.len();
    }
    assert!(elected_terms > 0, "schedule never elected a leader");
    assert!(committed_positions > 0, "schedule never committed an entry");
    println!("coverage: {elected_terms} elected terms, {committed_positions} committed positions");
}
