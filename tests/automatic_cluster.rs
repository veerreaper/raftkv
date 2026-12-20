use raftkv::{
    Role,
    durable::DurableNode,
    engine::Engine,
    kv::{Command, Operation, Outcome, StateMachine},
    timer::{Config, Timer},
};

fn drive(nodes: &mut [Option<Engine>], begin: u64, end: u64) {
    for now in (begin..end).step_by(10) {
        for sender in 0..nodes.len() {
            let outgoing = match nodes[sender].as_mut() {
                Some(engine) => engine.tick(now).unwrap(),
                None => continue,
            };
            for (peer, request) in outgoing {
                let Some(receiver) = nodes[peer as usize].as_mut() else {
                    continue;
                };
                let reply = receiver.receive(now, request.clone()).unwrap();
                nodes[sender]
                    .as_mut()
                    .unwrap()
                    .response(peer, &request, &reply)
                    .unwrap();
            }
        }
        let leaders: Vec<_> = nodes
            .iter()
            .flatten()
            .filter(|engine| engine.node.state().role == Role::Leader)
            .collect();
        for (i, a) in leaders.iter().enumerate() {
            for b in leaders.iter().skip(i + 1) {
                assert_ne!(a.node.state().term, b.node.state().term);
            }
        }
    }
}

fn leader(nodes: &[Option<Engine>]) -> usize {
    let leaders: Vec<_> = nodes
        .iter()
        .enumerate()
        .filter(|(_, node)| {
            node.as_ref()
                .is_some_and(|engine| engine.node.state().role == Role::Leader)
        })
        .map(|(id, _)| id)
        .collect();
    assert_eq!(leaders.len(), 1);
    leaders[0]
}

#[test]
fn automatic_election_persistent_failover_and_replicated_read() {
    let directory = std::env::temp_dir().join(format!("raftkv-auto-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let config = Config {
        election_min: 150,
        election_max: 300,
        heartbeat: 50,
    };
    let mut nodes: Vec<Option<Engine>> = (0..5)
        .map(|id| {
            let path = directory.join(format!("{id}.journal"));
            let node = DurableNode::open(path, id, 0..5).unwrap();
            Some(Engine::new(
                node,
                Timer::new(config, id + 47, 0).unwrap(),
                (0..5).collect(),
            ))
        })
        .collect();
    drive(&mut nodes, 0, 500);
    let original = leader(&nodes);
    let put = Command {
        client: 1,
        sequence: 1,
        operation: Operation::Put("key".into(), "durable".into()),
    };
    nodes[original]
        .as_mut()
        .unwrap()
        .node
        .propose(put.encode())
        .unwrap();
    drive(&mut nodes, 500, 700);
    assert_eq!(nodes[original].as_ref().unwrap().node.state().commit, 1);
    nodes[original] = None;
    drive(&mut nodes, 700, 1200);
    let successor = leader(&nodes);
    assert_ne!(original, successor);
    let get = Command {
        client: 1,
        sequence: 2,
        operation: Operation::Get("key".into()),
    };
    nodes[successor]
        .as_mut()
        .unwrap()
        .node
        .propose(get.encode())
        .unwrap();
    drive(&mut nodes, 1200, 1400);
    let mut state = StateMachine::default();
    assert_eq!(
        state
            .apply_committed(nodes[successor].as_ref().unwrap().node.state())
            .unwrap()
            .last(),
        Some(&Outcome::Value(Some("durable".into())))
    );
    let recovered = DurableNode::open(
        directory.join(format!("{original}.journal")),
        original as u64,
        0..5,
    )
    .unwrap();
    nodes[original] = Some(Engine::new(
        recovered,
        Timer::new(config, 999, 1400).unwrap(),
        (0..5).collect(),
    ));
    drive(&mut nodes, 1400, 1700);
    for node in nodes.iter().flatten() {
        assert_eq!(node.node.state().commit, 2);
    }
    drop(nodes);
    for id in 0..5 {
        std::fs::remove_file(directory.join(format!("{id}.journal"))).unwrap();
    }
    std::fs::remove_dir(directory).unwrap();
}
