use raftkv::{
    checkpoint::Checkpoint,
    kv::{Command, Operation, Outcome, StateMachine},
    simulation::Cluster,
};

fn application(cluster: &Cluster, id: usize) -> StateMachine {
    let node = &cluster.nodes[id];
    if node.checkpoint.is_empty() {
        let mut state = StateMachine::default();
        state.apply_committed(node).unwrap();
        state
    } else {
        Checkpoint::decode(&node.checkpoint)
            .unwrap()
            .replay_suffix(node)
            .unwrap()
    }
}

#[test]
fn compacted_successor_recovers_lagging_replica_after_failover() {
    let mut cluster = Cluster::new(5);
    cluster.campaign(0);
    cluster.crash(4);
    for sequence in 1..=8 {
        let command = Command {
            client: 1,
            sequence,
            operation: Operation::Put("key".into(), format!("v{sequence}")),
        };
        cluster.propose(0, command.encode()).unwrap();
        cluster.replicate(0);
        cluster.replicate(0);
    }
    for id in 0..4 {
        let snapshot = Checkpoint::capture(&cluster.nodes[id], &application(&cluster, id)).unwrap();
        cluster.nodes[id].compact(&snapshot).unwrap();
        assert!(cluster.nodes[id].log.is_empty());
    }
    cluster.check_safety().unwrap();
    cluster.crash(0);
    cluster.campaign(1);
    let read = Command {
        client: 1,
        sequence: 9,
        operation: Operation::Get("key".into()),
    };
    cluster.propose(1, read.encode()).unwrap();
    cluster.replicate(1);
    cluster.replicate(1);
    cluster.restart(4);
    for _ in 0..12 {
        cluster.replicate(1);
        cluster.check_safety().unwrap();
    }
    assert_eq!(cluster.nodes[4].base_index, 8);
    assert_eq!(cluster.nodes[4].commit, 9);
    cluster.restart(0);
    for _ in 0..4 {
        cluster.replicate(1);
    }
    let expected = application(&cluster, 1);
    for id in 0..5 {
        let mut state = application(&cluster, id);
        assert_eq!(state, expected);
        assert_eq!(state.apply(read.clone()), Outcome::Value(Some("v8".into())));
    }
}
