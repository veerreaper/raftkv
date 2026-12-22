use raftkv::{
    AppendRequest, Entry, Node,
    checkpoint::Checkpoint,
    durable::DurableNode,
    kv::{Command, Operation, Outcome, StateMachine},
};

fn snapshot() -> Vec<u8> {
    let mut leader = Node::new(1);
    leader.term = 3;
    let command = Command {
        client: 1,
        sequence: 1,
        operation: Operation::Put("key".into(), "snapshot value".into()),
    };
    leader.log.push(Entry {
        term: 3,
        command: command.encode(),
    });
    leader.commit = 1;
    let mut application = StateMachine::default();
    application.apply_committed(&leader).unwrap();
    Checkpoint::capture(&leader, &application)
        .unwrap()
        .encode()
        .unwrap()
}

#[test]
fn installed_snapshot_survives_restart_and_accepts_suffix() {
    let path = std::env::temp_dir().join(format!("raftkv-install-{}", std::process::id()));
    let _ = std::fs::remove_file(&path);
    {
        let mut follower = DurableNode::open(&path, 2, [1, 2, 3]).unwrap();
        assert!(follower.install_snapshot(3, &snapshot()).unwrap().accepted);
        assert_eq!(follower.state().base_index, 1);
        assert!(follower.state().log.is_empty());
    }
    {
        let mut follower = DurableNode::open(&path, 2, [1, 2, 3]).unwrap();
        let read = Command {
            client: 1,
            sequence: 2,
            operation: Operation::Get("key".into()),
        };
        assert!(
            follower
                .append_entries(&AppendRequest {
                    term: 3,
                    previous_index: 1,
                    previous_term: 3,
                    entries: vec![Entry {
                        term: 3,
                        command: read.encode()
                    }],
                    leader_commit: 2
                })
                .unwrap()
                .accepted
        );
        let mut restored = follower.restore_application().unwrap();
        assert_eq!(
            restored.apply(read),
            Outcome::Value(Some("snapshot value".into()))
        );
        assert!(!follower.install_snapshot(2, &snapshot()).unwrap().accepted);
        assert!(follower.install_snapshot(3, &snapshot()).unwrap().accepted);
        assert_eq!(follower.state().commit, 2);
    }
    std::fs::remove_file(path).unwrap();
}

#[test]
fn snapshot_keeps_matching_suffix_and_discards_conflicting_suffix() {
    for term in [2, 3] {
        let mut follower = Node::new(2);
        follower.term = 3;
        follower.log = vec![
            Entry {
                term,
                command: vec![1],
            },
            Entry {
                term: 3,
                command: vec![2],
            },
        ];
        follower.install_snapshot(3, &snapshot()).unwrap();
        assert_eq!(follower.log.len(), if term == 3 { 1 } else { 0 });
        assert_eq!(follower.term_at(1), Some(3));
    }
}

#[test]
fn corrupt_snapshot_does_not_change_state() {
    let mut follower = Node::new(2);
    assert!(follower.install_snapshot(9, b"corrupt").is_err());
    assert_eq!(follower.term, 0);
    assert_eq!(follower.base_index, 0);
}
