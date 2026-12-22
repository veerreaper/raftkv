use raftkv::{
    AppendRequest, Entry,
    durable::DurableNode,
    kv::{Command, Operation, Outcome},
};

#[test]
fn compacted_node_reopens_and_accepts_absolute_index_suffix() {
    let path = std::env::temp_dir().join(format!("raftkv-compact-{}", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let command = |sequence, operation| Command {
        client: 1,
        sequence,
        operation,
    };
    {
        let mut node = DurableNode::open(&path, 1, [1, 2, 3]).unwrap();
        let entries = (1..=3)
            .map(|sequence| Entry {
                term: 2,
                command: command(
                    sequence,
                    Operation::Put("key".into(), format!("v{sequence}")),
                )
                .encode(),
            })
            .collect();
        assert!(
            node.append_entries(&AppendRequest {
                term: 2,
                previous_index: 0,
                previous_term: 0,
                entries,
                leader_commit: 3
            })
            .unwrap()
            .accepted
        );
        let app = node.restore_application().unwrap();
        node.compact(&app).unwrap();
        assert!(node.state().log.is_empty());
        assert_eq!(node.state().last_index(), 3);
        assert_eq!(node.state().term_at(3), Some(2));
        assert_eq!(node.state().entry_at(3), None);
    }
    {
        let mut node = DurableNode::open(&path, 1, [1, 2, 3]).unwrap();
        assert_eq!(node.state().base_index, 3);
        let request = AppendRequest {
            term: 3,
            previous_index: 3,
            previous_term: 2,
            entries: vec![Entry {
                term: 3,
                command: command(4, Operation::Get("key".into())).encode(),
            }],
            leader_commit: 4,
        };
        assert!(node.append_entries(&request).unwrap().accepted);
        assert_eq!(node.state().last_index(), 4);
        let mut restored = node.restore_application().unwrap();
        assert_eq!(restored.applied, 4);
        assert_eq!(
            restored.apply(command(4, Operation::Get("key".into()))),
            Outcome::Value(Some("v3".into()))
        );
    }
    std::fs::remove_file(path).unwrap();
}
