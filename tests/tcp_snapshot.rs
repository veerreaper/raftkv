use raftkv::{
    durable::DurableNode,
    engine::Engine,
    kv::{Command, Operation, Outcome},
    timer::{Config, Timer},
    transport::{TcpTransport, Transport, bind, serve_connection},
    wire::Message,
};
use std::{collections::BTreeMap, time::Duration};

#[test]
fn lagging_follower_receives_snapshot_over_tcp_and_then_suffix() {
    let directory =
        std::env::temp_dir().join(format!("raftkv-tcp-snapshot-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let mut leader = DurableNode::open(directory.join("leader"), 0, [0, 1, 2]).unwrap();
    let mut voter = DurableNode::open(directory.join("voter"), 1, [0, 1, 2]).unwrap();
    let follower = DurableNode::open(directory.join("follower"), 2, [0, 1, 2]).unwrap();
    let vote = leader.campaign().unwrap();
    let reply = voter.request_vote(&vote).unwrap();
    leader.vote_reply(1, vote.term, &reply).unwrap();
    let write = Command {
        client: 7,
        sequence: 1,
        operation: Operation::Put("key".into(), "before snapshot".into()),
    };
    leader.propose(write.encode()).unwrap();
    let append = leader.append_request(1).unwrap().unwrap();
    let reply = voter.append_entries(&append).unwrap();
    leader.append_reply(1, &append, &reply).unwrap();
    let application = leader.restore_application().unwrap();
    leader.compact(&application).unwrap();
    let timer = Timer::new(
        Config {
            election_min: 150,
            election_max: 300,
            heartbeat: 50,
        },
        42,
        0,
    )
    .unwrap();
    let mut engine = Engine::new(leader, timer, vec![0, 1, 2]);
    let listener = bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let address = listener.local_addr().unwrap();
    let worker = std::thread::spawn(move || {
        let mut follower = follower;
        for _ in 0..3 {
            let (stream, _) = listener.accept().unwrap();
            serve_connection(&mut follower, stream, Duration::from_secs(3)).unwrap();
        }
        follower
    });
    let mut transport =
        TcpTransport::new(BTreeMap::from([(2, address)]), Duration::from_secs(3)).unwrap();
    let snapshot = engine.node.replication_message(2).unwrap().unwrap();
    assert!(matches!(snapshot, Message::Snapshot { .. }));
    let reply = transport.exchange(2, &snapshot).unwrap();
    assert!(reply.accepted);
    engine.response(2, &snapshot, &reply).unwrap();
    let read = Command {
        client: 7,
        sequence: 2,
        operation: Operation::Get("key".into()),
    };
    engine.node.propose(read.encode()).unwrap();
    for _ in 0..2 {
        let request = engine.node.replication_message(2).unwrap().unwrap();
        assert!(matches!(request, Message::Append(_)));
        let reply = transport.exchange(2, &request).unwrap();
        assert!(reply.accepted);
        engine.response(2, &request, &reply).unwrap();
    }
    let follower = worker.join().unwrap();
    assert_eq!(follower.state().base_index, 1);
    assert_eq!(follower.state().commit, 2);
    let mut recovered = follower.restore_application().unwrap();
    assert_eq!(
        recovered.apply(read),
        Outcome::Value(Some("before snapshot".into()))
    );
    drop((follower, voter, engine));
    for name in ["leader", "voter", "follower"] {
        std::fs::remove_file(directory.join(name)).unwrap();
    }
    std::fs::remove_dir(directory).unwrap();
}
