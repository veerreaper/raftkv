use raftkv::{
    Reply,
    client::{Clients, Completion},
    durable::DurableNode,
    kv::{Command, Operation, Outcome},
};

#[test]
fn no_success_before_majority_and_duplicate_submission_is_idempotent() {
    let directory = std::env::temp_dir().join(format!("raftkv-client-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let mut leader = DurableNode::open(directory.join("leader"), 0, [0, 1, 2]).unwrap();
    let mut follower = DurableNode::open(directory.join("follower"), 1, [0, 1, 2]).unwrap();
    let vote = leader.campaign().unwrap();
    let reply = follower.request_vote(&vote).unwrap();
    leader.vote_reply(1, vote.term, &reply).unwrap();
    let mut clients = Clients::new(2);
    let command = Command {
        client: 4,
        sequence: 1,
        operation: Operation::CompareAndSwap("key".into(), None, Some("value".into())),
    };
    let index = clients.submit(&mut leader, command.clone()).unwrap();
    assert_eq!(clients.submit(&mut leader, command.clone()).unwrap(), index);
    assert_eq!(leader.state().last_index(), 1);
    assert_eq!(clients.poll(&leader, 4).unwrap(), Completion::Pending);
    let request = leader.append_request(1).unwrap().unwrap();
    let reply = follower.append_entries(&request).unwrap();
    leader.append_reply(1, &request, &reply).unwrap();
    assert_eq!(
        clients.poll(&leader, 4).unwrap(),
        Completion::Committed(Outcome::Swapped(true))
    );
    // Retry after a lost response must yield the original CAS outcome.
    clients.submit(&mut leader, command).unwrap();
    let request = leader.append_request(1).unwrap().unwrap();
    let reply = follower.append_entries(&request).unwrap();
    leader.append_reply(1, &request, &reply).unwrap();
    assert_eq!(
        clients.poll(&leader, 4).unwrap(),
        Completion::Committed(Outcome::Swapped(true))
    );
    clients
        .submit(
            &mut leader,
            Command {
                client: 4,
                sequence: 2,
                operation: Operation::Get("key".into()),
            },
        )
        .unwrap();
    let request = leader.append_request(1).unwrap().unwrap();
    leader
        .append_reply(
            1,
            &request,
            &Reply {
                term: 9,
                accepted: false,
            },
        )
        .unwrap();
    assert_eq!(clients.poll(&leader, 4).unwrap(), Completion::RetryUnknown);
    drop((leader, follower));
    for name in ["leader", "follower"] {
        std::fs::remove_file(directory.join(name)).unwrap();
    }
    std::fs::remove_dir(directory).unwrap();
}
