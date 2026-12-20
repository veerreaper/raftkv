use raftkv::{
    kv::{Command, Operation, StateMachine},
    simulation::Cluster,
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut cluster = Cluster::new(5);
    cluster.campaign(0);
    let put = Command {
        client: 1,
        sequence: 1,
        operation: Operation::Put("message".into(), "survived failover".into()),
    };
    cluster.propose(0, put.encode())?;
    cluster.replicate(0);
    cluster.replicate(0);
    cluster.crash(0);
    cluster.campaign(1);
    let get = Command {
        client: 1,
        sequence: 2,
        operation: Operation::Get("message".into()),
    };
    cluster.propose(1, get.encode())?;
    cluster.replicate(1);
    cluster.replicate(1);
    cluster.check_safety()?;
    let mut application = StateMachine::default();
    for outcome in application.apply_committed(&cluster.nodes[1])? {
        println!("{outcome:?}");
    }
    println!(
        "Five-node simulation: leader 0 stopped; leader 1 committed {} entries",
        cluster.nodes[1].commit
    );
    Ok(())
}
