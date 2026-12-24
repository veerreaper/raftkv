use raftkv::{
    kv::{Command, Operation, StateMachine},
    simulation::Cluster,
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).is_some_and(|arg| arg == "lab") {
        raftkv::lab::serve()?;
        return Ok(());
    }
    if args.get(1).is_some_and(|arg| arg == "visualize") {
        let path = args
            .get(2)
            .map(String::as_str)
            .unwrap_or("raftkv-replay.html");
        std::fs::write(path, raftkv::visual::demo_html()?)?;
        println!("Open {path} in a browser");
        return Ok(());
    }
    if args.get(1).is_some_and(|arg| arg == "serve") {
        if args.len() < 5 {
            return Err("usage: raftkv serve ID JOURNAL ID=127.0.0.1:PORT ...".into());
        }
        let id = args[2].parse()?;
        let mut peers = std::collections::BTreeMap::new();
        for peer in &args[4..] {
            let (key, address) = peer.split_once('=').ok_or("expected ID=ADDRESS")?;
            if peers.insert(key.parse()?, address.parse()?).is_some() {
                return Err("duplicate peer ID".into());
            }
        }
        raftkv::runtime::serve(
            id,
            &args[3],
            peers,
            &std::sync::atomic::AtomicBool::new(false),
        )?;
        return Ok(());
    }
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
