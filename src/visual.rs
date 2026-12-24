//! Self-contained HTML replay from actual simulator snapshots.
use crate::simulation::Cluster;

pub(crate) fn snapshot(cluster: &Cluster, label: &str) -> String {
    let nodes: Vec<_> = cluster.nodes.iter().enumerate().map(|(index, node)| {
        let terms: Vec<_> = node.log.iter().map(|entry| entry.term.to_string()).collect();
        format!("{{\"id\":{},\"term\":{},\"role\":\"{:?}\",\"alive\":{},\"commit\":{},\"log\":[{}]}}", node.id, node.term, node.role, cluster.is_alive(index), node.commit, terms.join(","))
    }).collect();
    // Labels are static strings controlled by this module, never command payloads.
    format!("{{\"label\":\"{label}\",\"nodes\":[{}]}}", nodes.join(","))
}

pub fn demo_html() -> Result<String, String> {
    let mut cluster = Cluster::new(5);
    let mut frames = vec![snapshot(&cluster, "Five followers await an election")];
    cluster.campaign(0);
    frames.push(snapshot(&cluster, "Node 0 wins a quorum of votes"));
    cluster.propose(0, b"first write".to_vec())?;
    frames.push(snapshot(&cluster, "Leader appends an uncommitted command"));
    cluster.replicate(0);
    frames.push(snapshot(
        &cluster,
        "Replication acknowledgments advance leader commit",
    ));
    cluster.replicate(0);
    frames.push(snapshot(
        &cluster,
        "Heartbeat distributes the commit position",
    ));
    cluster.crash(0);
    frames.push(snapshot(&cluster, "Leader 0 stops"));
    cluster.campaign(1);
    frames.push(snapshot(&cluster, "Node 1 wins the next election"));
    cluster.propose(1, b"second write".to_vec())?;
    cluster.replicate(1);
    cluster.replicate(1);
    frames.push(snapshot(&cluster, "New leader commits a second command"));
    cluster.restart(0);
    frames.push(snapshot(&cluster, "Node 0 restarts with its existing log"));
    cluster.replicate(1);
    cluster.replicate(1);
    frames.push(snapshot(&cluster, "Recovered node catches up"));
    cluster.check_safety()?;
    Ok(
        include_str!("../web/replay.html")
            .replace("__FRAMES__", &format!("[{}]", frames.join(","))),
    )
}

#[cfg(test)]
mod tests {
    #[test]
    fn replay_contains_simulator_states_and_no_template_marker() {
        let html = super::demo_html().unwrap();
        assert!(!html.contains("__FRAMES__"));
        assert!(html.contains("\"alive\":false"));
        assert!(html.contains("\"commit\":2"));
    }
}
