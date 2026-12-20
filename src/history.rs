//! Bounded exhaustive linearizability checking for completed client histories.
//! Exhausting the search budget is inconclusive, never a successful result.
use crate::kv::{Command, Operation, Outcome};
use std::collections::BTreeMap;

#[derive(Clone, Debug)]
pub struct Event {
    pub invoked: u64,
    pub completed: u64,
    pub command: Command,
    pub outcome: Outcome,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Verdict {
    Linearizable(Vec<usize>),
    NotLinearizable,
    Inconclusive,
    InvalidHistory,
}

#[derive(Clone, Default)]
struct Model {
    values: BTreeMap<String, String>,
    clients: BTreeMap<u64, (Command, Outcome)>,
}

impl Model {
    fn accept(&mut self, event: &Event) -> bool {
        let command = &event.command;
        if let Some((previous, result)) = self.clients.get(&command.client) {
            if command.sequence < previous.sequence {
                return event.outcome == Outcome::StaleRequest;
            }
            if command.sequence == previous.sequence {
                return event.outcome
                    == if command == previous {
                        result.clone()
                    } else {
                        Outcome::ReusedSequence
                    };
            }
        }
        let key = match &command.operation {
            Operation::Get(k)
            | Operation::Put(k, _)
            | Operation::Delete(k)
            | Operation::CompareAndSwap(k, _, _) => k,
        };
        let old = self.values.get(key).cloned();
        let (expected, new) = match &command.operation {
            Operation::Get(_) => (Outcome::Value(old.clone()), old),
            Operation::Put(_, value) => (Outcome::Value(old), Some(value.clone())),
            Operation::Delete(_) => (Outcome::Value(old), None),
            Operation::CompareAndSwap(_, expect, replacement) => {
                let success = old == *expect;
                (
                    Outcome::Swapped(success),
                    if success { replacement.clone() } else { old },
                )
            }
        };
        if event.outcome != expected {
            return false;
        }
        match new {
            Some(value) => {
                self.values.insert(key.clone(), value);
            }
            None => {
                self.values.remove(key);
            }
        }
        self.clients
            .insert(command.client, (command.clone(), expected));
        true
    }
}

pub fn check(events: &[Event], max_search_nodes: usize) -> Verdict {
    if events.iter().any(|event| event.invoked >= event.completed) {
        return Verdict::InvalidHistory;
    }
    if events.len() > 64 {
        return Verdict::Inconclusive;
    }
    let mut predecessors = vec![0u64; events.len()];
    for (i, event) in events.iter().enumerate() {
        for (j, earlier) in events.iter().enumerate() {
            if earlier.completed <= event.invoked {
                predecessors[i] |= 1u64 << j;
            }
        }
    }
    fn search(
        events: &[Event],
        predecessors: &[u64],
        model: &Model,
        used: u64,
        order: &mut Vec<usize>,
        budget: &mut usize,
    ) -> Verdict {
        if order.len() == events.len() {
            return Verdict::Linearizable(order.clone());
        }
        if *budget == 0 {
            return Verdict::Inconclusive;
        }
        *budget -= 1;
        let mut exhausted = false;
        for (i, event) in events.iter().enumerate() {
            if used & (1u64 << i) != 0 || predecessors[i] & !used != 0 {
                continue;
            }
            let mut next = model.clone();
            if !next.accept(event) {
                continue;
            }
            order.push(i);
            let verdict = search(
                events,
                predecessors,
                &next,
                used | (1u64 << i),
                order,
                budget,
            );
            order.pop();
            match verdict {
                Verdict::Linearizable(_) => return verdict,
                Verdict::Inconclusive => exhausted = true,
                _ => {}
            }
        }
        if exhausted {
            Verdict::Inconclusive
        } else {
            Verdict::NotLinearizable
        }
    }
    search(
        events,
        &predecessors,
        &Model::default(),
        0,
        &mut Vec::new(),
        &mut { max_search_nodes },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn committed_history_across_failover_is_linearizable() {
        let mut cluster = crate::simulation::Cluster::new(5);
        cluster.campaign(0);
        let put = Command {
            client: 1,
            sequence: 1,
            operation: Operation::Put("x".into(), "saved".into()),
        };
        cluster.propose(0, put.encode()).unwrap();
        cluster.replicate(0);
        cluster.replicate(0);
        let mut application = crate::kv::StateMachine::default();
        let result = application
            .apply_committed(&cluster.nodes[0])
            .unwrap()
            .pop()
            .unwrap();
        let mut history = vec![Event {
            invoked: 0,
            completed: 1,
            command: put,
            outcome: result,
        }];
        cluster.crash(0);
        cluster.campaign(1);
        let get = Command {
            client: 1,
            sequence: 2,
            operation: Operation::Get("x".into()),
        };
        cluster.propose(1, get.encode()).unwrap();
        cluster.replicate(1);
        cluster.replicate(1);
        let mut recovered = crate::kv::StateMachine::default();
        let result = recovered
            .apply_committed(&cluster.nodes[1])
            .unwrap()
            .pop()
            .unwrap();
        history.push(Event {
            invoked: 2,
            completed: 3,
            command: get,
            outcome: result,
        });
        assert_eq!(check(&history, 100), Verdict::Linearizable(vec![0, 1]));
    }
    fn event(start: u64, end: u64, client: u64, operation: Operation, outcome: Outcome) -> Event {
        Event {
            invoked: start,
            completed: end,
            command: Command {
                client,
                sequence: 1,
                operation,
            },
            outcome,
        }
    }
    #[test]
    fn stale_read_after_completed_write_is_rejected() {
        let history = vec![
            event(
                0,
                1,
                1,
                Operation::Put("x".into(), "new".into()),
                Outcome::Value(None),
            ),
            event(2, 3, 2, Operation::Get("x".into()), Outcome::Value(None)),
        ];
        assert_eq!(check(&history, 100), Verdict::NotLinearizable);
    }
    #[test]
    fn concurrent_read_can_precede_write() {
        let history = vec![
            event(
                0,
                3,
                1,
                Operation::Put("x".into(), "new".into()),
                Outcome::Value(None),
            ),
            event(1, 2, 2, Operation::Get("x".into()), Outcome::Value(None)),
        ];
        assert_eq!(check(&history, 100), Verdict::Linearizable(vec![1, 0]));
        assert_eq!(check(&history, 0), Verdict::Inconclusive);
    }
    #[test]
    fn two_successful_competing_compare_and_swaps_are_rejected() {
        let history = vec![
            event(
                0,
                3,
                1,
                Operation::CompareAndSwap("x".into(), None, Some("a".into())),
                Outcome::Swapped(true),
            ),
            event(
                1,
                4,
                2,
                Operation::CompareAndSwap("x".into(), None, Some("b".into())),
                Outcome::Swapped(true),
            ),
        ];
        assert_eq!(check(&history, 100), Verdict::NotLinearizable);
    }
}
