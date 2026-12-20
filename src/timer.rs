//! Logical-time election scheduling. Callers supply monotonic millisecond timestamps.
use crate::Role;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Campaign,
    Heartbeat,
}

#[derive(Clone, Copy, Debug)]
pub struct Config {
    pub election_min: u64,
    pub election_max: u64,
    pub heartbeat: u64,
}

pub struct Timer {
    config: Config,
    random: u64,
    deadline: u64,
    last_time: u64,
    leader: bool,
}

impl Timer {
    pub fn new(config: Config, seed: u64, now: u64) -> Result<Self, &'static str> {
        if config.heartbeat == 0
            || config.election_min <= config.heartbeat
            || config.election_max < config.election_min
            || config.election_max == u64::MAX
        {
            return Err("require 0 < heartbeat < election_min <= election_max < u64::MAX");
        }
        let mut timer = Self {
            config,
            random: seed,
            deadline: now,
            last_time: now,
            leader: false,
        };
        timer.reset_election(now)?;
        Ok(timer)
    }
    fn observe(&mut self, now: u64) -> Result<(), &'static str> {
        if now < self.last_time {
            return Err("clock moved backwards");
        }
        self.last_time = now;
        Ok(())
    }
    fn reset_election(&mut self, now: u64) -> Result<(), &'static str> {
        self.random = self
            .random
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let width = self.config.election_max - self.config.election_min + 1;
        let timeout = self.config.election_min + (self.random >> 16) % width;
        self.deadline = now.checked_add(timeout).ok_or("deadline overflow")?;
        Ok(())
    }
    /// Reset only after a current-term leader AppendEntries or a granted vote.
    /// A rejected/stale vote request must not suppress elections.
    pub fn contact(&mut self, now: u64) -> Result<(), &'static str> {
        self.observe(now)?;
        self.leader = false;
        self.reset_election(now)
    }
    pub fn poll(&mut self, now: u64, role: &Role) -> Result<Option<Action>, &'static str> {
        self.observe(now)?;
        if *role == Role::Leader {
            if !self.leader || now >= self.deadline {
                self.deadline = now
                    .checked_add(self.config.heartbeat)
                    .ok_or("deadline overflow")?;
                self.leader = true;
                return Ok(Some(Action::Heartbeat));
            }
        } else {
            if self.leader {
                self.leader = false;
                self.reset_election(now)?;
            }
            if now >= self.deadline {
                self.reset_election(now)?;
                return Ok(Some(Action::Campaign));
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn config() -> Config {
        Config {
            election_min: 150,
            election_max: 300,
            heartbeat: 50,
        }
    }
    #[test]
    fn seeded_schedule_reproduces_and_stays_in_bounds() {
        for seed in 0..1000 {
            let mut first = Timer::new(config(), seed, 0).unwrap();
            let mut second = Timer::new(config(), seed, 0).unwrap();
            let mut last = 0;
            for now in 0..1000 {
                let event = first.poll(now, &Role::Follower).unwrap();
                assert_eq!(event, second.poll(now, &Role::Follower).unwrap());
                if event == Some(Action::Campaign) {
                    assert!((150..=300).contains(&(now - last)));
                    last = now;
                }
            }
        }
    }
    #[test]
    fn contact_defers_election_and_leadership_emits_heartbeat() {
        let mut timer = Timer::new(config(), 2, 0).unwrap();
        timer.contact(149).unwrap();
        assert_eq!(timer.poll(298, &Role::Follower).unwrap(), None);
        assert_eq!(
            timer.poll(299, &Role::Leader).unwrap(),
            Some(Action::Heartbeat)
        );
        assert_eq!(timer.poll(348, &Role::Leader).unwrap(), None);
        assert_eq!(
            timer.poll(349, &Role::Leader).unwrap(),
            Some(Action::Heartbeat)
        );
        assert!(timer.poll(348, &Role::Follower).is_err());
    }
}
