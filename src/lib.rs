//! Per-PID stats accumulator + threshold-based one-shot decision policy.
//!
//! A small generic helper for the "observe events keyed by PID, decide when
//! one crosses a threshold, remember the decision so we don't re-emit it"
//! core policy loop in any "mark hot processes" BPF consumer.
//!
//! Extracted from an internal BPF daemon. The crate knows
//! nothing about application-specific storage or compression internals; it just provides the generic
//! `get_or_insert_with` + `decide` pair that the daemon (and any future
//! analog) can build on.
//!
//! # Example
//!
//! ```ignore
//! use pid_event_policy::{PidPolicy, Thresholds, PidStats};
//!
//! #[derive(Default)]
//! struct MyStats { page_faults: u64, read_bytes: u64 }
//!
//! impl PidStats for MyStats {
//!     fn page_faults(&self) -> u64 { self.page_faults }
//!     fn read_bytes(&self) -> u64 { self.read_bytes }
//! }
//!
//! let mut policy: PidPolicy<u32, MyStats> = PidPolicy::new(Thresholds {
//!     page_faults: 1_000,
//!     read_bytes: 64 * 1024 * 1024,
//! });
//!
//! // On each event:
//! policy.get_or_insert_with(pid, MyStats::default).page_faults += 1;
//! if let Some(decision) = policy.decide(pid) {
//!     // first time this PID crossed a threshold
//! }
//! ```

use std::collections::{HashMap, HashSet};
use std::hash::Hash;

/// Threshold configuration for the per-PID decision policy.
#[derive(Debug, Clone, Copy)]
pub struct Thresholds {
    /// Page-fault count above which `Decision::PromoteByFaults` fires.
    pub page_faults: u64,
    /// Read-byte count above which `Decision::PromoteByReadBytes` fires.
    pub read_bytes: u64,
}

impl Default for Thresholds {
    /// `u64::MAX` for both — i.e. decisions never fire unless the caller
    /// configures tighter thresholds. Lets callers construct a policy and
    /// later set thresholds via `with_thresholds`.
    fn default() -> Self {
        Self {
            page_faults: u64::MAX,
            read_bytes: u64::MAX,
        }
    }
}

/// Trait for the per-key stats accumulator. `PidPolicy::decide` reads these
/// three counters to compare against `Thresholds`.
pub trait PidStats {
    fn page_faults(&self) -> u64;
    fn read_bytes(&self) -> u64;
    /// Not consulted by the default `decide`, but exposed for callers that
    /// want to extend the decision logic. Returning `0` is fine for stats
    /// types that don't track writes.
    fn write_bytes(&self) -> u64 {
        0
    }
}

/// The decision emitted the first time a key crosses a threshold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    /// `stats.page_faults() >= thresholds.page_faults`.
    PromoteByFaults,
    /// `stats.read_bytes() >= thresholds.read_bytes`.
    PromoteByReadBytes,
}

/// Per-PID stats accumulator + threshold-based one-shot decision policy.
///
/// `K` is the per-process key (typically `u32` PID). `S` is the
/// per-key accumulator (must implement `PidStats` for `decide` to work;
/// not required for `get_or_insert_with` alone).
#[derive(Debug, Clone)]
pub struct PidPolicy<K, S> {
    stats: HashMap<K, S>,
    decided: HashSet<K>,
    thresholds: Thresholds,
}

impl<K, S> PidPolicy<K, S> {
    /// Create a new policy with the given thresholds. The stats map and
    /// decided set start empty.
    pub fn new(thresholds: Thresholds) -> Self {
        Self {
            stats: HashMap::new(),
            decided: HashSet::new(),
            thresholds,
        }
    }

    /// Borrow the per-key stats, inserting a default-constructed (or
    /// `make`-constructed) entry if missing. Returns a `&mut S` the caller
    /// can update in place.
    ///
    /// `make` is only called if the key is absent; on subsequent calls for
    /// the same key, the existing entry is returned unchanged.
    pub fn get_or_insert_with<F>(&mut self, key: K, make: F) -> &mut S
    where
        K: Eq + Hash,
        F: FnOnce() -> S,
    {
        self.stats.entry(key).or_insert_with(make)
    }

    /// Borrow the current thresholds.
    pub fn thresholds(&self) -> &Thresholds {
        &self.thresholds
    }

    /// Borrow the per-key stats map.
    pub fn stats(&self) -> &HashMap<K, S> {
        &self.stats
    }

    /// Mutable borrow of the per-key stats map. Useful for periodic
    /// report/dump passes.
    pub fn stats_mut(&mut self) -> &mut HashMap<K, S> {
        &mut self.stats
    }

    /// Reset the one-shot decided set so every key becomes eligible to
    /// emit a fresh decision on the next `decide` call. The stats map is
    /// not cleared.
    pub fn reset_decisions(&mut self) {
        self.decided.clear();
    }

    /// Reset a single key's decision. The key's stats are not cleared.
    pub fn reset_decision(&mut self, key: K)
    where
        K: Eq + Hash,
    {
        self.decided.remove(&key);
    }
}

impl<K, S> PidPolicy<K, S>
where
    K: Eq + Hash + Copy,
    S: PidStats,
{
    /// Run the threshold check on the stats for `key`.
    ///
    /// Returns `Some(Decision)` the first time `key` crosses a threshold
    /// (faults check first, then read bytes). Subsequent calls for the same
    /// key return `None` until `reset_decision` or `reset_decisions` is
    /// called. Returns `None` if `key` has no stats entry.
    pub fn decide(&mut self, key: K) -> Option<Decision> {
        if self.decided.contains(&key) {
            return None;
        }
        let stats = self.stats.get(&key)?;
        let decision = if stats.page_faults() >= self.thresholds.page_faults {
            Some(Decision::PromoteByFaults)
        } else if stats.read_bytes() >= self.thresholds.read_bytes {
            Some(Decision::PromoteByReadBytes)
        } else {
            None
        };
        if decision.is_some() {
            self.decided.insert(key);
        }
        decision
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
    struct Stats {
        faults: u64,
        reads: u64,
        writes: u64,
    }

    impl PidStats for Stats {
        fn page_faults(&self) -> u64 {
            self.faults
        }
        fn read_bytes(&self) -> u64 {
            self.reads
        }
        fn write_bytes(&self) -> u64 {
            self.writes
        }
    }

    fn policy(faults: u64, reads: u64) -> PidPolicy<u32, Stats> {
        PidPolicy::new(Thresholds {
            page_faults: faults,
            read_bytes: reads,
        })
    }

    #[test]
    fn get_or_insert_with_initializes_on_first_call() {
        let mut p = policy(10, 100);
        let s = p.get_or_insert_with(42, Stats::default);
        s.faults = 5;
        assert_eq!(p.stats().get(&42).unwrap().faults, 5);
    }

    #[test]
    fn get_or_insert_with_reuses_existing() {
        let mut p = policy(10, 100);
        p.get_or_insert_with(42, Stats::default).faults = 5;
        // make should NOT be called on the second call
        let s = p.get_or_insert_with(42, || panic!("make should not be called"));
        assert_eq!(s.faults, 5);
    }

    #[test]
    fn decide_fires_by_faults_first() {
        let mut p = policy(10, 100);
        p.get_or_insert_with(42, Stats::default).faults = 11;
        assert_eq!(p.decide(42), Some(Decision::PromoteByFaults));
    }

    #[test]
    fn decide_fires_by_read_bytes() {
        let mut p = policy(10, 100);
        p.get_or_insert_with(42, Stats::default).reads = 200;
        assert_eq!(p.decide(42), Some(Decision::PromoteByReadBytes));
    }

    #[test]
    fn decide_faults_takes_priority_over_reads() {
        // Both thresholds met: faults check runs first.
        let mut p = policy(10, 100);
        let s = p.get_or_insert_with(42, Stats::default);
        s.faults = 11;
        s.reads = 200;
        assert_eq!(p.decide(42), Some(Decision::PromoteByFaults));
    }

    #[test]
    fn decide_below_thresholds_returns_none() {
        let mut p = policy(10, 100);
        p.get_or_insert_with(42, Stats::default).faults = 5;
        assert_eq!(p.decide(42), None);
    }

    #[test]
    fn decide_missing_key_returns_none() {
        let mut p = policy(10, 100);
        assert_eq!(p.decide(42), None);
    }

    #[test]
    fn decide_is_one_shot() {
        let mut p = policy(10, 100);
        p.get_or_insert_with(42, Stats::default).faults = 11;
        assert_eq!(p.decide(42), Some(Decision::PromoteByFaults));
        assert_eq!(p.decide(42), None);
        assert_eq!(p.decide(42), None);
    }

    #[test]
    fn reset_decision_rearms_key() {
        let mut p = policy(10, 100);
        p.get_or_insert_with(42, Stats::default).faults = 11;
        assert_eq!(p.decide(42), Some(Decision::PromoteByFaults));
        p.reset_decision(42);
        assert_eq!(p.decide(42), Some(Decision::PromoteByFaults));
    }

    #[test]
    fn reset_decisions_rearms_all_keys() {
        let mut p = policy(10, 100);
        p.get_or_insert_with(42, Stats::default).faults = 11;
        p.get_or_insert_with(43, Stats::default).faults = 11;
        assert_eq!(p.decide(42), Some(Decision::PromoteByFaults));
        assert_eq!(p.decide(43), Some(Decision::PromoteByFaults));
        p.reset_decisions();
        assert_eq!(p.decide(42), Some(Decision::PromoteByFaults));
        assert_eq!(p.decide(43), Some(Decision::PromoteByFaults));
    }

    #[test]
    fn reset_decision_does_not_clear_stats() {
        let mut p = policy(10, 100);
        p.get_or_insert_with(42, Stats::default).faults = 11;
        p.decide(42);
        p.reset_decision(42);
        assert_eq!(p.stats().get(&42).unwrap().faults, 11);
    }

    #[test]
    fn default_thresholds_never_fire() {
        let mut p: PidPolicy<u32, Stats> = PidPolicy::new(Thresholds::default());
        // Default thresholds are u64::MAX; any sub-MAX stats should not fire.
        p.get_or_insert_with(42, Stats::default).faults = 1_000_000;
        p.get_or_insert_with(42, Stats::default).reads = 1_000_000;
        assert_eq!(p.decide(42), None);
    }

    #[test]
    fn pidstats_write_bytes_default_returns_zero() {
        struct OnlyFaults;
        impl PidStats for OnlyFaults {
            fn page_faults(&self) -> u64 {
                0
            }
            fn read_bytes(&self) -> u64 {
                0
            }
        }
        // write_bytes uses the default trait method -> 0
        let s = OnlyFaults;
        assert_eq!(PidStats::write_bytes(&s), 0);
    }
}
