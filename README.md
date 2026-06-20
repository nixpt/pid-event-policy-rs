# pid-event-policy

Per-PID stats accumulator + threshold-based one-shot decision policy.

A small generic helper for "observe events keyed by PID, decide when one
crosses a threshold, remember the decision so we don't re-emit it" — the
core policy loop in any "mark hot processes" BPF consumer.

Extracted from an internal BPF daemon. The crate knows
nothing about application-specific storage or compression internals; it just provides the generic
`get_or_insert` + `decide` pair that the daemon (and any future
analog) can build on.

## API

```rust,ignore
use pid_event_policy::{PidPolicy, Thresholds, Decision, PidStats};

#[derive(Default)]
struct MyStats { page_faults: u64, read_bytes: u64 }

impl PidStats for MyStats {
    fn page_faults(&self) -> u64 { self.page_faults }
    fn read_bytes(&self) -> u64 { self.read_bytes }
}

let mut policy: PidPolicy<u32, MyStats> = PidPolicy::new(Thresholds {
    page_faults: 1_000,
    read_bytes: 64 * 1024 * 1024,
});

// On each event:
policy.get_or_insert_with(pid, MyStats::default).page_faults += 1;
if let Some(decision) = policy.decide(pid) {
    // first time this PID crossed a threshold
}
```

`decide` is **one-shot**: once a PID emits a decision, subsequent calls for
the same PID return `None` until `reset` is called.

## Generics

- `K: Eq + Hash + Copy` — the per-process key (usually `u32` PID, but any
  hashable copy type works).
- `S: PidStats` — the per-key accumulator. Must be `Default` (or
  constructible via the closure passed to `get_or_insert_with`) and expose
  the three counters via the `PidStats` trait.
