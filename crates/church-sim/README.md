# church-sim

```sh
cargo add --dev church-sim
```

A deterministic simulation of [`church-actor`](../church-actor)'s delivery core: nodes, a virtual clock and a network that loses, repeats, delays, reorders, throttles and partitions frames, all from **one seed**. A failing run is a number you can paste into a test.

```rust
use church_sim::Sim;

let mut sim = Sim::new(42);
sim.add_node("a");
sim.add_node("b").expose("sink");
sim.link_all().loss_percent(30).duplicate_percent(10).delay_ms(1, 40);
for n in 0..20u8 {
    sim.send("a", "b", "sink", vec![n]);
}
sim.run_until_idle(60_000);
assert_eq!(sim.received("b").len(), 20); // lost, repeated and reordered on the way: once each
assert_eq!(sim.acked("a"), 20);
```

It tests the delivery core (numbering, acknowledgements, resends, de-duplication, ordering), not `Node`, actors or a real transport. Part of [church](https://github.com/sorinirimies/church).

## Replayable fault scenarios

`Scenario::new(seed, faults)` builds a bounded script of partitions, loss, crashes, restarts and virtual-time advances. `replay` runs it against a fresh simulator, so the same scenario gives the same deliveries; a failing trace from a fuzz run can be pasted into a test.

`Scenario::to_fixture()` writes it as a versioned text fixture (a version line, the seed, one line per fault, then `end`), and `Scenario::from_fixture` reads it back. Malformed input returns a `FixtureError` that names the line; a truncated fixture is never read as complete.

Storage faults run against an in-memory `Journal` that the scenario owns: `Fault::Append`, `FailAppend` (a write that fails before any byte), `TornAppend` (only the first bytes of the frame reach the journal), `Sync`, and `FailSync` (a failed fsync that loses the bytes not yet durable, as Linux does). `Scenario::replay_with_journal` returns the journal with the simulation; `Journal::recover` reads its durable records and reports a damaged tail. Node names with whitespace or control characters are escaped in a fixture, not refused. A fixture with storage lines does not read in a reader that predates them: it is rejected at the first such line.
