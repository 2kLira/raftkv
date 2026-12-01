# raftkv

A linearizable key-value store on Raft, written from scratch in Rust, and the machinery to try to break it: a deterministic network simulator where any failure replays from a seed, a linearizability checker, and a nemesis that kills, pauses, partitions and cuts power mid-write. The node code that runs in the simulator is the same code that runs in the real binary.

<!-- gen:headline -->
**Building it turned up 11 real bugs** (6 in the store, 5 in the test harness itself), each now a regression test. Since the last fix: 93,480 injected faults across 10,000 deterministic simulations plus 22 against real processes (`kill -9`, `SIGSTOP`, iptables partitions), **zero linearizability violations**. A build with a deliberately planted bug fails the same tests, so green means something.
<!-- /gen:headline -->

The worst one: a single flipped bit in a WAL record's length looked like a torn write, so recovery quietly threw away fsynced records behind it, enough to lose a write the client had already been told was committed.

Every simulated run replays byte for byte from its seed, so anything a sweep finds is a command you can paste:

```
cargo run --release -p sim -- repro --seed 50057 --nodes 3
```

![Leader election during a network partition, replayed from a simulator run](docs/election.svg)

<!-- gen:election -->
Above: simulator seed 7, five nodes. The leader is cut off at 1200 ms; a new one is elected 123 ms later while the old one steps down on its own and, thanks to PreVote, never inflates its term. Generated from the run itself by `scripts/render_election.py`.
<!-- /gen:election -->

## Bugs the harness found

Each row was a real bug, found while building this, and is now a regression test. Generated from [docs/bugs_found.json](docs/bugs_found.json); the README script fails if a listed test does not exist.

| bug | in | found by | regression test |
|---|---|---|---|
<!-- gen:bugs -->
| Random fault injection could not see 3 of 6 seeded bugs (Figure 8 commit rule, forgotten vote, no PreVote) | harness | seeded-bug sweep | `figure8_counting_old_term_replicas_loses_a_committed_entry` |
| Leader re-sent appends on every response; under a lying fsync each heartbeat started an endless ping-pong (livelock, sim seed 148 at the time) | raft | simulator | `lying_fsync_is_caught` |
| A flipped bit in a WAL record length looked like a torn tail; recovery dropped fsynced records and lost an acknowledged write | storage | milestone-1 reviewer | `length_bit_flip_refuses_to_start_instead_of_losing_a_write` |
| The simulator only crashed between steps, so no crash ever lost a byte and torn-write recovery was never exercised | harness | milestone-1 reviewer | `crashes_in_the_simulator_actually_lose_unsynced_bytes` |
| Power loss between the two renames of a snapshot install resurrected a conflicting log suffix | storage | milestone-1 reviewer | `crash_between_snap_rename_and_wal_rename_resurrects_conflicting_suffix` |
| Leader Completeness check flagged a legal stale-term leader as a violation (false positive that aborted runs) | harness | milestone-1 reviewer | `leader_of_older_term_is_not_a_completeness_violation` |
| After discarding an unanchored log, a node kept appending to the old WAL file; the next restart saw a gap (sim seed 50057 at the time) | storage | simulator mid-write power cuts | `appends_after_discarding_an_unanchored_log_replay_cleanly` |
| The linearizability checker was quadratic and hung on real-process histories | checker | real-process chaos | `scales_to_real_process_histories` |
| Real-process chaos passed with stale reads enabled: clients always followed the leader and never asked the old one | harness | seeded-bug control run | `chaos_control_unsafe_reads` |
| A pipelined burst from one client queued peer acks behind it until the leader failed CheckQuorum | server | milestone-2 reviewer | `pipelined_burst_does_not_depose_the_leader` |
| A client that stopped reading froze the whole node on a blocking socket write | server | milestone-2 reviewer | `client_that_never_reads_does_not_freeze_the_node` |
<!-- /gen:bugs -->

The ones in the harness matter as much as the ones in the store. The simulator was blind to power loss until a reviewer noticed no crash had ever lost a byte; the real-process chaos test passed with stale reads switched on until a control run with a planted bug proved it could fail.

## How it is tested

**Deterministic simulation** (`crates/sim`). One thread, a virtual clock, one seed. The nemesis partitions the network (halves, bridges, a single cut link, an isolated leader), drops, duplicates and reorders messages, skews per-node clocks, pauses processes, crashes nodes, and cuts power in the middle of a write so unsynced bytes are lost and the last record is torn. After every event it checks the Figure 3 invariants; at the end, the client history goes through the checker. A test runs seeds twice and compares trace hashes, so a failing seed always reproduces.

<!-- gen:volume -->
Volume behind those numbers: 4,972,804 acknowledged writes checked in simulation (3 and 5 nodes) and 371,162 operations checked against real processes.
<!-- /gen:volume -->

<!-- gen:faults -->
Fault mix in the simulations: crash-mid-write 17,037, cut-link 8,642, isolate-leader 8,580, pause 8,550, clock-skew 8,536, duplicate 8,488, crash 8,487, packet-loss 8,434, bridge 8,392, partition 8,334.
<!-- /gen:faults -->

**Linearizability checker** (`crates/checker`). Wing and Gong search with Lowe's memoisation, per key, over a list-append model (as in Jepsen's Elle) so a lost or duplicated write shows up in the data instead of hiding behind an overwrite. Timed-out operations are indeterminate. The checker is itself cross-checked against brute force on 3,000 random histories.

**The harness tests itself.** Six bugs can be switched on with a flag, and each one must be caught or the build fails: committing an old-term entry by counting replicas (the paper's Figure 8), forgetting the vote across a crash, reads without ReadIndex, a session table missing from snapshots, an fsync that lies, and Raft without PreVote. Random search does not find three of them, so they have named, step-by-step scenarios in `crates/sim/tests/scenarios.rs`, each run with and without the protection.

**Real processes** (`raftkv-bench chaos`). Three or five `raftkv` processes under load, while the nemesis sends `kill -9`, `SIGSTOP`, and iptables partitions that cut a node off from its peers but not from clients. Readers are pinned to nodes, Jepsen-style, so a stale leader actually gets asked.

<!-- gen:control -->
Control run: the same chaos test against a build with a seeded bug (`--bug unsafe-reads`) comes out **invalid** (lost-write key=40), so a green result is not the test being blind.
<!-- /gen:control -->

## What is in here

Raft as a pure state machine (`crates/raft`, zero dependencies): leader election with PreVote and CheckQuorum, log replication with the §5.4.2 commit rule, snapshots with InstallSnapshot, and linearizable reads through ReadIndex. Clock, network and disk are all inputs, which is what makes deterministic simulation possible.

Around it: a list-append KV with client sessions for exactly-once retries (`crates/kv`), a write-ahead log with checksummed records and crash-safe snapshot install (`crates/storage`), and one host layer (`crates/host`) that enforces "persist before you send". That same host code runs inside the simulator over a fake disk and inside the real `raftkv` binary over TCP, so the recovery path that runs after a real power cut is the one the simulator tortures thousands of times.
## Performance

<!-- gen:bench -->
| | 3 nodes | 5 nodes |
|---|---:|---:|
| writes/s (16 clients, fsync on) | 9,403 | 8,419 |
| write latency p50 / p99 / p99.9 (ms) | 1.59 / 3.72 / 16.34 | 1.72 / 4.14 / 18.68 |
| linearizable reads/s (ReadIndex) | 29,744 | 20,947 |
| read latency p50 / p99 (ms) | 0.52 / 0.98 | 0.73 / 1.47 |
| leader changes during the run | 0 | 0 |

All processes on one machine with 2 cores, over loopback; raw fsync on this disk is 0.128 ms p50. With 5 processes on 2 cores the 3 vs 5 gap measures CPU contention as much as quorum size. Read these as relative numbers, not as a claim about production hardware.
<!-- /gen:bench -->

## Run it

```
cargo test --release --workspace       # unit, scenario, determinism and sweep tests
scripts/torture.sh                     # long simulation sweep -> results/torture_*.json
sudo scripts/bench.sh                  # benchmarks + real-process chaos -> results/*.json
cargo run --release -q -p sim --example election_timeline > results/election.json
python3 scripts/render_election.py results/election.json docs/election.svg
python3 scripts/readme_numbers.py      # rewrites every number in this README
```

A three-node cluster by hand:

```
for i in 1 2 3; do
  target/release/raftkv --id $i --data data/n$i \
    --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 \
    --client 127.0.0.1:710$i --http 127.0.0.1:720$i &
done
curl -s 127.0.0.1:7201/status
curl -s 127.0.0.1:7201/metrics | grep raftkv_term
```

Logs are one JSON object per line with node, term, role, commit index and a closed vocabulary of events (`became_leader`, `snapshot_installed`, `wal_torn_tail_truncated`, ...). A node whose log is corrupt in the middle refuses to start and says which file and byte offset; it never silently drops data.
## How it was designed

Before any code, three reviewers with opposite priorities (a Raft-paper purist, an on-call SRE, and a Jepsen-style tester) each proposed a design blind to the others, then attacked the other two with concrete failure scenarios. The arbitration, including who was right, why, and what was thrown away, is in [docs/DECISIONES.md](docs/DECISIONES.md) (written in Spanish), with the original proposals in `docs/debate/`. After each milestone a fresh reviewer that only saw the repository was told to lose an acknowledged write; their tests are the `review_*` files.

## Scope

Deliberately out: cluster membership changes (planned as single-server changes, thesis §4.1, not built), joint consensus, lease-based reads, leadership transfer, sharding, TLS. The goal was to show the consensus core and the evidence that it holds, not to compete with etcd.

MIT licensed.
