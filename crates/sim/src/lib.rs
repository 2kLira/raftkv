//! Deterministic discrete-event simulator.
//!
//! One thread, a virtual clock, one seed. Every source of nondeterminism is
//! an explicit input: message delays, drops, duplicates, partitions, crashes
//! that lose unsynced bytes, paused processes and per-node clock drift.
//! The same seed reproduces the same run byte for byte; `tests/determinism.rs`
//! runs seeds twice and compares trace hashes to keep that promise honest.
//!
//! The nodes run the real `host::Node` code over a simulated filesystem.

use std::collections::{BTreeMap, BinaryHeap};
use std::cmp::Reverse;
use std::panic::{catch_unwind, AssertUnwindSafe};

use checker::{Op, OpKind, Report};
use host::{ClientOp, ClientReq, ClientResp, HostBugs, Node, NodeConfig};
use raft::rng::Rng;
use raft::{Bugs, Config, Message, NodeId, Role};
use storage::SimFs;

pub mod manual;

// ------------------------------------------------------------------ config

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Faults {
    pub partitions: bool,
    pub crashes: bool,
    pub pauses: bool,
    pub clock: bool,
    pub loss: bool,
    pub duplicates: bool,
}

impl Faults {
    pub fn all() -> Self {
        Faults { partitions: true, crashes: true, pauses: true, clock: true, loss: true, duplicates: true }
    }
    pub fn none() -> Self {
        Faults { partitions: false, crashes: false, pauses: false, clock: false, loss: false, duplicates: false }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AllBugs {
    pub raft: Bugs,
    pub host: HostBugs,
    pub lying_fsync: bool,
}

impl AllBugs {
    pub fn by_name(name: &str) -> Option<Self> {
        let mut b = AllBugs::default();
        match name {
            "none" => {}
            "commit-old-term" => b.raft.commit_old_term = true,
            "unsafe-reads" => b.raft.unsafe_reads = true,
            "no-prevote" => b.raft.no_prevote = true,
            "no-persist-vote" => b.host.no_persist_vote = true,
            "sessions-not-in-snapshot" => b.host.sessions_not_in_snapshot = true,
            "lying-fsync" => b.lying_fsync = true,
            _ => return None,
        }
        Some(b)
    }
    pub const NAMES: [&'static str; 6] =
        ["commit-old-term", "unsafe-reads", "no-prevote", "no-persist-vote", "sessions-not-in-snapshot", "lying-fsync"];
}

#[derive(Clone, Debug)]
pub struct SimConfig {
    pub seed: u64,
    pub nodes: usize,
    pub clients: usize,
    pub keys: u64,
    /// Fault injection runs from t=0 to `chaos_ms`.
    pub chaos_ms: u64,
    /// After healing, writes must resume within this bound (liveness).
    pub liveness_ms: u64,
    /// Total quiet time after healing before final reads.
    pub settle_ms: u64,
    pub faults: Faults,
    pub bugs: AllBugs,
    pub snapshot_every: u64,
    pub tick_ms: u64,
    pub election_ticks: u64,
    pub heartbeat_ticks: u64,
    pub max_delay_ms: u64,
    pub record_trace: bool,
    /// Scripted nemesis instead of random: (time_ms, action).
    pub script: Option<Vec<(u64, Action)>>,
}

impl SimConfig {
    pub fn new(seed: u64, nodes: usize) -> Self {
        SimConfig {
            seed,
            nodes,
            clients: 4,
            keys: 3,
            chaos_ms: 6_000,
            liveness_ms: 4_000,
            settle_ms: 1_500,
            faults: Faults::all(),
            bugs: AllBugs::default(),
            snapshot_every: 48,
            tick_ms: 10,
            election_ticks: 10,
            heartbeat_ticks: 2,
            max_delay_ms: 12,
            record_trace: false,
            script: None,
        }
    }
}

// ------------------------------------------------------------------ nemesis

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// Split nodes into the given groups; nodes talk only within a group.
    Partition(Vec<Vec<usize>>),
    /// Cut a single bidirectional link.
    CutLink(usize, usize),
    /// Two majorities overlapping in one bridge node.
    Bridge(usize),
    IsolateLeader,
    /// Cut the link between the current leader and one specific follower.
    CutLeaderLink(usize),
    Heal,
    Crash(usize),
    /// Cut power inside one of the node's next few disk calls.
    CrashMidWrite(usize, u64),
    Restart(usize),
    Pause(usize, u64),
    /// Per-node clock rate multipliers, in percent.
    Clock(Vec<u64>),
    Loss(u64),
    Duplicate(u64),
}

impl Action {
    pub fn is_fault(&self) -> bool {
        !matches!(self, Action::Heal | Action::Restart(_))
    }
    pub fn name(&self) -> &'static str {
        match self {
            Action::Partition(_) => "partition",
            Action::CutLink(..) => "cut-link",
            Action::Bridge(_) => "bridge",
            Action::IsolateLeader => "isolate-leader",
            Action::CutLeaderLink(_) => "cut-leader-link",
            Action::Heal => "heal",
            Action::Crash(_) => "crash",
            Action::CrashMidWrite(..) => "crash-mid-write",
            Action::Restart(_) => "restart",
            Action::Pause(..) => "pause",
            Action::Clock(_) => "clock-skew",
            Action::Loss(_) => "packet-loss",
            Action::Duplicate(_) => "duplicate",
        }
    }
}

// ------------------------------------------------------------------ results

#[derive(Clone, Debug, Default)]
pub struct Stats {
    pub faults: BTreeMap<&'static str, u64>,
    pub messages: u64,
    pub dropped: u64,
    pub duplicated: u64,
    pub bytes_lost_in_crashes: u64,
    pub leader_elections: u64,
    pub ops_ok: u64,
    pub ops_indeterminate: u64,
    pub writes_acked: u64,
    pub recovery_ms: Option<u64>,
    pub snapshots_installed: u64,
    pub torn_tails_repaired: u64,
    pub mid_write_crashes: u64,
}

impl Stats {
    pub fn total_faults(&self) -> u64 {
        self.faults.values().sum()
    }
}

#[derive(Clone, Debug)]
pub struct SimResult {
    pub seed: u64,
    pub nodes: usize,
    pub trace_hash: u64,
    pub violations: Vec<String>,
    pub check: Option<Report>,
    pub stats: Stats,
    pub trace: Vec<String>,
    pub history: Vec<Op>,
    /// (time, node, role, term) samples whenever a role changes; for diagrams.
    pub roles: Vec<(u64, usize, Role, u64)>,
    /// (time, action) as applied.
    pub nemesis_log: Vec<(u64, Action)>,
}

impl SimResult {
    pub fn ok(&self) -> bool {
        self.violations.is_empty() && self.check.as_ref().map_or(false, |c| c.is_valid())
    }
    pub fn summary(&self) -> String {
        let verdict = if self.ok() { "PASS" } else { "FAIL" };
        let mut s = format!(
            "seed={} nodes={} {} faults={} msgs={} dropped={} acked_writes={} ops_ok={} ops_indeterminate={} elections={} trace={:016x}",
            self.seed,
            self.nodes,
            verdict,
            self.stats.total_faults(),
            self.stats.messages,
            self.stats.dropped,
            self.stats.writes_acked,
            self.stats.ops_ok,
            self.stats.ops_indeterminate,
            self.stats.leader_elections,
            self.trace_hash
        );
        for v in &self.violations {
            s.push_str(&format!("\n  violation: {v}"));
        }
        if let Some(c) = &self.check {
            if !c.is_valid() {
                s.push_str(&format!("\n  checker: {:?}", c.validity));
                for a in c.anomalies.iter().take(5) {
                    s.push_str(&format!("\n    {} key={} {}", a.kind, a.key, a.detail));
                }
            }
        }
        s
    }
}

// ------------------------------------------------------------------ events

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Ev {
    Tick { node: usize, inc: u64 },
    Deliver { msg_to: usize, bytes: Vec<u8> },
    ToServer { node: usize, client: usize, attempt: u64, req: Vec<u8> },
    ToClient { client: usize, attempt: u64, resp: Vec<u8> },
    ClientTimeout { client: usize, attempt: u64 },
    ClientStart { client: usize },
    Nemesis,
    Scripted(usize),
    Restart { node: usize },
    Resume { node: usize },
    Heal,
    StartFinalReads,
}

struct Client {
    seq: u64,
    /// Attempt ids are unique per client across operations, so a late reply
    /// to an old operation can never be mistaken for the current one.
    attempts: u64,
    target: usize,
    cur: Option<CurOp>,
    vals: u64,
    is_final: bool,
    final_keys: Vec<u64>,
}

struct CurOp {
    hist: usize,
    req: ClientReq,
    started: u64,
    attempt: u64,
}

struct Tracer {
    hash: u64,
    keep: bool,
    lines: Vec<String>,
}

impl Tracer {
    fn mix(&mut self, x: u64) {
        for b in x.to_le_bytes() {
            self.hash ^= b as u64;
            self.hash = self.hash.wrapping_mul(0x0100_0000_01b3);
        }
    }
    fn line(&mut self, t: u64, s: String) {
        self.mix(t);
        self.mix(raft::codec::fnv1a(s.as_bytes()));
        if self.keep {
            self.lines.push(format!("{t:>7}ms {s}"));
        }
    }
}

const OP_DEADLINE_MS: u64 = 1_500;
const ATTEMPT_TIMEOUT_MS: u64 = 150;

pub struct Sim {
    cfg: SimConfig,
    now: u64,
    seq: u64,
    queue: BinaryHeap<Reverse<(u64, u64, Ev)>>,
    nodes: Vec<Option<Node<SimFs>>>,
    disks: Vec<Option<SimFs>>,
    incarnation: Vec<u64>,
    paused_until: Vec<u64>,
    clock_pct: Vec<u64>,
    blocked: Vec<Vec<bool>>,
    loss_pct: u64,
    dup_pct: u64,
    clients: Vec<Client>,
    history: Vec<Op>,
    rng_net: Rng,
    rng_nemesis: Rng,
    rng_client: Rng,
    rng_disk: Rng,
    tracer: Tracer,
    stats: Stats,
    violations: Vec<String>,
    leaders_by_term: BTreeMap<u64, usize>,
    /// index -> (entry term, fingerprint, term of the first node to apply it).
    /// The last is an upper bound on the term in which the entry committed.
    applied_by_index: BTreeMap<u64, (u64, u64, u64)>,
    roles: Vec<(u64, usize, Role, u64)>,
    last_role: Vec<(Role, u64)>,
    nemesis_log: Vec<(u64, Action)>,
    healed_at: Option<u64>,
    clients_stopped: bool,
    finished: bool,
}

fn node_id(i: usize) -> NodeId {
    i as NodeId + 1
}

impl Sim {
    pub fn new(cfg: SimConfig) -> Self {
        let n = cfg.nodes;
        let seed = cfg.seed;
        let mut sim = Sim {
            now: 0,
            seq: 0,
            queue: BinaryHeap::new(),
            nodes: (0..n).map(|_| None).collect(),
            disks: (0..n).map(|_| Some(SimFs::with_lying_fsync(cfg.bugs.lying_fsync))).collect(),
            incarnation: vec![0; n],
            paused_until: vec![0; n],
            clock_pct: vec![100; n],
            blocked: vec![vec![false; n]; n],
            loss_pct: 0,
            dup_pct: 0,
            clients: vec![],
            history: vec![],
            rng_net: Rng::stream(seed, "net", 0),
            rng_nemesis: Rng::stream(seed, "nemesis", 0),
            rng_client: Rng::stream(seed, "client", 0),
            rng_disk: Rng::stream(seed, "disk", 0),
            tracer: Tracer { hash: 0xcbf2_9ce4_8422_2325, keep: cfg.record_trace, lines: vec![] },
            stats: Stats::default(),
            violations: vec![],
            leaders_by_term: BTreeMap::new(),
            applied_by_index: BTreeMap::new(),
            roles: vec![],
            last_role: vec![(Role::Follower, 0); n],
            nemesis_log: vec![],
            healed_at: None,
            clients_stopped: false,
            finished: false,
            cfg,
        };
        for i in 0..n {
            sim.boot(i);
        }
        for c in 0..sim.cfg.clients {
            let target = sim.rng_client.range(0, n as u64) as usize;
            sim.clients.push(Client {
                seq: 0,
                attempts: 0,
                target,
                cur: None,
                vals: 0,
                is_final: false,
                final_keys: vec![],
            });
            let d = sim.rng_client.range(0, 50);
            sim.at(d, Ev::ClientStart { client: c });
        }
        match sim.cfg.script.clone() {
            Some(s) => {
                for (i, (t, _)) in s.iter().enumerate() {
                    sim.at_abs(*t, Ev::Scripted(i));
                }
            }
            None => {
                let d = sim.rng_nemesis.range(200, 800);
                sim.at(d, Ev::Nemesis);
            }
        }
        let heal = sim.cfg.chaos_ms;
        sim.at_abs(heal, Ev::Heal);
        sim
    }

    fn at(&mut self, delay: u64, ev: Ev) {
        let t = self.now + delay;
        self.at_abs(t, ev);
    }
    fn at_abs(&mut self, t: u64, ev: Ev) {
        self.seq += 1;
        self.queue.push(Reverse((t, self.seq, ev)));
    }

    fn node_cfg(&self, i: usize) -> NodeConfig {
        let voters: Vec<NodeId> = (0..self.cfg.nodes).map(node_id).collect();
        let mut rc = Config::new(node_id(i), voters);
        rc.election_ticks = self.cfg.election_ticks;
        rc.heartbeat_ticks = self.cfg.heartbeat_ticks;
        rc.bugs = self.cfg.bugs.raft;
        NodeConfig {
            raft: rc,
            seed: self.cfg.seed ^ (self.incarnation[i] << 40),
            snapshot_every: self.cfg.snapshot_every,
            bugs: self.cfg.bugs.host,
        }
    }

    fn boot(&mut self, i: usize) {
        let fs = self.disks[i].take().expect("disk present when booting");
        self.incarnation[i] += 1;
        let cfg = self.node_cfg(i);
        match Node::open(fs, cfg) {
            Ok((node, events)) => {
                for e in events {
                    if e.what == "wal_torn_tail_truncated" {
                        self.stats.torn_tails_repaired += 1;
                    }
                    let l = format!("n{} {} {}", i + 1, e.what, e.detail);
                    self.tracer.line(self.now, l);
                }
                self.nodes[i] = Some(node);
                let inc = self.incarnation[i];
                let d = self.tick_interval(i);
                self.at(d, Ev::Tick { node: i, inc });
            }
            Err(e) => {
                self.violations.push(format!("t={} n{} failed to recover: {e}", self.now, i + 1));
            }
        }
    }

    fn tick_interval(&self, i: usize) -> u64 {
        (self.cfg.tick_ms * self.clock_pct[i] / 100).max(1)
    }

    fn can_talk(&self, a: usize, b: usize) -> bool {
        !self.blocked[a][b]
    }

    // ---------------------------------------------------------- main loop

    pub fn run(mut self) -> SimResult {
        let end = self.cfg.chaos_ms + self.cfg.settle_ms + self.cfg.liveness_ms + 10_000;
        let mut events: u64 = 0;
        while let Some(Reverse((t, _, ev))) = self.queue.pop() {
            if t > end || self.finished {
                break;
            }
            events += 1;
            if events > 20_000_000 {
                self.violations.push(format!("t={t} simulation exceeded 20M events (livelock?)"));
                break;
            }
            self.now = t;
            let r = catch_unwind(AssertUnwindSafe(|| self.handle(ev)));
            if let Err(p) = r {
                let msg = p
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| p.downcast_ref::<&str>().map(|s| s.to_string()))
                    .unwrap_or_else(|| "panic".into());
                self.violations.push(format!("t={} invariant assertion: {msg}", self.now));
            }
            if !self.violations.is_empty() {
                break;
            }
        }
        if !self.finished && self.violations.is_empty() {
            self.violations.push(format!("t={} final reads never completed (liveness)", self.now));
        }
        if self.violations.is_empty() {
            if let (Some(h), None) = (self.healed_at, self.stats.recovery_ms) {
                let _ = h;
                self.violations.push(format!(
                    "liveness: no write acknowledged within {}ms after the network healed",
                    self.cfg.liveness_ms
                ));
            }
        }
        self.stats.ops_ok = self.history.iter().filter(|o| o.ret.is_some()).count() as u64;
        self.stats.ops_indeterminate = self.history.len() as u64 - self.stats.ops_ok;
        self.stats.writes_acked =
            self.history.iter().filter(|o| o.ret.is_some() && matches!(o.kind, OpKind::Append(_))).count() as u64;
        let check = Some(checker::check(&self.history, 20_000_000));
        SimResult {
            seed: self.cfg.seed,
            nodes: self.cfg.nodes,
            trace_hash: self.tracer.hash,
            violations: self.violations,
            check,
            stats: self.stats,
            trace: self.tracer.lines,
            history: self.history,
            roles: self.roles,
            nemesis_log: self.nemesis_log,
        }
    }

    fn handle(&mut self, ev: Ev) {
        match ev {
            Ev::Tick { node, inc } => {
                if self.incarnation[node] != inc || self.nodes[node].is_none() {
                    return;
                }
                let d = self.tick_interval(node);
                if self.paused_until[node] > self.now {
                    let t = self.paused_until[node];
                    self.at_abs(t, Ev::Tick { node, inc });
                    return;
                }
                self.at(d, Ev::Tick { node, inc });
                let out = self.nodes[node].as_mut().unwrap().tick();
                self.after(node, out);
            }
            Ev::Deliver { msg_to, bytes } => {
                let m = Message::decode(&bytes).expect("sim messages decode");
                let from = (m.from - 1) as usize;
                if self.nodes[msg_to].is_none() || !self.can_talk(from, msg_to) {
                    self.stats.dropped += 1;
                    return;
                }
                if self.paused_until[msg_to] > self.now {
                    let t = self.paused_until[msg_to] + 1;
                    self.at_abs(t, Ev::Deliver { msg_to, bytes });
                    return;
                }
                self.tracer.mix(self.now);
                self.tracer.mix(raft::codec::fnv1a(&bytes));
                if self.tracer.keep {
                    self.tracer.lines.push(format!(
                        "{:>7}ms n{}->n{} {} term={}",
                        self.now,
                        m.from,
                        m.to,
                        m.kind_name(),
                        m.term
                    ));
                }
                let out = self.nodes[msg_to].as_mut().unwrap().step(m);
                self.after(msg_to, out);
            }
            Ev::ToServer { node, client, attempt, req } => {
                if self.nodes[node].is_none() {
                    return;
                }
                if self.paused_until[node] > self.now {
                    let t = self.paused_until[node] + 1;
                    self.at_abs(t, Ev::ToServer { node, client, attempt, req });
                    return;
                }
                let r = ClientReq::decode(&req).unwrap();
                let token = ((client as u64) << 32) | attempt;
                let out = self.nodes[node].as_mut().unwrap().client(token, r);
                self.after(node, out);
            }
            Ev::ToClient { client, attempt, resp } => {
                let r = ClientResp::decode(&resp).unwrap();
                self.client_response(client, attempt, r);
            }
            Ev::ClientTimeout { client, attempt } => self.client_timeout(client, attempt),
            Ev::ClientStart { client } => self.client_start(client),
            Ev::Nemesis => {
                if self.now >= self.cfg.chaos_ms {
                    return;
                }
                let a = self.pick_action();
                self.apply_action(a);
                let d = self.rng_nemesis.range(150, 900);
                self.at(d, Ev::Nemesis);
            }
            Ev::Scripted(i) => {
                let a = self.cfg.script.as_ref().unwrap()[i].1.clone();
                self.apply_action(a);
            }
            Ev::Restart { node } => {
                if self.nodes[node].is_none() && self.disks[node].is_some() {
                    self.tracer.line(self.now, format!("nemesis restart n{}", node + 1));
                    self.nemesis_log.push((self.now, Action::Restart(node)));
                    self.boot(node);
                }
            }
            Ev::Resume { node } => {
                if self.paused_until[node] <= self.now {
                    self.tracer.line(self.now, format!("nemesis resume n{}", node + 1));
                }
            }
            Ev::Heal => {
                self.apply_action(Action::Heal);
                for i in 0..self.cfg.nodes {
                    if self.nodes[i].is_none() && self.disks[i].is_some() {
                        self.boot(i);
                    }
                    self.paused_until[i] = 0;
                    self.clock_pct[i] = 100;
                }
                self.loss_pct = 0;
                self.dup_pct = 0;
                self.healed_at = Some(self.now);
                self.tracer.line(self.now, "chaos over: all faults healed, all nodes up".into());
                let t = self.now + self.cfg.settle_ms.max(self.cfg.liveness_ms);
                self.at_abs(t, Ev::StartFinalReads);
            }
            Ev::StartFinalReads => {
                self.clients_stopped = true;
                let id = self.clients.len();
                let keys: Vec<u64> = (0..self.cfg.keys).rev().collect();
                self.clients.push(Client {
                    seq: 0,
                    attempts: 0,
                    target: 0,
                    cur: None,
                    vals: 0,
                    is_final: true,
                    final_keys: keys,
                });
                // Give in-flight client ops time to finish first.
                self.at(OP_DEADLINE_MS + 50, Ev::ClientStart { client: id });
            }
        }
    }

    /// Route a node's output into the network and check safety invariants.
    fn after(&mut self, i: usize, out: Result<host::Output, storage::StorageError>) {
        let out = match out {
            Ok(o) => o,
            Err(e) => {
                let off = self.nodes[i].as_ref().map_or(false, |n| n.storage.fs.powered_off());
                if off {
                    // Power died mid-step: nothing from this step leaves the node.
                    let node = self.nodes[i].take().unwrap();
                    let mut fs = node.storage.fs;
                    let lost = fs.crash(&mut self.rng_disk);
                    self.stats.bytes_lost_in_crashes += lost;
                    self.stats.mid_write_crashes += 1;
                    self.disks[i] = Some(fs);
                    self.tracer.line(self.now, format!("n{} lost power mid-write (lost {lost} unsynced bytes)", i + 1));
                    let d = self.rng_nemesis.range(50, 1500);
                    self.at(d, Ev::Restart { node: i });
                } else {
                    self.violations.push(format!("t={} n{} storage error: {e}", self.now, i + 1));
                }
                return;
            }
        };
        for e in &out.events {
            let l = format!("n{} term={} {} {}", i + 1, e.term, e.what, e.detail);
            self.tracer.line(self.now, l);
            if e.what == "became_leader" {
                self.stats.leader_elections += 1;
                self.check_leader_completeness(i);
                self.check_log_matching();
            }
            if e.what == "snapshot_installed" {
                self.stats.snapshots_installed += 1;
            }
        }
        // Figure 3: Election Safety.
        let (role, term) = {
            let n = self.nodes[i].as_ref().unwrap();
            (n.raft.role(), n.raft.term())
        };
        if role == Role::Leader {
            if let Some(&other) = self.leaders_by_term.get(&term) {
                if other != i {
                    self.violations.push(format!(
                        "t={} election safety: n{} and n{} both leader in term {term}",
                        self.now,
                        other + 1,
                        i + 1
                    ));
                }
            } else {
                self.leaders_by_term.insert(term, i);
            }
        }
        if self.last_role[i] != (role, term) {
            self.last_role[i] = (role, term);
            self.roles.push((self.now, i, role, term));
        }
        // Figure 3: State Machine Safety.
        for e in &out.applied {
            let fp = e.fingerprint();
            match self.applied_by_index.get(&e.index) {
                Some(&(t, f, _)) if f != fp => self.violations.push(format!(
                    "t={} state machine safety: n{} applied term {} at index {}, others applied term {t}",
                    self.now,
                    i + 1,
                    e.term,
                    e.index
                )),
                Some(_) => {}
                None => {
                    self.applied_by_index.insert(e.index, (e.term, fp, term));
                }
            }
        }
        for m in out.messages {
            self.send(i, m);
        }
        for (tok, resp) in out.replies {
            let client = (tok >> 32) as usize;
            let attempt = tok & 0xFFFF_FFFF;
            let d = self.rng_net.range(1, self.cfg.max_delay_ms + 1);
            self.at(d, Ev::ToClient { client, attempt, resp: resp.encode() });
        }
    }

    fn send(&mut self, from: usize, m: Message) {
        self.stats.messages += 1;
        let to = (m.to - 1) as usize;
        if !self.can_talk(from, to) || self.rng_net.chance(self.loss_pct as f64 / 100.0) {
            self.stats.dropped += 1;
            return;
        }
        let bytes = m.encode();
        let d = self.rng_net.range(1, self.cfg.max_delay_ms + 1);
        if self.rng_net.chance(self.dup_pct as f64 / 100.0) {
            self.stats.duplicated += 1;
            let d2 = self.rng_net.range(1, 4 * self.cfg.max_delay_ms + 1);
            self.at(d2, Ev::Deliver { msg_to: to, bytes: bytes.clone() });
        }
        self.at(d, Ev::Deliver { msg_to: to, bytes });
    }

    // ---------------------------------------------------------- invariants

    fn check_leader_completeness(&mut self, i: usize) {
        let n = self.nodes[i].as_ref().unwrap();
        let snap = n.raft.snapshot().meta.index;
        let lt = n.raft.term();
        let mut bad = None;
        for (&idx, &(term, fp, committed_by)) in self.applied_by_index.range(snap + 1..) {
            // Figure 3 only promises the entry to leaders of LATER terms than
            // the one it committed in. A stale candidate that wins an old term
            // after a pause is legal (found by the milestone-1 review).
            if committed_by >= lt {
                continue;
            }
            match n.raft.entry(idx) {
                Some(e) if e.fingerprint() == fp => {}
                _ => {
                    bad = Some((idx, term));
                    break;
                }
            }
        }
        if let Some((idx, term)) = bad {
            self.violations.push(format!(
                "t={} leader completeness: new leader n{} (term {}) lacks committed entry {idx} (term {term})",
                self.now,
                i + 1,
                n.raft.term()
            ));
        }
    }

    fn check_log_matching(&mut self) {
        let up: Vec<usize> = (0..self.cfg.nodes).filter(|&i| self.nodes[i].is_some()).collect();
        for (x, &a) in up.iter().enumerate() {
            for &b in &up[x + 1..] {
                let ra = &self.nodes[a].as_ref().unwrap().raft;
                let rb = &self.nodes[b].as_ref().unwrap().raft;
                let lo = ra.snapshot().meta.index.max(rb.snapshot().meta.index) + 1;
                let hi = ra.last_index().min(rb.last_index());
                let mut top = None;
                for idx in (lo..=hi).rev() {
                    if ra.term_at(idx) == rb.term_at(idx) {
                        top = Some(idx);
                        break;
                    }
                }
                if let Some(top) = top {
                    for idx in lo..=top {
                        if ra.entry(idx) != rb.entry(idx) {
                            self.violations.push(format!(
                                "t={} log matching: n{} and n{} agree on term at {top} but differ at {idx}",
                                self.now,
                                a + 1,
                                b + 1
                            ));
                            return;
                        }
                    }
                }
            }
        }
    }

    // ---------------------------------------------------------- clients

    fn client_start(&mut self, c: usize) {
        if self.clients[c].cur.is_some() {
            return;
        }
        let cl = &self.clients[c];
        if cl.is_final {
            let Some(&key) = self.clients[c].final_keys.last() else {
                self.finished = true;
                return;
            };
            self.begin_op(c, ClientOp::Read { key });
            return;
        }
        if self.clients_stopped {
            return;
        }
        let key = self.rng_client.range(0, self.cfg.keys);
        let op = if self.rng_client.chance(0.5) {
            self.clients[c].vals += 1;
            let val = (c as u64 + 1) * 1_000_000 + self.clients[c].vals;
            ClientOp::Append { key, val }
        } else {
            ClientOp::Read { key }
        };
        self.begin_op(c, op);
    }

    fn begin_op(&mut self, c: usize, op: ClientOp) {
        let process = c as u64;
        let (key, kind) = match op {
            ClientOp::Append { key, val } => (key, OpKind::Append(val)),
            ClientOp::Read { key } => (key, OpKind::Read(None)),
        };
        self.history.push(Op { process, key, call: self.now, ret: None, kind });
        let cl = &mut self.clients[c];
        cl.seq += 1;
        let req = ClientReq { client: c as u64 + 1, seq: cl.seq, op };
        cl.cur = Some(CurOp { hist: self.history.len() - 1, req, started: self.now, attempt: 0 });
        self.send_attempt(c);
    }

    fn send_attempt(&mut self, c: usize) {
        let cl = &mut self.clients[c];
        cl.attempts += 1;
        let attempt = cl.attempts;
        let cur = cl.cur.as_mut().unwrap();
        cur.attempt = attempt;
        let req = cur.req.encode();
        let node = cl.target;
        let d = self.rng_net.range(1, self.cfg.max_delay_ms + 1);
        self.at(d, Ev::ToServer { node, client: c, attempt, req });
        self.at(ATTEMPT_TIMEOUT_MS, Ev::ClientTimeout { client: c, attempt });
    }

    fn finish_op(&mut self, c: usize, result: Option<Vec<u64>>) {
        let cur = self.clients[c].cur.take().unwrap();
        let op = &mut self.history[cur.hist];
        op.ret = Some(self.now);
        if let OpKind::Read(_) = op.kind {
            op.kind = OpKind::Read(result);
        }
        if let (Some(h), None, OpKind::Append(_)) = (self.healed_at, self.stats.recovery_ms, &op.kind) {
            if op.call >= h {
                self.stats.recovery_ms = Some(self.now - h);
                if self.now - h > self.cfg.liveness_ms {
                    self.violations.push(format!(
                        "liveness: first write after healing took {}ms (bound {}ms)",
                        self.now - h,
                        self.cfg.liveness_ms
                    ));
                }
            }
        }
        if self.clients[c].is_final {
            self.clients[c].final_keys.pop();
            self.client_start(c);
        } else {
            let d = self.rng_client.range(0, 20);
            self.at(d, Ev::ClientStart { client: c });
        }
    }

    fn client_response(&mut self, c: usize, attempt: u64, r: ClientResp) {
        let Some(cur) = &self.clients[c].cur else { return };
        if cur.attempt != attempt {
            return;
        }
        match r {
            ClientResp::AppendOk => self.finish_op(c, None),
            ClientResp::ReadOk(v) => self.finish_op(c, Some(v)),
            ClientResp::NotLeader(hint) => {
                let n = self.cfg.nodes as u64;
                self.clients[c].target = match hint {
                    Some(h) => (h - 1) as usize,
                    None => self.rng_client.range(0, n) as usize,
                };
                self.retry_later(c);
            }
            ClientResp::Retry => self.retry_later(c),
        }
    }

    fn retry_later(&mut self, c: usize) {
        // Bump the attempt so the pending timeout is ignored, then resend after a backoff.
        let cl = &mut self.clients[c];
        cl.attempts += 1;
        let attempt = cl.attempts;
        cl.cur.as_mut().unwrap().attempt = attempt;
        let d = self.rng_client.range(5, 25);
        self.at(d, Ev::ClientTimeout { client: c, attempt });
    }

    fn client_timeout(&mut self, c: usize, attempt: u64) {
        let Some(cur) = &self.clients[c].cur else { return };
        if cur.attempt != attempt {
            return;
        }
        let deadline = if self.clients[c].is_final { 10_000 } else { OP_DEADLINE_MS };
        if self.now - cur.started > deadline {
            // Give up: the op stays indeterminate in the history.
            self.clients[c].cur = None;
            if self.clients[c].is_final {
                self.violations.push(format!("t={} liveness: final read could not complete in 10s", self.now));
                return;
            }
            let d = self.rng_client.range(0, 20);
            self.at(d, Ev::ClientStart { client: c });
            return;
        }
        let n = self.cfg.nodes as u64;
        self.clients[c].target = self.rng_client.range(0, n) as usize;
        self.send_attempt(c);
    }

    // ---------------------------------------------------------- nemesis

    fn current_leader(&self) -> Option<usize> {
        (0..self.cfg.nodes)
            .filter(|&i| self.nodes[i].as_ref().map_or(false, |n| n.raft.role() == Role::Leader))
            .max_by_key(|&i| self.nodes[i].as_ref().unwrap().raft.term())
    }

    fn pick_action(&mut self) -> Action {
        let f = self.cfg.faults;
        let n = self.cfg.nodes;
        let r = &mut self.rng_nemesis;
        let mut menu: Vec<&str> = vec!["heal", "heal"];
        if f.partitions {
            menu.extend(["partition", "isolate-leader", "bridge", "cut-link"]);
        }
        if f.crashes {
            menu.extend(["crash", "crash-mid-write", "crash-mid-write"]);
        }
        if f.pauses {
            menu.push("pause");
        }
        if f.clock {
            menu.push("clock");
        }
        if f.loss {
            menu.push("loss");
        }
        if f.duplicates {
            menu.push("dup");
        }
        let choice = *r.pick(&menu);
        match choice {
            "partition" => {
                let mut ids: Vec<usize> = (0..n).collect();
                r.shuffle(&mut ids);
                let k = r.range(1, n as u64) as usize;
                Action::Partition(vec![ids[..k].to_vec(), ids[k..].to_vec()])
            }
            "isolate-leader" => Action::IsolateLeader,
            "bridge" => Action::Bridge(r.range(0, n as u64) as usize),
            "cut-link" => {
                let a = r.range(0, n as u64) as usize;
                let b = (a + r.range(1, n as u64) as usize) % n;
                Action::CutLink(a, b)
            }
            "crash" => Action::Crash(r.range(0, n as u64) as usize),
            "crash-mid-write" => Action::CrashMidWrite(r.range(0, n as u64) as usize, r.range(1, 9)),
            "pause" => Action::Pause(r.range(0, n as u64) as usize, r.range(50, 1000)),
            "clock" => Action::Clock((0..n).map(|_| r.range(60, 160)).collect()),
            "loss" => Action::Loss(r.range(5, 35)),
            "dup" => Action::Duplicate(r.range(5, 30)),
            _ => Action::Heal,
        }
    }

    fn set_groups(&mut self, groups: &[Vec<usize>]) {
        let n = self.cfg.nodes;
        for a in 0..n {
            for b in 0..n {
                let same = groups.iter().any(|g| g.contains(&a) && g.contains(&b));
                self.blocked[a][b] = !same;
            }
        }
    }

    fn apply_action(&mut self, a: Action) {
        let n = self.cfg.nodes;
        if a.is_fault() {
            *self.stats.faults.entry(a.name()).or_default() += 1;
        }
        let desc = match &a {
            Action::Partition(g) => {
                self.set_groups(g);
                let fmt = |g: &Vec<usize>| g.iter().map(|x| format!("n{}", x + 1)).collect::<Vec<_>>().join(",");
                format!("partition {}", g.iter().map(fmt).collect::<Vec<_>>().join(" | "))
            }
            Action::CutLink(x, y) => {
                self.blocked[*x][*y] = true;
                self.blocked[*y][*x] = true;
                format!("cut link n{}<->n{}", x + 1, y + 1)
            }
            Action::Bridge(b) => {
                let others: Vec<usize> = (0..n).filter(|i| i != b).collect();
                let half = others.len() / 2;
                let mut g1 = others[..half].to_vec();
                let mut g2 = others[half..].to_vec();
                g1.push(*b);
                g2.push(*b);
                self.set_groups(&[g1, g2]);
                format!("bridge through n{}", b + 1)
            }
            Action::IsolateLeader => match self.current_leader() {
                Some(l) => {
                    let rest: Vec<usize> = (0..n).filter(|&i| i != l).collect();
                    self.set_groups(&[vec![l], rest]);
                    format!("isolate leader n{}", l + 1)
                }
                None => "isolate leader (none)".into(),
            },
            Action::CutLeaderLink(k) => match self.current_leader() {
                Some(l) => {
                    let f = if *k == l { (l + 1) % n } else { *k };
                    self.blocked[l][f] = true;
                    self.blocked[f][l] = true;
                    format!("cut link leader n{}<->n{}", l + 1, f + 1)
                }
                None => "cut leader link (no leader)".into(),
            },
            Action::Heal => {
                for row in self.blocked.iter_mut() {
                    row.iter_mut().for_each(|x| *x = false);
                }
                self.loss_pct = 0;
                self.dup_pct = 0;
                "heal network".into()
            }
            Action::Crash(i) => {
                if let Some(node) = self.nodes[*i].take() {
                    let mut fs = node.storage.fs;
                    let lost = fs.crash(&mut self.rng_disk);
                    self.stats.bytes_lost_in_crashes += lost;
                    self.disks[*i] = Some(fs);
                    let d = self.rng_nemesis.range(50, 1500);
                    self.at(d, Ev::Restart { node: *i });
                    format!("crash n{} (lost {lost} unsynced bytes)", i + 1)
                } else {
                    format!("crash n{} (already down)", i + 1)
                }
            }
            Action::CrashMidWrite(i, k) => match self.nodes[*i].as_mut() {
                Some(node) => {
                    node.storage.fs.arm_power_cut(*k);
                    format!("power cut armed on n{} at its {k}th disk call", i + 1)
                }
                None => format!("crash-mid-write n{} (already down)", i + 1),
            },
            Action::Restart(i) => {
                if self.nodes[*i].is_none() && self.disks[*i].is_some() {
                    self.boot(*i);
                }
                format!("restart n{}", i + 1)
            }
            Action::Pause(i, ms) => {
                self.paused_until[*i] = self.now + ms;
                self.at(*ms, Ev::Resume { node: *i });
                format!("pause n{} for {ms}ms", i + 1)
            }
            Action::Clock(p) => {
                self.clock_pct = p.clone();
                format!("clock rates {:?}%", p)
            }
            Action::Loss(p) => {
                self.loss_pct = *p;
                format!("packet loss {p}%")
            }
            Action::Duplicate(p) => {
                self.dup_pct = *p;
                format!("duplicate {p}% of messages")
            }
        };
        self.nemesis_log.push((self.now, a));
        self.tracer.line(self.now, format!("nemesis {desc}"));
    }
}

/// Run one seed.
pub fn run(cfg: SimConfig) -> SimResult {
    Sim::new(cfg).run()
}
