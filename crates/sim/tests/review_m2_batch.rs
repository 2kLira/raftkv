//! Review M2: the real server feeds `Node::batch` with many peer messages and
//! client requests at once (group commit), but the simulator only ever calls
//! `tick`/`step`/`client` one input at a time. This is a small randomized
//! simulator that drives the hosts exactly like `raftkv` does (one `batch`
//! per loop with everything that is queued) and checks Figure 3 plus
//! linearizability of the client history.

use std::collections::BTreeMap;

use checker::{Op, OpKind};
use host::{ClientOp, ClientReq, ClientResp, HostBugs, Node, NodeConfig};
use raft::rng::Rng;
use raft::{Config, Message, Role};
use storage::SimFs;

enum In {
    Msg(Message),
    Req(u64, ClientReq),
}

struct Cur {
    hist: usize,
    req: ClientReq,
    started: u64,
    attempt: u64,
    sent_at: u64,
}

struct Cl {
    seq: u64,
    attempts: u64,
    target: usize,
    cur: Option<Cur>,
    vals: u64,
    idle_until: u64,
}

pub struct R {
    pub violations: Vec<String>,
    pub acked: usize,
    pub valid: bool,
    pub detail: String,
    pub crashes: u64,
    pub snaps: u64,
}

pub fn run(seed: u64, n: usize, steps: u64) -> R {
    let mut rng = Rng::new(seed);
    let mut nodes: Vec<Option<Node<SimFs>>> = vec![];
    let mut disks: Vec<Option<SimFs>> = vec![];
    let mut boots = 0u64;
    let snap_every = std::env::var("REVIEW_SNAP").ok().and_then(|v| v.parse().ok()).unwrap_or_else(|| rng.range(2, 15));
    let max_batch: usize = std::env::var("REVIEW_MAXBATCH").ok().and_then(|v| v.parse().ok()).unwrap_or(64);
    let boot = |i: usize, fs: SimFs, boots: &mut u64| -> Node<SimFs> {
        *boots += 1;
        let mut rc = Config::new(i as u64 + 1, (1..=n as u64).collect());
        let bug = std::env::var("REVIEW_BUG").unwrap_or_default();
        rc.max_batch = max_batch;
        rc.bugs.unsafe_reads = bug == "unsafe-reads";
        rc.bugs.commit_old_term = bug == "commit-old-term";
        let hb = HostBugs { sessions_not_in_snapshot: bug == "sessions", no_persist_vote: bug == "vote" };
        let cfg = NodeConfig { raft: rc, seed: seed * 1000 + *boots, snapshot_every: snap_every, bugs: hb };
        Node::open(fs, cfg).unwrap_or_else(|e| panic!("seed {seed}: n{} refused to start: {e}", i + 1)).0
    };
    for i in 0..n {
        nodes.push(Some(boot(i, SimFs::new(), &mut boots)));
        disks.push(None);
    }
    let mut inbox: Vec<Vec<(u64, In)>> = (0..n).map(|_| vec![]).collect();
    let mut to_client: Vec<(u64, u64, ClientResp)> = vec![];
    let mut paused = vec![0u64; n];
    let mut down_until = vec![0u64; n];
    let mut group: Vec<usize> = vec![0; n];
    let mut leaders: BTreeMap<u64, usize> = BTreeMap::new();
    let mut applied: BTreeMap<u64, u64> = BTreeMap::new();
    let mut violations = vec![];
    let ncl = 6;
    let keys = 3;
    let mut cls: Vec<Cl> =
        (0..ncl).map(|i| Cl { seq: 0, attempts: 0, target: i % n, cur: None, vals: 0, idle_until: 0 }).collect();
    let mut history: Vec<Op> = vec![];
    let chaos_end = steps * 2 / 3;
    let mut crashes = 0;
    let mut snaps = 0;
    let loss = rng.range(0, 15) as f64 / 100.0;
    let dup = rng.range(0, 10) as f64 / 100.0;

    let mut t = 0u64;
    while t < steps + 3000 {
        t += 1;
        let chaos = t < chaos_end;
        // ---------------- nemesis
        if chaos && rng.chance(0.01) {
            let i = rng.range(0, n as u64) as usize;
            match rng.range(0, 5) {
                0 => {
                    if let Some(node) = nodes[i].take() {
                        let mut fs = node.storage.fs;
                        fs.crash(&mut rng);
                        disks[i] = Some(fs);
                        inbox[i].clear();
                        down_until[i] = t + rng.range(5, 200);
                        crashes += 1;
                    }
                }
                1 => {
                    if let Some(node) = nodes[i].as_mut() {
                        node.storage.fs.arm_power_cut(rng.range(1, 6));
                    }
                }
                2 => paused[i] = t + rng.range(5, 300),
                3 => {
                    for g in group.iter_mut() {
                        *g = rng.range(0, 2) as usize;
                    }
                }
                _ => {
                    for g in group.iter_mut() {
                        *g = 0;
                    }
                }
            }
        }
        if t == chaos_end {
            for g in group.iter_mut() {
                *g = 0;
            }
            for p in paused.iter_mut() {
                *p = 0;
            }
        }
        for i in 0..n {
            if nodes[i].is_none() && disks[i].is_some() && (t >= down_until[i] || !chaos) {
                let fs = disks[i].take().unwrap();
                nodes[i] = Some(boot(i, fs, &mut boots));
            }
        }

        // ---------------- clients
        let stopped = t >= steps;
        for c in 0..ncl {
            let cl = &mut cls[c];
            if cl.cur.is_none() && !stopped && t >= cl.idle_until {
                let key = rng.range(0, keys);
                let op = if rng.chance(0.5) {
                    cl.vals += 1;
                    ClientOp::Append { key, val: (c as u64 + 1) * 1_000_000 + cl.vals }
                } else {
                    ClientOp::Read { key }
                };
                let kind = match op {
                    ClientOp::Append { val, .. } => OpKind::Append(val),
                    ClientOp::Read { .. } => OpKind::Read(None),
                };
                history.push(Op { process: c as u64, key, call: t, ret: None, kind });
                cl.seq += 1;
                let req = ClientReq { client: c as u64 + 1, seq: cl.seq, op };
                cl.cur = Some(Cur { hist: history.len() - 1, req, started: t, attempt: 0, sent_at: 0 });
                cl.attempts += 1;
                let a = cl.attempts;
                let cur = cl.cur.as_mut().unwrap();
                cur.attempt = a;
                cur.sent_at = t;
                let d = rng.range(1, 4);
                inbox[cl.target].push((t + d, In::Req(((c as u64) << 32) | a, cur.req.clone())));
            } else if let Some(cur) = cl.cur.as_mut() {
                if t - cur.started > 400 {
                    cl.cur = None; // indeterminate
                    cl.idle_until = t + rng.range(0, 5);
                } else if t - cur.sent_at > 40 {
                    cl.target = rng.range(0, n as u64) as usize;
                    cl.attempts += 1;
                    cur.attempt = cl.attempts;
                    cur.sent_at = t;
                    let d = rng.range(1, 4);
                    inbox[cl.target].push((t + d, In::Req(((c as u64) << 32) | cur.attempt, cur.req.clone())));
                }
            }
        }
        // replies
        let mut due = vec![];
        to_client.retain(|(at, tok, r)| {
            if *at <= t {
                due.push((*tok, r.clone()));
                false
            } else {
                true
            }
        });
        for (tok, r) in due {
            let c = (tok >> 32) as usize;
            let a = tok & 0xFFFF_FFFF;
            let cl = &mut cls[c];
            let Some(cur) = cl.cur.as_mut() else { continue };
            if cur.attempt != a {
                continue;
            }
            let resend = |cl: &mut Cl, rng: &mut Rng, inbox: &mut Vec<Vec<(u64, In)>>| {
                cl.attempts += 1;
                let cur = cl.cur.as_mut().unwrap();
                cur.attempt = cl.attempts;
                cur.sent_at = t;
                let d = rng.range(1, 6);
                inbox[cl.target].push((t + d, In::Req(((c as u64) << 32) | cur.attempt, cur.req.clone())));
            };
            match r {
                ClientResp::AppendOk | ClientResp::ReadOk(_) => {
                    let h = &mut history[cur.hist];
                    h.ret = Some(t);
                    if let ClientResp::ReadOk(v) = r {
                        assert!(matches!(h.kind, OpKind::Read(_)), "seed {seed}: ReadOk for an append");
                        h.kind = OpKind::Read(Some(v));
                    } else {
                        assert!(matches!(h.kind, OpKind::Append(_)), "seed {seed}: AppendOk for a read");
                    }
                    cl.cur = None;
                    cl.idle_until = t + rng.range(0, 5);
                }
                ClientResp::NotLeader(h) => {
                    cl.target = match h {
                        Some(h) => h as usize - 1,
                        None => rng.range(0, n as u64) as usize,
                    };
                    resend(cl, &mut rng, &mut inbox);
                }
                ClientResp::Retry => resend(cl, &mut rng, &mut inbox),
            }
        }

        // ---------------- nodes: one batch per loop, like raftkv
        let mut order: Vec<usize> = (0..n).collect();
        rng.shuffle(&mut order);
        for i in order {
            if nodes[i].is_none() || paused[i] > t {
                continue;
            }
            let mut ready = vec![];
            let mut keep = vec![];
            for (at, x) in std::mem::take(&mut inbox[i]) {
                if at <= t {
                    ready.push(x)
                } else {
                    keep.push((at, x))
                }
            }
            inbox[i] = keep;
            // Some inputs arrive after this loop iteration started.
            rng.shuffle(&mut ready);
            let mut msgs = vec![];
            let mut reqs = vec![];
            for x in ready {
                match x {
                    In::Msg(m) => msgs.push(m),
                    In::Req(tok, r) => reqs.push((tok, r)),
                }
            }
            let ticks = if rng.chance(0.3) { 1 } else { 0 };
            if msgs.is_empty() && reqs.is_empty() && ticks == 0 {
                continue;
            }
            let res = nodes[i].as_mut().unwrap().batch(ticks, msgs, reqs);
            let out = match res {
                Ok(o) => o,
                Err(e) => {
                    let node = nodes[i].take().unwrap();
                    assert!(node.storage.fs.powered_off(), "seed {seed}: storage error {e}");
                    let mut fs = node.storage.fs;
                    fs.crash(&mut rng);
                    disks[i] = Some(fs);
                    inbox[i].clear();
                    down_until[i] = t + rng.range(5, 100);
                    crashes += 1;
                    continue;
                }
            };
            let node = nodes[i].as_ref().unwrap();
            if node.raft.role() == Role::Leader {
                let term = node.raft.term();
                match leaders.get(&term) {
                    Some(&o) if o != i => violations.push(format!("t={t} election safety term {term}: n{} n{}", o + 1, i + 1)),
                    Some(_) => {}
                    None => {
                        leaders.insert(term, i);
                    }
                }
            }
            for e in &out.events {
                if e.what == "snapshot_installed" {
                    snaps += 1;
                }
            }
            for e in &out.applied {
                let fp = e.fingerprint();
                match applied.get(&e.index) {
                    Some(&f) if f != fp => violations.push(format!("t={t} state machine safety at index {} on n{}", e.index, i + 1)),
                    Some(_) => {}
                    None => {
                        applied.insert(e.index, fp);
                    }
                }
            }
            for m in out.messages {
                let to = (m.to - 1) as usize;
                if group[to] != group[i] || rng.chance(loss) {
                    continue;
                }
                let d = rng.range(1, 6);
                if rng.chance(dup) {
                    let d2 = rng.range(1, 30);
                    inbox[to].push((t + d2, In::Msg(m.clone())));
                }
                inbox[to].push((t + d, In::Msg(m)));
            }
            for (tok, r) in out.replies {
                let d = rng.range(1, 4);
                to_client.push((t + d, tok, r));
            }
        }
    }

    // final reads, one per key, through a fresh client loop
    for key in 0..keys {
        let mut got = None;
        let call = t;
        'outer: for attempt in 0..2000u64 {
            for i in 0..n {
                let Some(node) = nodes[i].as_mut() else { continue };
                let req = ClientReq { client: 999, seq: attempt + 1, op: ClientOp::Read { key } };
                let out = node.batch(1, vec![], vec![(77, req)]).unwrap();
                for (_, r) in &out.replies {
                    if let ClientResp::ReadOk(v) = r {
                        got = Some(v.clone());
                        break 'outer;
                    }
                }
                // deliver messages synchronously
                let mut q: Vec<Message> = out.messages;
                let mut guard = 0;
                while let Some(m) = q.pop() {
                    guard += 1;
                    if guard > 10_000 {
                        break;
                    }
                    let to = (m.to - 1) as usize;
                    if let Some(nn) = nodes[to].as_mut() {
                        let o = nn.batch(0, vec![m], vec![]).unwrap();
                        for (tok, r) in &o.replies {
                            if *tok == 77 {
                                if let ClientResp::ReadOk(v) = r {
                                    got = Some(v.clone());
                                }
                            }
                        }
                        q.extend(o.messages);
                    }
                }
                if got.is_some() {
                    break 'outer;
                }
            }
            t += 1;
        }
        t += 1;
        history.push(Op { process: 999, key, call, ret: got.as_ref().map(|_| t), kind: OpKind::Read(got) });
    }
    let rep = checker::check(&history, 5_000_000);
    let acked = history.iter().filter(|o| o.ret.is_some() && matches!(o.kind, OpKind::Append(_))).count();
    R {
        violations,
        acked,
        valid: rep.is_valid(),
        detail: format!("{:?} {:?}", rep.validity, rep.anomalies.iter().take(3).collect::<Vec<_>>()),
        crashes,
        snaps,
    }
}

#[test]
fn review_m2_batch_sweep() {
    let seeds: u64 = std::env::var("REVIEW_SEEDS").ok().and_then(|s| s.parse().ok()).unwrap_or(40);
    let start: u64 = std::env::var("REVIEW_START").ok().and_then(|s| s.parse().ok()).unwrap_or(1);
    let mut bad = vec![];
    let (mut acked, mut crashes, mut snaps) = (0, 0, 0);
    for s in start..start + seeds {
        for n in [3, 5] {
            let r = run(s, n, 6000);
            acked += r.acked;
            crashes += r.crashes;
            snaps += r.snaps;
            if !r.violations.is_empty() || !r.valid {
                bad.push(format!("seed {s} n={n}: {:?} {}", r.violations.first(), r.detail));
            }
        }
    }
    eprintln!("acked={acked} crashes={crashes} snapshots_installed={snaps}");
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}
