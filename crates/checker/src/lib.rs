//! Linearizability checker for a list-append key-value store.
//!
//! Two layers:
//!   1. Direct anomaly detection (Elle-style, cheap, readable): lost confirmed
//!      writes, stale reads, duplicates, phantom values, incompatible orders.
//!   2. A full Wing & Gong search with Lowe's memoisation (the algorithm behind
//!      Porcupine), per key (P-compositionality).
//!
//! Operations that timed out are *indeterminate*: they may or may not have
//! taken effect, and their window stays open until the end of history.
//! An indeterminate append whose value no read ever observed is dropped
//! (treating it as never applied is always consistent); one that *was*
//! observed must be linearized somewhere.

use std::collections::{BTreeMap, HashMap, HashSet};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OpKind {
    Append(u64),
    /// `None` = the read did not complete.
    Read(Option<Vec<u64>>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Op {
    pub process: u64,
    pub key: u64,
    pub call: u64,
    /// `None` = indeterminate (timed out, crashed client, gave up).
    pub ret: Option<u64>,
    pub kind: OpKind,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Anomaly {
    pub kind: &'static str,
    pub key: u64,
    pub detail: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Validity {
    Valid,
    Invalid,
    /// The search budget ran out before a verdict.
    Unknown,
}

#[derive(Clone, Debug)]
pub struct Report {
    pub validity: Validity,
    pub anomalies: Vec<Anomaly>,
    pub ops: usize,
    pub keys: usize,
    pub states_explored: u64,
}

impl Report {
    pub fn is_valid(&self) -> bool {
        self.validity == Validity::Valid
    }
}

pub fn check(history: &[Op], budget_per_key: u64) -> Report {
    let mut by_key: BTreeMap<u64, Vec<&Op>> = BTreeMap::new();
    for op in history {
        by_key.entry(op.key).or_default().push(op);
    }
    let mut anomalies = vec![];
    let mut validity = Validity::Valid;
    let mut explored = 0;
    for (&key, ops) in &by_key {
        let direct = direct_anomalies(key, ops);
        // A direct anomaly already proves the key non-linearizable; skip the search.
        let (v, n) = if direct.is_empty() { wgl(ops, budget_per_key) } else { (Validity::Invalid, 0) };
        explored += n;
        if !direct.is_empty() || v == Validity::Invalid {
            validity = Validity::Invalid;
            if direct.is_empty() {
                anomalies.push(Anomaly {
                    kind: "not-linearizable",
                    key,
                    detail: "no linearization exists (found by exhaustive search)".into(),
                });
            }
            anomalies.extend(direct);
        } else if v == Validity::Unknown && validity == Validity::Valid {
            validity = Validity::Unknown;
        }
    }
    Report { validity, anomalies, ops: history.len(), keys: by_key.len(), states_explored: explored }
}

fn is_prefix(a: &[u64], b: &[u64]) -> bool {
    a.len() <= b.len() && b[..a.len()] == *a
}

/// Direct checks, in O((ops + total read length) log ops) so they scale to
/// real-process histories with tens of thousands of operations.
fn direct_anomalies(key: u64, ops: &[&Op]) -> Vec<Anomaly> {
    let mut out = vec![];
    let mut appended: HashMap<u64, &Op> = HashMap::new();
    for op in ops {
        if let OpKind::Append(v) = op.kind {
            if appended.insert(v, op).is_some() {
                out.push(Anomaly { kind: "bad-history", key, detail: format!("value {v} appended twice; values must be unique") });
            }
        }
    }
    let reads: Vec<(&Op, &Vec<u64>)> = ops
        .iter()
        .filter_map(|op| match (&op.kind, op.ret) {
            (OpKind::Read(Some(r)), Some(_)) => Some((*op, r)),
            _ => None,
        })
        .collect();
    if reads.is_empty() {
        return out;
    }

    // 1. All reads must agree on one order: each is a prefix of the longest.
    let longest: &Vec<u64> = reads.iter().map(|(_, v)| *v).max_by_key(|v| v.len()).unwrap();
    for (_, v) in &reads {
        if !is_prefix(v, longest) {
            out.push(Anomaly { kind: "incompatible-order", key, detail: format!("{:?} is not a prefix of the longest read", v) });
            return out;
        }
    }
    // From here on every read is longest[..len], so checks run on `longest` once.

    // 2. Duplicates and phantoms in the longest read cover all reads.
    let mut pos: HashMap<u64, usize> = HashMap::with_capacity(longest.len());
    for (i, v) in longest.iter().enumerate() {
        if pos.insert(*v, i).is_some() {
            out.push(Anomaly { kind: "duplicate-apply", key, detail: format!("value {v} appears twice in the list") });
        }
        if !appended.contains_key(v) {
            out.push(Anomaly { kind: "phantom-value", key, detail: format!("read saw {v}, which nobody appended") });
        }
    }
    if !out.is_empty() {
        return out;
    }

    // 3. Future reads: a read of length k returned before some value in its
    //    prefix was even invoked. Prefix max of append call times.
    let mut max_call = Vec::with_capacity(longest.len() + 1);
    max_call.push(0u64);
    for v in longest {
        let c = appended[v].call;
        max_call.push((*max_call.last().unwrap()).max(c));
    }
    for (r, v) in &reads {
        if max_call[v.len()] > r.ret.unwrap() {
            out.push(Anomaly {
                kind: "future-read",
                key,
                detail: format!("read returned at t={} saw a value appended later", r.ret.unwrap()),
            });
            return out;
        }
    }

    // 4. Lost writes: an acknowledged append must be in every read invoked after
    //    its acknowledgement. Suffix min of read length over reads sorted by call.
    let mut by_call: Vec<(u64, usize)> = reads.iter().map(|(r, v)| (r.call, v.len())).collect();
    by_call.sort();
    let mut suffix_min = vec![usize::MAX; by_call.len() + 1];
    for i in (0..by_call.len()).rev() {
        suffix_min[i] = suffix_min[i + 1].min(by_call[i].1);
    }
    for (v, a) in &appended {
        let Some(done) = a.ret else { continue };
        let first_after = by_call.partition_point(|&(c, _)| c <= done);
        let shortest = suffix_min[first_after];
        if shortest == usize::MAX {
            continue;
        }
        let needed = pos.get(v).map(|p| p + 1);
        if needed.map_or(true, |n| shortest < n) {
            out.push(Anomaly {
                kind: "lost-write",
                key,
                detail: format!(
                    "append({v}) by p{} acknowledged at t={done}; a read invoked after that returned {shortest} values without it",
                    a.process
                ),
            });
            return out;
        }
    }

    // 5. Stale reads: a read must see at least what any read that finished
    //    before it started saw. Prefix max of length over reads sorted by return.
    let mut by_ret: Vec<(u64, usize)> = reads.iter().map(|(r, v)| (r.ret.unwrap(), v.len())).collect();
    by_ret.sort();
    let mut prefix_max = vec![0usize; by_ret.len() + 1];
    for i in 0..by_ret.len() {
        prefix_max[i + 1] = prefix_max[i].max(by_ret[i].1);
    }
    for (r, v) in &reads {
        let before = by_ret.partition_point(|&(t, _)| t < r.call);
        if prefix_max[before] > v.len() {
            out.push(Anomaly {
                kind: "stale-read",
                key,
                detail: format!(
                    "read at t={} saw {} values; a read that finished before it started saw {}",
                    r.call,
                    v.len(),
                    prefix_max[before]
                ),
            });
            return out;
        }
    }
    out
}

const NIL: usize = usize::MAX;

enum WKind {
    Append(u64),
    Read(usize),
}

struct WOp {
    call: u64,
    ret: u64,
    kind: WKind,
}

fn wgl(ops: &[&Op], budget: u64) -> (Validity, u64) {
    // State abstraction (see below) needs the longest read, L. Values a read
    // can observe are exactly the values in L when reads are prefix-ordered.
    let longest: Vec<u64> = ops
        .iter()
        .filter_map(|o| match &o.kind {
            OpKind::Read(Some(r)) if o.ret.is_some() => Some(r),
            _ => None,
        })
        .max_by_key(|r| r.len())
        .cloned()
        .unwrap_or_default();
    let observed: HashSet<u64> = longest.iter().copied().collect();
    let wops: Vec<WOp> = ops
        .iter()
        .filter(|o| match &o.kind {
            OpKind::Append(v) => o.ret.is_some() || observed.contains(v),
            OpKind::Read(r) => r.is_some() && o.ret.is_some(),
        })
        .map(|o| {
            let kind = match &o.kind {
                // A read is summarised by its length, or usize::MAX if it is not
                // a prefix of L (then it can never match an undiverged state).
                OpKind::Read(Some(r)) => WKind::Read(if is_prefix(r, &longest) { r.len() } else { usize::MAX }),
                OpKind::Append(v) => WKind::Append(*v),
                OpKind::Read(None) => unreachable!(),
            };
            WOp { call: o.call, ret: o.ret.unwrap_or(u64::MAX), kind }
        })
        .collect();
    let n = wops.len();
    if n == 0 {
        return (Validity::Valid, 0);
    }

    // Events: (time, is_return, op). Calls sort before returns at equal times,
    // so operations touching the same instant count as concurrent.
    let mut evs: Vec<(u64, bool, usize)> = vec![];
    for (i, o) in wops.iter().enumerate() {
        evs.push((o.call, false, i));
        evs.push((o.ret, true, i));
    }
    evs.sort();
    let m = evs.len();
    // Doubly linked list over events; index m is the head sentinel.
    let mut next = vec![NIL; m + 1];
    let mut prev = vec![NIL; m + 1];
    let head = m;
    let mut last = head;
    for i in 0..m {
        next[last] = i;
        prev[i] = last;
        last = i;
    }
    let mut ret_of = vec![0usize; n];
    for (i, &(_, is_ret, op)) in evs.iter().enumerate() {
        if is_ret {
            ret_of[op] = i;
        }
    }

    // State abstraction. Every successful read must equal the state, and all
    // reads are prefixes of the longest one, L (otherwise the direct check
    // already reported "incompatible-order"). So the only thing that matters
    // about the state is "equal to L[..k]" or "diverged from L forever".
    // That collapses the state space from permutations to |L|+2 values and
    // makes the memoisation actually bite.
    const DIRTY: u64 = u64::MAX;

    let words = n.div_ceil(64);
    let mut lin = vec![0u64; words];
    let mut state: u64 = 0;
    let mut cache: HashSet<(Vec<u64>, u64)> = HashSet::new();
    let mut stack: Vec<(usize, u64)> = vec![];
    let mut entry = next[head];
    let mut steps = 0u64;
    // Keep the memo table under ~1 GiB however many operations there are.
    let max_cache = (1usize << 30) / (words * 8 + 48);

    let unlink = |i: usize, next: &mut Vec<usize>, prev: &mut Vec<usize>| {
        let (p, nx) = (prev[i], next[i]);
        next[p] = nx;
        if nx != NIL {
            prev[nx] = p;
        }
    };
    let relink = |i: usize, next: &mut Vec<usize>, prev: &mut Vec<usize>| {
        let (p, nx) = (prev[i], next[i]);
        next[p] = i;
        if nx != NIL {
            prev[nx] = i;
        }
    };

    while next[head] != NIL {
        steps += 1;
        // Bound time and memory: past the budget the honest answer is "unknown".
        if steps > budget || cache.len() > max_cache {
            return (Validity::Unknown, steps);
        }
        let (_, is_ret, op) = evs[entry];
        if !is_ret {
            let new_state = match wops[op].kind {
                WKind::Append(v) => {
                    let k = state as usize;
                    if state != DIRTY && k < longest.len() && longest[k] == v {
                        Some(state + 1)
                    } else {
                        Some(DIRTY)
                    }
                }
                WKind::Read(len) => {
                    if state != DIRTY && len == state as usize {
                        Some(state)
                    } else {
                        None
                    }
                }
            };
            if let Some(ns) = new_state {
                let mut nl = lin.clone();
                nl[op / 64] |= 1 << (op % 64);
                if cache.insert((nl.clone(), ns)) {
                    stack.push((entry, std::mem::replace(&mut state, ns)));
                    lin = nl;
                    unlink(entry, &mut next, &mut prev);
                    unlink(ret_of[op], &mut next, &mut prev);
                    entry = next[head];
                    continue;
                }
            }
            entry = next[entry];
        } else {
            let Some((e, s)) = stack.pop() else {
                return (Validity::Invalid, steps);
            };
            let (_, _, op) = evs[e];
            lin[op / 64] &= !(1 << (op % 64));
            state = s;
            relink(ret_of[op], &mut next, &mut prev);
            relink(e, &mut next, &mut prev);
            entry = next[e];
        }
    }
    (Validity::Valid, steps)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn app(p: u64, call: u64, ret: Option<u64>, v: u64) -> Op {
        Op { process: p, key: 1, call, ret, kind: OpKind::Append(v) }
    }
    fn rd(p: u64, call: u64, ret: u64, v: &[u64]) -> Op {
        Op { process: p, key: 1, call, ret: Some(ret), kind: OpKind::Read(Some(v.to_vec())) }
    }

    #[test]
    fn sequential_history_is_valid() {
        let h = vec![app(1, 0, Some(1), 10), app(1, 2, Some(3), 11), rd(2, 4, 5, &[10, 11])];
        assert!(check(&h, 1_000_000).is_valid());
    }

    #[test]
    fn concurrent_appends_either_order() {
        let h = vec![app(1, 0, Some(10), 1), app(2, 0, Some(10), 2), rd(3, 11, 12, &[2, 1])];
        assert!(check(&h, 1_000_000).is_valid());
    }

    #[test]
    fn lost_confirmed_write_is_caught() {
        let h = vec![app(1, 0, Some(1), 10), app(1, 2, Some(3), 11), rd(2, 4, 5, &[10])];
        let r = check(&h, 1_000_000);
        assert_eq!(r.validity, Validity::Invalid);
        assert!(r.anomalies.iter().any(|a| a.kind == "lost-write"));
    }

    #[test]
    fn stale_read_is_caught() {
        let h = vec![app(1, 0, Some(1), 10), rd(2, 0, 5, &[10]), rd(3, 6, 7, &[])];
        let r = check(&h, 1_000_000);
        assert_eq!(r.validity, Validity::Invalid);
    }

    #[test]
    fn indeterminate_append_may_or_may_not_happen() {
        let not_seen = vec![app(1, 0, None, 10), rd(2, 5, 6, &[])];
        assert!(check(&not_seen, 1_000_000).is_valid());
        let seen = vec![app(1, 0, None, 10), rd(2, 5, 6, &[10])];
        assert!(check(&seen, 1_000_000).is_valid());
    }

    #[test]
    fn indeterminate_append_cannot_appear_then_vanish() {
        let h = vec![app(1, 0, None, 10), rd(2, 5, 6, &[10]), rd(2, 7, 8, &[])];
        assert_eq!(check(&h, 1_000_000).validity, Validity::Invalid);
    }

    #[test]
    fn duplicated_retry_is_caught() {
        // The register model would accept this; list-append does not.
        let h = vec![app(1, 0, None, 10), app(2, 1, Some(2), 11), rd(3, 3, 4, &[10, 11, 10])];
        let r = check(&h, 1_000_000);
        assert_eq!(r.validity, Validity::Invalid);
        assert!(r.anomalies.iter().any(|a| a.kind == "duplicate-apply"));
    }

    #[test]
    fn wgl_alone_rejects_subtle_order_violation() {
        // a then b strictly ordered in real time, but a read observes [b, a].
        let h = vec![app(1, 0, Some(1), 1), app(2, 2, Some(3), 2), rd(3, 4, 5, &[2, 1])];
        let ops: Vec<&Op> = h.iter().collect();
        assert_eq!(wgl(&ops, 1_000_000).0, Validity::Invalid);
    }

    #[test]
    fn wgl_handles_many_concurrent_ops() {
        // 12 concurrent appends then a read: valid, must finish fast thanks to memoisation.
        let mut h: Vec<Op> = (0..12).map(|i| app(i, 0, Some(100), i)).collect();
        let order: Vec<u64> = (0..12).rev().collect();
        h.push(rd(99, 101, 102, &order));
        let r = check(&h, 5_000_000);
        assert!(r.is_valid(), "{:?}", r.validity);
    }

    /// Brute force: try every subset of indeterminate appends and every
    /// real-time-respecting order. Exponential; only for tiny histories.
    fn brute_force(h: &[Op]) -> bool {
        let ops: Vec<&Op> = h.iter().filter(|o| !matches!(o.kind, OpKind::Read(None))).collect();
        let info: Vec<usize> = (0..ops.len()).filter(|&i| ops[i].ret.is_none()).collect();
        for mask in 0..(1u32 << info.len()) {
            let incl: Vec<usize> = (0..ops.len())
                .filter(|i| match info.iter().position(|x| x == i) {
                    Some(b) => mask & (1 << b) != 0,
                    None => true,
                })
                .collect();
            if perm(&ops, &incl, &mut vec![], &mut vec![false; ops.len()]) {
                return true;
            }
        }
        false
    }

    fn perm(ops: &[&Op], incl: &[usize], order: &mut Vec<usize>, used: &mut Vec<bool>) -> bool {
        if order.len() == incl.len() {
            let mut st: Vec<u64> = vec![];
            for &i in order.iter() {
                match &ops[i].kind {
                    OpKind::Append(v) => st.push(*v),
                    OpKind::Read(Some(r)) => {
                        if *r != st {
                            return false;
                        }
                    }
                    _ => {}
                }
            }
            return true;
        }
        for &i in incl {
            if used[i] {
                continue;
            }
            // i may go next only if no unplaced included op finished before i started.
            let blocked = incl.iter().any(|&j| !used[j] && j != i && ops[j].ret.map_or(false, |r| r < ops[i].call));
            if blocked {
                continue;
            }
            used[i] = true;
            order.push(i);
            if perm(ops, incl, order, used) {
                return true;
            }
            order.pop();
            used[i] = false;
        }
        false
    }

    #[test]
    fn agrees_with_brute_force_on_random_histories() {
        let mut seed: u64 = 0x1234_5678;
        let mut rnd = |n: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % n
        };
        let (mut valid, mut invalid) = (0, 0);
        for _ in 0..3000 {
            let n = 2 + rnd(5) as usize;
            let mut h = vec![];
            let mut next_val = 1;
            let mut truth: Vec<u64> = vec![];
            for p in 0..n as u64 {
                let call = rnd(10);
                let ret = if rnd(5) == 0 { None } else { Some(call + 1 + rnd(6)) };
                if rnd(2) == 0 {
                    h.push(Op { process: p, key: 1, call, ret, kind: OpKind::Append(next_val) });
                    truth.push(next_val);
                    next_val += 1;
                } else {
                    // A plausible-looking read: a prefix of a random shuffle of values so far.
                    let mut v = truth.clone();
                    if rnd(3) == 0 && v.len() > 1 {
                        let a = rnd(v.len() as u64) as usize;
                        v.swap(0, a);
                    }
                    let k = rnd(v.len() as u64 + 1) as usize;
                    v.truncate(k);
                    let ret = ret.or(Some(call + 1));
                    h.push(Op { process: p, key: 1, call, ret, kind: OpKind::Read(Some(v)) });
                }
            }
            let expect = brute_force(&h);
            let got = check(&h, 10_000_000);
            assert_ne!(got.validity, Validity::Unknown);
            assert_eq!(got.is_valid(), expect, "history: {h:#?} anomalies: {:?}", got.anomalies);
            if expect { valid += 1 } else { invalid += 1 }
        }
        assert!(valid > 300 && invalid > 300, "valid={valid} invalid={invalid}");
    }

    #[test]
    fn scales_to_real_process_histories() {
        // 4 clients, 40k ops on one key, overlapping in pairs: like the chaos bench.
        let mut h = vec![];
        let mut list = vec![];
        let mut t = 0;
        for i in 0..20_000u64 {
            list.push(i);
            h.push(app(i % 4, t, Some(t + 3), i));
            h.push(rd((i + 1) % 4, t + 1, t + 4, &list));
            t += 2;
        }
        let start = std::time::Instant::now();
        let r = check(&h, 50_000_000);
        assert!(r.is_valid(), "{:?} {:?}", r.validity, r.anomalies.first());
        assert!(start.elapsed().as_secs() < 20, "checker too slow: {:?}", start.elapsed());
    }
}
