//! The replicated state machine: key -> list of u64, with append and read.
//! List-append (as in Jepsen's Elle) instead of a plain register: a read
//! returns the whole history of the key, so a lost or duplicated write is
//! visible in the data itself instead of hiding behind an overwrite.
//!
//! Client sessions (thesis §6.3) give exactly-once semantics for retried
//! appends. The session table is part of the snapshot; forgetting it there
//! is one of the seeded bugs the harness has to catch.

use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Command {
    pub client: u64,
    pub seq: u64,
    pub key: u64,
    pub val: u64,
}

impl Command {
    pub fn encode(&self) -> Vec<u8> {
        let mut v = Vec::with_capacity(32);
        for x in [self.client, self.seq, self.key, self.val] {
            v.extend_from_slice(&x.to_le_bytes());
        }
        v
    }
    pub fn decode(b: &[u8]) -> Option<Self> {
        if b.len() != 32 {
            return None;
        }
        let f = |i: usize| u64::from_le_bytes(b[i * 8..i * 8 + 8].try_into().unwrap());
        Some(Command { client: f(0), seq: f(1), key: f(2), val: f(3) })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Applied {
    Applied,
    /// Same (client, seq) already applied: a retry. Acknowledge, do nothing.
    Duplicate,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Kv {
    data: BTreeMap<u64, Vec<u64>>,
    sessions: BTreeMap<u64, u64>,
    /// Seeded bug: drop the session table from snapshots.
    pub bug_sessions_not_in_snapshot: bool,
}

impl Kv {
    pub fn new() -> Self {
        Kv::default()
    }

    pub fn apply(&mut self, c: &Command) -> Applied {
        let last = self.sessions.get(&c.client).copied().unwrap_or(0);
        if c.seq <= last {
            return Applied::Duplicate;
        }
        self.sessions.insert(c.client, c.seq);
        self.data.entry(c.key).or_default().push(c.val);
        Applied::Applied
    }

    pub fn read(&self, key: u64) -> Vec<u64> {
        self.data.get(&key).cloned().unwrap_or_default()
    }

    pub fn keys(&self) -> usize {
        self.data.len()
    }

    pub fn snapshot(&self) -> Vec<u8> {
        let mut v = Vec::new();
        let put = |v: &mut Vec<u8>, x: u64| v.extend_from_slice(&x.to_le_bytes());
        put(&mut v, self.data.len() as u64);
        for (k, list) in &self.data {
            put(&mut v, *k);
            put(&mut v, list.len() as u64);
            for x in list {
                put(&mut v, *x);
            }
        }
        if self.bug_sessions_not_in_snapshot {
            put(&mut v, 0);
        } else {
            put(&mut v, self.sessions.len() as u64);
            for (c, s) in &self.sessions {
                put(&mut v, *c);
                put(&mut v, *s);
            }
        }
        v
    }

    pub fn restore(&mut self, b: &[u8]) -> Result<(), &'static str> {
        let bug = self.bug_sessions_not_in_snapshot;
        *self = Kv::default();
        self.bug_sessions_not_in_snapshot = bug;
        if b.is_empty() {
            return Ok(());
        }
        let mut pos = 0usize;
        let mut get = || -> Result<u64, &'static str> {
            if pos + 8 > b.len() {
                return Err("snapshot truncated");
            }
            let x = u64::from_le_bytes(b[pos..pos + 8].try_into().unwrap());
            pos += 8;
            Ok(x)
        };
        let nkeys = get()?;
        for _ in 0..nkeys {
            let k = get()?;
            let n = get()?;
            let mut list = Vec::new();
            for _ in 0..n {
                list.push(get()?);
            }
            self.data.insert(k, list);
        }
        let ns = get()?;
        for _ in 0..ns {
            let c = get()?;
            let s = get()?;
            self.sessions.insert(c, s);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn retries_apply_once() {
        let mut kv = Kv::new();
        let c = Command { client: 1, seq: 1, key: 9, val: 100 };
        assert_eq!(kv.apply(&c), Applied::Applied);
        assert_eq!(kv.apply(&c), Applied::Duplicate);
        assert_eq!(kv.read(9), vec![100]);
    }
    #[test]
    fn snapshot_roundtrip_keeps_sessions() {
        let mut kv = Kv::new();
        kv.apply(&Command { client: 1, seq: 5, key: 1, val: 10 });
        kv.apply(&Command { client: 2, seq: 1, key: 1, val: 11 });
        let mut kv2 = Kv::new();
        kv2.restore(&kv.snapshot()).unwrap();
        assert_eq!(kv, kv2);
        assert_eq!(kv2.apply(&Command { client: 1, seq: 5, key: 1, val: 10 }), Applied::Duplicate);
    }
    #[test]
    fn seeded_bug_forgets_sessions() {
        let mut kv = Kv { bug_sessions_not_in_snapshot: true, ..Kv::default() };
        kv.apply(&Command { client: 1, seq: 5, key: 1, val: 10 });
        let mut kv2 = Kv { bug_sessions_not_in_snapshot: true, ..Kv::default() };
        kv2.restore(&kv.snapshot()).unwrap();
        assert_eq!(kv2.apply(&Command { client: 1, seq: 5, key: 1, val: 10 }), Applied::Applied);
    }
}
