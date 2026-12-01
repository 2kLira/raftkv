use crate::codec::{CodecError, Dec, Enc};

pub type NodeId = u64;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EntryData {
    /// Appended by every new leader (Raft §8): a leader only learns its true
    /// commit index once an entry of its own term commits.
    Noop,
    Command(Vec<u8>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub term: u64,
    pub index: u64,
    pub data: EntryData,
}

impl Entry {
    pub fn encode(&self, e: &mut Enc) {
        e.u64(self.term).u64(self.index);
        match &self.data {
            EntryData::Noop => {
                e.u8(0);
            }
            EntryData::Command(b) => {
                e.u8(1).bytes(b);
            }
        }
    }
    pub fn decode(d: &mut Dec) -> Result<Self, CodecError> {
        let term = d.u64()?;
        let index = d.u64()?;
        let data = match d.u8()? {
            0 => EntryData::Noop,
            1 => EntryData::Command(d.bytes()?),
            _ => return Err(CodecError("bad entry tag")),
        };
        Ok(Entry { term, index, data })
    }
    pub fn fingerprint(&self) -> u64 {
        let mut e = Enc::new();
        self.encode(&mut e);
        crate::codec::fnv1a(&e.buf)
    }
}

/// State that must be on stable storage before answering any RPC (Figure 2).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct HardState {
    pub term: u64,
    pub vote: Option<NodeId>,
}

impl HardState {
    pub fn encode(&self, e: &mut Enc) {
        e.u64(self.term).u64(self.vote.unwrap_or(0));
    }
    pub fn decode(d: &mut Dec) -> Result<Self, CodecError> {
        let term = d.u64()?;
        let v = d.u64()?;
        Ok(HardState { term, vote: if v == 0 { None } else { Some(v) } })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct SnapshotMeta {
    pub index: u64,
    pub term: u64,
    pub voters: Vec<NodeId>,
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct Snapshot {
    pub meta: SnapshotMeta,
    pub data: Vec<u8>,
}

impl Snapshot {
    pub fn encode(&self, e: &mut Enc) {
        e.u64(self.meta.index).u64(self.meta.term).u64s(&self.meta.voters).bytes(&self.data);
    }
    pub fn decode(d: &mut Dec) -> Result<Self, CodecError> {
        let index = d.u64()?;
        let term = d.u64()?;
        let voters = d.u64s()?;
        let data = d.bytes()?;
        Ok(Snapshot { meta: SnapshotMeta { index, term, voters }, data })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MsgKind {
    /// Thesis §9.6. Carries term+1 but changes nothing on the receiver.
    PreVote { last_index: u64, last_term: u64 },
    PreVoteResp { granted: bool },
    Vote { last_index: u64, last_term: u64 },
    VoteResp { granted: bool },
    /// `seq` is the leader's heartbeat round, echoed back. ReadIndex uses it to
    /// know a majority acknowledged leadership after the read arrived.
    Append { prev_index: u64, prev_term: u64, entries: Vec<Entry>, commit: u64, seq: u64 },
    AppendResp { success: bool, match_index: u64, hint: u64, seq: u64 },
    Snapshot { snapshot: Snapshot, seq: u64 },
    SnapshotResp { index: u64, seq: u64 },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    pub from: NodeId,
    pub to: NodeId,
    pub term: u64,
    pub kind: MsgKind,
}

impl Message {
    pub fn kind_name(&self) -> &'static str {
        match self.kind {
            MsgKind::PreVote { .. } => "PreVote",
            MsgKind::PreVoteResp { .. } => "PreVoteResp",
            MsgKind::Vote { .. } => "Vote",
            MsgKind::VoteResp { .. } => "VoteResp",
            MsgKind::Append { .. } => "Append",
            MsgKind::AppendResp { .. } => "AppendResp",
            MsgKind::Snapshot { .. } => "Snapshot",
            MsgKind::SnapshotResp { .. } => "SnapshotResp",
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut e = Enc::new();
        e.u64(self.from).u64(self.to).u64(self.term);
        match &self.kind {
            MsgKind::PreVote { last_index, last_term } => {
                e.u8(1).u64(*last_index).u64(*last_term);
            }
            MsgKind::PreVoteResp { granted } => {
                e.u8(2).bool(*granted);
            }
            MsgKind::Vote { last_index, last_term } => {
                e.u8(3).u64(*last_index).u64(*last_term);
            }
            MsgKind::VoteResp { granted } => {
                e.u8(4).bool(*granted);
            }
            MsgKind::Append { prev_index, prev_term, entries, commit, seq } => {
                e.u8(5).u64(*prev_index).u64(*prev_term).u64(*commit).u64(*seq);
                e.u32(entries.len() as u32);
                for en in entries {
                    en.encode(&mut e);
                }
            }
            MsgKind::AppendResp { success, match_index, hint, seq } => {
                e.u8(6).bool(*success).u64(*match_index).u64(*hint).u64(*seq);
            }
            MsgKind::Snapshot { snapshot, seq } => {
                e.u8(7).u64(*seq);
                snapshot.encode(&mut e);
            }
            MsgKind::SnapshotResp { index, seq } => {
                e.u8(8).u64(*index).u64(*seq);
            }
        }
        e.finish()
    }

    pub fn decode(b: &[u8]) -> Result<Self, CodecError> {
        let mut d = Dec::new(b);
        let from = d.u64()?;
        let to = d.u64()?;
        let term = d.u64()?;
        let kind = match d.u8()? {
            1 => MsgKind::PreVote { last_index: d.u64()?, last_term: d.u64()? },
            2 => MsgKind::PreVoteResp { granted: d.bool()? },
            3 => MsgKind::Vote { last_index: d.u64()?, last_term: d.u64()? },
            4 => MsgKind::VoteResp { granted: d.bool()? },
            5 => {
                let prev_index = d.u64()?;
                let prev_term = d.u64()?;
                let commit = d.u64()?;
                let seq = d.u64()?;
                let n = d.u32()? as usize;
                let mut entries = Vec::with_capacity(n.min(4096));
                for _ in 0..n {
                    entries.push(Entry::decode(&mut d)?);
                }
                MsgKind::Append { prev_index, prev_term, entries, commit, seq }
            }
            6 => MsgKind::AppendResp {
                success: d.bool()?,
                match_index: d.u64()?,
                hint: d.u64()?,
                seq: d.u64()?,
            },
            7 => {
                let seq = d.u64()?;
                MsgKind::Snapshot { seq, snapshot: Snapshot::decode(&mut d)? }
            }
            8 => MsgKind::SnapshotResp { index: d.u64()?, seq: d.u64()? },
            _ => return Err(CodecError("bad message tag")),
        };
        d.expect_done()?;
        Ok(Message { from, to, term, kind })
    }
}
