//! Write-ahead log + snapshot file.
//!
//! On disk:
//!   `wal`  : sequence of records  [len: u32][crc32(len): u32][crc32(payload): u32][payload]
//!   `snap` : one record with the latest snapshot
//!
//! Recovery rules (from the SRE review, see docs/DECISIONES.md §7):
//!   * a header cut short, or a valid header whose payload runs past
//!     end-of-file, is a torn write from a crash: truncate, log the offset;
//!   * a zero-filled tail (filesystems may extend a file before the data
//!     lands) is also torn;
//!   * anything else that fails a checksum is corruption: refuse to start and
//!     say which file and offset. The length has its own CRC precisely so a
//!     flipped bit in it can't masquerade as a torn tail and silently discard
//!     fsynced records after it (found by the milestone-1 review).
//!   * snapshot and log rewrites go through tmp file + fsync + rename + fsync(dir).
//!   * the rewritten log starts with a marker naming the snapshot it follows;
//!     entries after a snapshot are only trusted if anchored to it.

use std::fmt;
use std::io;

use raft::codec::{crc32, Dec, Enc};
use raft::{Entry, HardState, LogOp, Snapshot};

use crate::fs::Fs;

const WAL: &str = "wal";
const WAL_TMP: &str = "wal.tmp";
const SNAP: &str = "snap";
const SNAP_TMP: &str = "snap.tmp";

const REC_HARDSTATE: u8 = 1;
const REC_TRUNCATE: u8 = 2;
const REC_ENTRY: u8 = 3;
const REC_SNAP_MARK: u8 = 4;

const HEADER: usize = 12;
/// No legitimate record is anywhere near this; a bigger length is corruption.
pub const MAX_RECORD: usize = 256 << 20;

#[derive(Debug)]
pub enum StorageError {
    Corrupt { file: &'static str, offset: u64, reason: String },
    Io(io::Error),
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StorageError::Corrupt { file, offset, reason } => {
                write!(f, "refusing to start: {file} is corrupt at byte offset {offset}: {reason}")
            }
            StorageError::Io(e) => write!(f, "io error: {e}"),
        }
    }
}
impl std::error::Error for StorageError {}
impl From<io::Error> for StorageError {
    fn from(e: io::Error) -> Self {
        StorageError::Io(e)
    }
}

#[derive(Debug, Default)]
pub struct Recovered {
    pub hard_state: HardState,
    pub snapshot: Option<Snapshot>,
    pub entries: Vec<Entry>,
    /// Some(offset) if a torn tail was found and cut off at that offset.
    pub truncated_tail_at: Option<u64>,
}

#[derive(Debug, Default, Clone)]
pub struct StorageStats {
    pub fsyncs: u64,
    pub bytes_appended: u64,
    pub rewrites: u64,
}

pub struct Storage<F: Fs> {
    pub fs: F,
    pub stats: StorageStats,
}

pub fn frame(payload: &[u8], out: &mut Vec<u8>) {
    let len = (payload.len() as u32).to_le_bytes();
    out.extend_from_slice(&len);
    out.extend_from_slice(&crc32(&len).to_le_bytes());
    out.extend_from_slice(&crc32(payload).to_le_bytes());
    out.extend_from_slice(payload);
}

fn hs_record(hs: &HardState) -> Vec<u8> {
    let mut e = Enc::new();
    e.u8(REC_HARDSTATE);
    hs.encode(&mut e);
    e.finish()
}

fn entry_record(en: &Entry) -> Vec<u8> {
    let mut e = Enc::new();
    e.u8(REC_ENTRY);
    en.encode(&mut e);
    e.finish()
}

enum Parsed {
    Records(Vec<Vec<u8>>, Option<u64>),
}

fn parse_records(file: &'static str, b: &[u8]) -> Result<Parsed, StorageError> {
    let mut pos = 0usize;
    let mut recs = vec![];
    let corrupt = |pos: usize, reason: String| StorageError::Corrupt { file, offset: pos as u64, reason };
    while pos < b.len() {
        let rem = b.len() - pos;
        if b[pos..].iter().all(|&x| x == 0) {
            return Ok(Parsed::Records(recs, Some(pos as u64)));
        }
        if rem < HEADER {
            return Ok(Parsed::Records(recs, Some(pos as u64)));
        }
        let len_bytes: [u8; 4] = b[pos..pos + 4].try_into().unwrap();
        let len_crc = u32::from_le_bytes(b[pos + 4..pos + 8].try_into().unwrap());
        let crc = u32::from_le_bytes(b[pos + 8..pos + 12].try_into().unwrap());
        if crc32(&len_bytes) != len_crc {
            return Err(corrupt(pos, format!("record header checksum mismatch ({} bytes follow)", rem - HEADER)));
        }
        let len = u32::from_le_bytes(len_bytes) as usize;
        if len > MAX_RECORD {
            return Err(corrupt(pos, format!("record length {len} exceeds limit")));
        }
        if len > rem - HEADER {
            // Valid header, payload cut short: the last write was torn.
            return Ok(Parsed::Records(recs, Some(pos as u64)));
        }
        let payload = &b[pos + HEADER..pos + HEADER + len];
        if crc32(payload) != crc {
            return Err(corrupt(pos, format!("payload checksum mismatch in record of {len} bytes")));
        }
        recs.push(payload.to_vec());
        pos += HEADER + len;
    }
    Ok(Parsed::Records(recs, None))
}

impl<F: Fs> Storage<F> {
    /// Open (or initialise) storage and replay it.
    pub fn open(mut fs: F) -> Result<(Self, Recovered), StorageError> {
        let mut rec = Recovered::default();

        if let Some(b) = fs.read(SNAP)? {
            let Parsed::Records(r, torn) = parse_records(SNAP, &b)?;
            if torn.is_some() || r.len() != 1 {
                // snap is only ever renamed into place after fsync; a bad one is real damage.
                return Err(StorageError::Corrupt { file: SNAP, offset: 0, reason: "snapshot record damaged".into() });
            }
            let snap = Snapshot::decode(&mut Dec::new(&r[0]))
                .map_err(|e| StorageError::Corrupt { file: SNAP, offset: 8, reason: e.to_string() })?;
            rec.snapshot = Some(snap);
        }

        let Some(b) = fs.read(WAL)? else {
            fs.write(WAL, &[])?;
            fs.sync(WAL)?;
            fs.sync_dir()?;
            return Ok((Storage { fs, stats: StorageStats::default() }, rec));
        };

        let Parsed::Records(records, torn) = parse_records(WAL, &b)?;
        if let Some(off) = torn {
            fs.truncate(WAL, off)?;
            fs.sync(WAL)?;
            rec.truncated_tail_at = Some(off);
        }

        let mut offset = 0u64;
        let mut marks: Vec<(u64, u64)> = vec![];
        for r in records {
            let bad = |reason: String| StorageError::Corrupt { file: WAL, offset, reason };
            let mut d = Dec::new(&r);
            match d.u8().map_err(|e| bad(e.to_string()))? {
                REC_HARDSTATE => rec.hard_state = HardState::decode(&mut d).map_err(|e| bad(e.to_string()))?,
                REC_TRUNCATE => {
                    let from = d.u64().map_err(|e| bad(e.to_string()))?;
                    rec.entries.retain(|e| e.index < from);
                }
                REC_ENTRY => {
                    let e = Entry::decode(&mut d).map_err(|e| bad(e.to_string()))?;
                    rec.entries.retain(|x| x.index < e.index);
                    if let Some(last) = rec.entries.last() {
                        if last.index + 1 != e.index {
                            return Err(bad(format!("gap in log: {} then {}", last.index, e.index)));
                        }
                    }
                    rec.entries.push(e);
                }
                REC_SNAP_MARK => {
                    let i = d.u64().map_err(|e| bad(e.to_string()))?;
                    let t = d.u64().map_err(|e| bad(e.to_string()))?;
                    marks.push((i, t));
                }
                t => return Err(bad(format!("unknown record type {t}"))),
            }
            offset += (HEADER + r.len()) as u64;
        }

        if let Some(s) = &rec.snapshot {
            let (si, st) = (s.meta.index, s.meta.term);
            // Entries after the snapshot are only trusted if this log is
            // anchored to it: it holds (si, st) itself, or it is the log that
            // install() wrote for exactly this snapshot. A crash between the
            // two renames of install() leaves the old log, which may hold a
            // conflicting suffix; that suffix must not come back.
            let anchored = marks.contains(&(si, st)) || rec.entries.iter().any(|e| e.index == si && e.term == st);
            if anchored {
                rec.entries.retain(|e| e.index > si);
            } else {
                rec.entries.clear();
                // Rewrite the log anchored to the snapshot before anything is
                // appended to it. Otherwise new entries (si+1..) land after the
                // stale ones in the old file and the next recovery sees a gap
                // (found by the simulator's mid-write power cuts, seed 50057 at the time).
                let mut w = Vec::new();
                let mut m = Enc::new();
                m.u8(REC_SNAP_MARK).u64(si).u64(st);
                frame(&m.finish(), &mut w);
                frame(&hs_record(&rec.hard_state), &mut w);
                fs.write(WAL_TMP, &w)?;
                fs.sync(WAL_TMP)?;
                fs.rename(WAL_TMP, WAL)?;
                fs.sync_dir()?;
            }
            if let Some(first) = rec.entries.first() {
                if first.index != si + 1 {
                    return Err(StorageError::Corrupt {
                        file: WAL,
                        offset: 0,
                        reason: format!("log starts at {} but snapshot ends at {}", first.index, si),
                    });
                }
            }
        }
        Ok((Storage { fs, stats: StorageStats::default() }, rec))
    }

    /// Append hard state changes and log operations, then fsync once.
    pub fn save(&mut self, hs: Option<HardState>, ops: &[LogOp]) -> Result<(), StorageError> {
        if hs.is_none() && ops.is_empty() {
            return Ok(());
        }
        let mut buf = Vec::new();
        // Hard state first: if a crash tears this batch, the term survives
        // before any entry of that term can (currentTerm >= lastLogTerm).
        if let Some(hs) = hs {
            frame(&hs_record(&hs), &mut buf);
        }
        for op in ops {
            match op {
                LogOp::Truncate(from) => {
                    let mut e = Enc::new();
                    e.u8(REC_TRUNCATE).u64(*from);
                    frame(&e.finish(), &mut buf);
                }
                LogOp::Append(entries) => {
                    for en in entries {
                        frame(&entry_record(en), &mut buf);
                    }
                }
            }
        }
        self.fs.append(WAL, &buf)?;
        self.fs.sync(WAL)?;
        self.stats.fsyncs += 1;
        self.stats.bytes_appended += buf.len() as u64;
        Ok(())
    }

    /// Install a snapshot and replace the log with `entries` (those after it).
    /// Crash-safe at every step: snap is swapped first, and an old WAL that
    /// still holds entries covered by the snapshot is harmless on replay.
    pub fn install(&mut self, snap: &Snapshot, hs: HardState, entries: &[Entry]) -> Result<(), StorageError> {
        let mut s = Enc::new();
        snap.encode(&mut s);
        let mut buf = Vec::new();
        frame(&s.finish(), &mut buf);
        self.fs.write(SNAP_TMP, &buf)?;
        self.fs.sync(SNAP_TMP)?;
        self.fs.rename(SNAP_TMP, SNAP)?;
        self.fs.sync_dir()?;

        let mut w = Vec::new();
        let mut m = Enc::new();
        m.u8(REC_SNAP_MARK).u64(snap.meta.index).u64(snap.meta.term);
        frame(&m.finish(), &mut w);
        frame(&hs_record(&hs), &mut w);
        for en in entries {
            frame(&entry_record(en), &mut w);
        }
        self.fs.write(WAL_TMP, &w)?;
        self.fs.sync(WAL_TMP)?;
        self.fs.rename(WAL_TMP, WAL)?;
        self.fs.sync_dir()?;
        self.stats.fsyncs += 4;
        self.stats.rewrites += 1;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::SimFs;
    use raft::rng::Rng;
    use raft::{EntryData, SnapshotMeta};

    fn e(index: u64, term: u64) -> Entry {
        Entry { term, index, data: EntryData::Command(vec![index as u8; 10]) }
    }

    #[test]
    fn replay_after_clean_shutdown() {
        let (mut s, _) = Storage::open(SimFs::new()).unwrap();
        s.save(Some(HardState { term: 3, vote: Some(2) }), &[LogOp::Append(vec![e(1, 1), e(2, 1), e(3, 2)])]).unwrap();
        s.save(None, &[LogOp::Truncate(3), LogOp::Append(vec![e(3, 3)])]).unwrap();
        let (_, r) = Storage::open(s.fs).unwrap();
        assert_eq!(r.hard_state, HardState { term: 3, vote: Some(2) });
        assert_eq!(r.entries, vec![e(1, 1), e(2, 1), e(3, 3)]);
    }

    #[test]
    fn torn_tail_is_truncated_never_more() {
        // Every crash point keeps a prefix of what was synced, nothing else.
        for seed in 0..300 {
            let mut rng = Rng::new(seed);
            let (mut s, _) = Storage::open(SimFs::new()).unwrap();
            s.save(None, &[LogOp::Append(vec![e(1, 1), e(2, 1)])]).unwrap();
            // Unsynced append: emulate by appending without sync.
            let mut buf = Vec::new();
            frame(&entry_record(&e(3, 1)), &mut buf);
            s.fs.append(WAL, &buf).unwrap();
            s.fs.crash(&mut rng);
            let (_, r) = Storage::open(s.fs).unwrap();
            assert!(r.entries.len() == 2 || r.entries.len() == 3, "seed {seed}");
            assert_eq!(&r.entries[..2], &[e(1, 1), e(2, 1)]);
        }
    }

    #[test]
    fn mid_file_corruption_refuses_to_start() {
        let (mut s, _) = Storage::open(SimFs::new()).unwrap();
        s.save(None, &[LogOp::Append(vec![e(1, 1), e(2, 1), e(3, 1)])]).unwrap();
        s.fs.corrupt(WAL, 12);
        match Storage::open(s.fs) {
            Err(StorageError::Corrupt { file: "wal", .. }) => {}
            Err(e) => panic!("wrong error {e}"),
            Ok(_) => panic!("must refuse"),
        }
    }

    #[test]
    fn install_survives_crash_at_any_point() {
        let snap = Snapshot { meta: SnapshotMeta { index: 2, term: 1, voters: vec![1, 2, 3] }, data: vec![7; 5] };
        for seed in 0..100 {
            let mut rng = Rng::new(seed);
            let (mut s, _) = Storage::open(SimFs::new()).unwrap();
            s.save(Some(HardState { term: 1, vote: None }), &[LogOp::Append(vec![e(1, 1), e(2, 1), e(3, 1)])]).unwrap();
            let mut fs2 = s.fs.clone();
            s.install(&snap, HardState { term: 1, vote: None }, &[e(3, 1)]).unwrap();
            // crash before and after the install, both must replay to the same log suffix
            fs2.crash(&mut rng);
            let (_, r1) = Storage::open(fs2).unwrap();
            assert_eq!(r1.entries.last(), Some(&e(3, 1)));
            s.fs.crash(&mut rng);
            let (_, r2) = Storage::open(s.fs).unwrap();
            assert_eq!(r2.snapshot.as_ref(), Some(&snap));
            assert_eq!(r2.entries, vec![e(3, 1)]);
        }
    }

    #[test]
    fn any_single_byte_flip_in_synced_records_is_refused_or_harmless() {
        // Flip every byte of a 3-record WAL in turn: recovery must either
        // refuse to start or return all three entries. Never fewer.
        let (mut s, _) = Storage::open(SimFs::new()).unwrap();
        s.save(None, &[LogOp::Append(vec![e(1, 1), e(2, 1), e(3, 1)])]).unwrap();
        let len = s.fs.clone().read(WAL).unwrap().unwrap().len();
        for off in 0..len {
            let mut fs = s.fs.clone();
            fs.corrupt(WAL, off);
            match Storage::open(fs) {
                Err(StorageError::Corrupt { .. }) => {}
                Err(e) => panic!("offset {off}: unexpected {e}"),
                Ok((_, r)) => assert_eq!(r.entries.len(), 3, "offset {off}: silently dropped synced entries"),
            }
        }
    }

    #[test]
    fn zero_filled_tail_is_torn_not_corrupt() {
        let (mut s, _) = Storage::open(SimFs::new()).unwrap();
        s.save(None, &[LogOp::Append(vec![e(1, 1)])]).unwrap();
        s.fs.append(WAL, &[0u8; 40]).unwrap();
        s.fs.sync(WAL).unwrap();
        let (_, r) = Storage::open(s.fs).unwrap();
        assert_eq!(r.entries, vec![e(1, 1)]);
        assert!(r.truncated_tail_at.is_some());
    }

    #[test]
    fn appends_after_discarding_an_unanchored_log_replay_cleanly() {
        // Regression for sim seed 50057: snapshot durable, WAL rewrite lost.
        let (mut s, _) = Storage::open(SimFs::new()).unwrap();
        s.save(Some(HardState { term: 2, vote: None }), &[LogOp::Append(vec![e(1, 1), e(2, 1)])]).unwrap();
        let snap = Snapshot { meta: SnapshotMeta { index: 5, term: 2, voters: vec![1, 2, 3] }, data: vec![] };
        let mut b = Vec::new();
        let mut enc = Enc::new();
        snap.encode(&mut enc);
        frame(&enc.finish(), &mut b);
        s.fs.write(SNAP, &b).unwrap();
        s.fs.sync(SNAP).unwrap();
        s.fs.sync_dir().unwrap();
        let (mut s2, r) = Storage::open(s.fs).unwrap();
        assert!(r.entries.is_empty());
        s2.save(None, &[LogOp::Append(vec![e(6, 2), e(7, 2)])]).unwrap();
        let (_, r2) = Storage::open(s2.fs).unwrap();
        assert_eq!(r2.entries, vec![e(6, 2), e(7, 2)]);
    }
}
