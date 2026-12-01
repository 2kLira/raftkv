//! Review M1: a single flipped bit in the *length* field of a WAL record in the
//! middle of the file is treated as a "torn tail": recovery truncates the WAL
//! there and silently throws away every fsynced record after it. The design
//! rule (wal.rs header, DECISIONES §7) says mid-file corruption must refuse to
//! start. The node then rejoins with a shorter log and can help elect a leader
//! that overwrites an entry the cluster already committed and acknowledged.

use host::HostBugs;
use raft::{Bugs, EntryData, HardState, LogOp, Entry};
use sim::manual::Cluster;
use storage::{Fs, SimFs, Storage, StorageError};

/// (offset of frame, entry index) for each entry record in a WAL image.
fn entry_frames(wal: &[u8]) -> Vec<(usize, u64)> {
    let mut out = vec![];
    let mut pos = 0;
    // Record header (after the M1 fix): [len u32][crc(len) u32][crc(payload) u32].
    while pos + 12 <= wal.len() {
        let len = u32::from_le_bytes(wal[pos..pos + 4].try_into().unwrap()) as usize;
        let p = &wal[pos + 12..pos + 12 + len];
        if p[0] == 3 {
            let index = u64::from_le_bytes(p[9..17].try_into().unwrap());
            out.push((pos, index));
        }
        pos += 12 + len;
    }
    out
}

fn e(index: u64, term: u64) -> Entry {
    Entry { term, index, data: EntryData::Command(vec![index as u8; 32]) }
}

#[test]
fn storage_mid_file_length_corruption_must_refuse_to_start() {
    let (mut s, _) = Storage::open(SimFs::new()).unwrap();
    s.save(Some(HardState { term: 1, vote: Some(1) }), &[LogOp::Append(vec![e(1, 1)])]).unwrap();
    s.save(None, &[LogOp::Append(vec![e(2, 1)])]).unwrap();
    s.save(None, &[LogOp::Append(vec![e(3, 1)])]).unwrap();
    let wal = s.fs.read("wal").unwrap().unwrap();
    let frames = entry_frames(&wal);
    let (off, idx) = frames[1];
    assert_eq!(idx, 2);
    // Flip the most significant byte of entry 2's length field. Entries 2 and 3
    // were fsynced long ago and there are many bytes after this record.
    s.fs.corrupt("wal", off + 3);
    match Storage::open(s.fs) {
        Err(StorageError::Corrupt { .. }) => {}
        Err(other) => panic!("unexpected error {other}"),
        Ok((st, rec)) => {
            let after = st.fs.clone().read("wal").unwrap().unwrap().len();
            panic!(
                "recovery accepted a WAL with mid-file corruption: truncated_tail_at={:?}, \
                 entries recovered={:?} (fsynced entries 2 and 3 silently dropped), wal is now {} bytes (was {})",
                rec.truncated_tail_at,
                rec.entries.iter().map(|e| e.index).collect::<Vec<_>>(),
                after,
                wal.len()
            );
        }
    }
}

#[test]
fn length_bit_flip_refuses_to_start_instead_of_losing_a_write() {
    let mut c = Cluster::new(3, Bugs::default(), HostBugs::default(), 64);
    c.elect(1, &[2, 3]);
    c.deliver_all(|_| true);
    // A is replicated to n2 only and commits with {n1, n2}. n1 applies it, so a
    // client would get AppendOk.
    c.propose(1, 77, 1, 100);
    c.deliver_all(|m| (m.from == 1 && m.to == 2) || (m.from == 2 && m.to == 1));
    c.net.clear();
    let a_index = c.node(1).raft.commit();
    assert_eq!(c.node(1).kv.read(1), vec![100], "A committed and applied on the leader");
    eprintln!("A committed at index {a_index}\n{}", c.dump());

    // One flipped bit in n2's WAL (the length field of the record holding A),
    // then a power cut. Nothing unsynced exists: the crash itself loses nothing.
    {
        let fs = &mut c.nodes[1].as_mut().unwrap().storage.fs;
        let wal = fs.read("wal").unwrap().unwrap();
        let (off, _) = *entry_frames(&wal).iter().find(|(_, i)| *i == a_index).unwrap();
        fs.corrupt("wal", off + 3);
    }
    // Before the fix n2 came back with a shorter log, helped n3 win, and A was
    // overwritten. Now n2 must refuse to start: the cluster loses availability
    // (n3 alone is not a majority) instead of losing a committed write.
    match c.try_crash_restart(2, 1) {
        Err(StorageError::Corrupt { file: "wal", .. }) => {}
        Err(e) => panic!("unexpected error: {e}"),
        Ok(()) => panic!("n2 restarted from a corrupted WAL:\n{}", c.dump()),
    }
    assert!(c.violations.is_empty(), "{:?}", c.violations);
    assert_eq!(c.node(1).kv.read(1), vec![100]);
}
