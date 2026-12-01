//! A minimal filesystem interface, with a real implementation and a simulated
//! one that models what survives a power cut.
//!
//! The WAL code in `wal.rs` only talks to this trait, so the exact same
//! recovery logic that runs after a real crash runs thousands of times per
//! seed inside the simulator.

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::PathBuf;

use raft::rng::Rng;

pub trait Fs {
    fn read(&mut self, name: &str) -> io::Result<Option<Vec<u8>>>;
    /// Create (or replace) `name` with `data`. Not durable until `sync` + `sync_dir`.
    fn write(&mut self, name: &str, data: &[u8]) -> io::Result<()>;
    fn append(&mut self, name: &str, data: &[u8]) -> io::Result<()>;
    fn truncate(&mut self, name: &str, len: u64) -> io::Result<()>;
    fn sync(&mut self, name: &str) -> io::Result<()>;
    fn rename(&mut self, from: &str, to: &str) -> io::Result<()>;
    fn sync_dir(&mut self) -> io::Result<()>;
}

// ---------------------------------------------------------------- real

pub struct RealFs {
    dir: PathBuf,
    handles: BTreeMap<String, File>,
}

impl RealFs {
    pub fn open(dir: impl Into<PathBuf>) -> io::Result<Self> {
        let dir = dir.into();
        std::fs::create_dir_all(&dir)?;
        Ok(RealFs { dir, handles: BTreeMap::new() })
    }
    fn handle(&mut self, name: &str) -> io::Result<&mut File> {
        if !self.handles.contains_key(name) {
            let f = OpenOptions::new().append(true).create(true).open(self.dir.join(name))?;
            self.handles.insert(name.to_string(), f);
        }
        Ok(self.handles.get_mut(name).unwrap())
    }
}

impl Fs for RealFs {
    fn read(&mut self, name: &str) -> io::Result<Option<Vec<u8>>> {
        match File::open(self.dir.join(name)) {
            Ok(mut f) => {
                let mut v = Vec::new();
                f.read_to_end(&mut v)?;
                Ok(Some(v))
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }
    fn write(&mut self, name: &str, data: &[u8]) -> io::Result<()> {
        self.handles.remove(name);
        let mut f = File::create(self.dir.join(name))?;
        f.write_all(data)?;
        drop(f);
        Ok(())
    }
    fn append(&mut self, name: &str, data: &[u8]) -> io::Result<()> {
        self.handle(name)?.write_all(data)
    }
    fn truncate(&mut self, name: &str, len: u64) -> io::Result<()> {
        self.handles.remove(name);
        let f = OpenOptions::new().write(true).open(self.dir.join(name))?;
        f.set_len(len)?;
        f.sync_all()
    }
    fn sync(&mut self, name: &str) -> io::Result<()> {
        self.handle(name)?.sync_data()
    }
    fn rename(&mut self, from: &str, to: &str) -> io::Result<()> {
        self.handles.remove(from);
        self.handles.remove(to);
        std::fs::rename(self.dir.join(from), self.dir.join(to))
    }
    fn sync_dir(&mut self) -> io::Result<()> {
        File::open(&self.dir)?.sync_all()
    }
}

// ---------------------------------------------------------------- simulated

#[derive(Clone, Debug, Default)]
struct Inode {
    durable: Vec<u8>,
    data: Vec<u8>,
}

/// Models a disk with a volatile page cache:
/// file bytes become durable on `sync`, directory entries (creates, renames)
/// become durable on `sync_dir`. `crash` throws away everything else and may
/// keep a random prefix of the unsynced tail of each file (a torn write).
#[derive(Clone, Debug, Default)]
pub struct SimFs {
    inodes: BTreeMap<u64, Inode>,
    names: BTreeMap<String, u64>,
    durable_names: BTreeMap<String, u64>,
    next_inode: u64,
    /// Fault mode: fsync returns success without making anything durable.
    pub lying_fsync: bool,
    pub syncs: u64,
    /// Power is cut during the k-th mutating call from now (1 = the next one).
    fail_after: Option<u64>,
    powered_off: bool,
}

impl SimFs {
    pub fn new() -> Self {
        SimFs::default()
    }

    pub fn with_lying_fsync(lying: bool) -> Self {
        SimFs { lying_fsync: lying, ..SimFs::default() }
    }

    fn inode(&mut self, name: &str) -> io::Result<&mut Inode> {
        let id = *self.names.get(name).ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, name.to_string()))?;
        Ok(self.inodes.get_mut(&id).unwrap())
    }

    /// Arm a power cut inside the next few filesystem calls, so crashes can
    /// land between write and fsync, or between two renames.
    pub fn arm_power_cut(&mut self, after_ops: u64) {
        self.fail_after = Some(after_ops.max(1));
    }

    pub fn powered_off(&self) -> bool {
        self.powered_off
    }

    /// Called at the start of each mutating op. Err means the power is gone.
    fn power(&mut self) -> io::Result<()> {
        if self.powered_off {
            return Err(io::Error::other("simulated power loss"));
        }
        if let Some(k) = self.fail_after.as_mut() {
            *k -= 1;
            if *k == 0 {
                self.fail_after = None;
                self.powered_off = true;
                return Err(io::Error::other("simulated power loss"));
            }
        }
        Ok(())
    }

    /// Power loss. Returns how many bytes were lost across all files.
    pub fn crash(&mut self, rng: &mut Rng) -> u64 {
        self.powered_off = false;
        self.fail_after = None;
        self.names = self.durable_names.clone();
        let live: Vec<u64> = self.names.values().copied().collect();
        self.inodes.retain(|id, _| live.contains(id));
        let mut lost = 0;
        for ino in self.inodes.values_mut() {
            let pending = ino.data.len().saturating_sub(ino.durable.len());
            let keep = if pending > 0 && rng.chance(0.5) { rng.range(0, pending as u64 + 1) as usize } else { 0 };
            let mut d = ino.durable.clone();
            d.extend_from_slice(&ino.data[ino.durable.len()..ino.durable.len() + keep]);
            lost += (pending - keep) as u64;
            ino.data = d.clone();
            ino.durable = d;
        }
        lost
    }

    /// Flip one byte of a durable file (for corruption tests).
    pub fn corrupt(&mut self, name: &str, offset: usize) {
        if let Ok(ino) = self.inode(name) {
            if offset < ino.data.len() {
                ino.data[offset] ^= 0xFF;
                if offset < ino.durable.len() {
                    ino.durable[offset] ^= 0xFF;
                }
            }
        }
    }
}

impl Fs for SimFs {
    fn read(&mut self, name: &str) -> io::Result<Option<Vec<u8>>> {
        Ok(self.names.get(name).map(|id| self.inodes[id].data.clone()))
    }
    fn write(&mut self, name: &str, data: &[u8]) -> io::Result<()> {
        self.power()?;
        self.next_inode += 1;
        let id = self.next_inode;
        self.inodes.insert(id, Inode { durable: vec![], data: data.to_vec() });
        self.names.insert(name.to_string(), id);
        Ok(())
    }
    fn append(&mut self, name: &str, data: &[u8]) -> io::Result<()> {
        if self.powered_off {
            return Err(io::Error::other("simulated power loss"));
        }
        // The bytes reach the page cache even if power dies right after;
        // crash() then keeps a random prefix of them (a torn write).
        self.inode(name)?.data.extend_from_slice(data);
        self.power()
    }
    fn truncate(&mut self, name: &str, len: u64) -> io::Result<()> {
        self.power()?;
        let ino = self.inode(name)?;
        ino.data.truncate(len as usize);
        ino.durable.truncate(len as usize);
        Ok(())
    }
    fn sync(&mut self, name: &str) -> io::Result<()> {
        self.power()?;
        self.syncs += 1;
        if self.lying_fsync {
            return Ok(());
        }
        let ino = self.inode(name)?;
        ino.durable = ino.data.clone();
        Ok(())
    }
    fn rename(&mut self, from: &str, to: &str) -> io::Result<()> {
        self.power()?;
        let id = self.names.remove(from).ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, from.to_string()))?;
        self.names.insert(to.to_string(), id);
        Ok(())
    }
    fn sync_dir(&mut self) -> io::Result<()> {
        self.power()?;
        if !self.lying_fsync {
            self.durable_names = self.names.clone();
        }
        let (a, b) = (&self.names, &self.durable_names);
        self.inodes.retain(|id, _| a.values().any(|x| x == id) || b.values().any(|x| x == id));
        Ok(())
    }
}
