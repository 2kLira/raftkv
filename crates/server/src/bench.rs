//! Benchmarks and real-process chaos against `raftkv` processes on localhost.
//!
//!   raftkv-bench perf  --nodes 3 --seconds 10 --clients 16 --out results/perf_3.json
//!   raftkv-bench chaos --nodes 3 --seconds 30 --clients 6  --out results/chaos_3.json
//!
//! `perf` reports throughput and latency percentiles, plus the context needed
//! to read them honestly: raw fsync latency of this disk, core count, and how
//! many leader changes happened during the run.
//! `chaos` kills (-9) and pauses (SIGSTOP) real processes under load, records
//! every operation, and runs the same linearizability checker as the simulator.

use std::fs;
use std::io::{BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::os::unix::process::CommandExt;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use checker::{Op, OpKind};
use host::{ClientOp, ClientReq, ClientResp};
use raft::rng::Rng;

fn arg<T: std::str::FromStr>(name: &str, default: T) -> T {
    let a: Vec<String> = std::env::args().collect();
    a.iter().position(|x| x == name).and_then(|i| a.get(i + 1)).and_then(|v| v.parse().ok()).unwrap_or(default)
}

// ------------------------------------------------------------ cluster

struct Cluster {
    bug: String,
    /// Real network partitions with iptables (root only): each node runs as
    /// its own uid so its outgoing peer traffic can be matched and dropped
    /// while clients can still reach it.
    netfault: bool,
    peer_ports: Vec<u16>,
    dir: PathBuf,
    bin: PathBuf,
    peers: String,
    client_addrs: Vec<String>,
    http_addrs: Vec<String>,
    children: Vec<Option<Child>>,
}

impl Cluster {
    fn start(n: usize) -> Self {
        let base = 20_000 + (std::process::id() as u16 % 200) * 50;
        let dir = std::env::temp_dir().join(format!("raftkv-bench-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let bin = std::env::current_exe().unwrap().with_file_name("raftkv");
        let peers: Vec<String> = (1..=n).map(|i| format!("{i}=127.0.0.1:{}", base + i as u16)).collect();
        let netfault = std::env::args().any(|a| a == "--partitions");
        if netfault {
            iptables(&["-N", "RAFTKV"]);
            iptables(&["-F", "RAFTKV"]);
            iptables(&["-D", "OUTPUT", "-j", "RAFTKV"]);
            assert!(iptables(&["-I", "OUTPUT", "-j", "RAFTKV"]), "--partitions needs root and iptables");
        }
        let mut c = Cluster {
            bug: arg("--bug", String::new()),
            netfault,
            peer_ports: (1..=n).map(|i| base + i as u16).collect(),
            dir,
            bin,
            peers: peers.join(","),
            client_addrs: (1..=n).map(|i| format!("127.0.0.1:{}", base + 10 + i as u16)).collect(),
            http_addrs: (1..=n).map(|i| format!("127.0.0.1:{}", base + 20 + i as u16)).collect(),
            children: (0..n).map(|_| None).collect(),
        };
        for i in 0..n {
            c.spawn(i);
        }
        c
    }

    fn spawn(&mut self, i: usize) {
        let log = fs::OpenOptions::new().create(true).append(true).open(self.dir.join(format!("n{}.log", i + 1))).unwrap();
        let mut cmd = Command::new(&self.bin);
        cmd.args(["--parent-pid", &std::process::id().to_string()]);
        if self.netfault {
            let uid = 41_000 + i as u32;
            let d = self.dir.join(format!("n{}", i + 1));
            fs::create_dir_all(&d).unwrap();
            std::os::unix::fs::chown(&d, Some(uid), Some(uid)).unwrap();
            for f in fs::read_dir(&d).unwrap().flatten() {
                std::os::unix::fs::chown(f.path(), Some(uid), Some(uid)).unwrap();
            }
            cmd.uid(uid).gid(uid);
        }
        if !self.bug.is_empty() {
            cmd.args(["--bug", &self.bug]);
        }
        let child = cmd
            .args(["--id", &(i + 1).to_string()])
            .args(["--data", self.dir.join(format!("n{}", i + 1)).to_str().unwrap()])
            .args(["--peers", &self.peers])
            .args(["--client", &self.client_addrs[i]])
            .args(["--http", &self.http_addrs[i]])
            .stdout(Stdio::null())
            .stderr(log)
            .spawn()
            .expect("spawn raftkv (build it first: cargo build --release)");
        self.children[i] = Some(child);
    }

    fn kill9(&mut self, i: usize) {
        if let Some(mut c) = self.children[i].take() {
            let _ = c.kill(); // SIGKILL
            let _ = c.wait();
        }
    }

    /// Cut node i off from its peers (both directions). Clients can still reach it.
    fn isolate(&self, i: usize) {
        let mine = self.peer_ports[i].to_string();
        let others: Vec<String> = self.peer_ports.iter().filter(|p| **p != self.peer_ports[i]).map(|p| p.to_string()).collect();
        let uid = (41_000 + i as u32).to_string();
        iptables(&["-A", "RAFTKV", "-p", "tcp", "--dport", &mine, "-j", "DROP"]);
        iptables(&["-A", "RAFTKV", "-m", "owner", "--uid-owner", &uid, "-p", "tcp", "-m", "multiport", "--dports", &others.join(","), "-j", "DROP"]);
    }

    fn heal(&self) {
        iptables(&["-F", "RAFTKV"]);
    }

    fn leader(&self) -> Option<usize> {
        (0..self.children.len()).find(|&i| self.http(i, "/status").map_or(false, |s| s.contains("\"role\": \"leader\"")))
    }

    fn signal(&self, i: usize, sig: &str) {
        if let Some(c) = &self.children[i] {
            let _ = Command::new("kill").args([sig, &c.id().to_string()]).status();
        }
    }

    fn http(&self, i: usize, path: &str) -> Option<String> {
        let mut s = TcpStream::connect_timeout(&self.http_addrs[i].parse().ok()?, Duration::from_millis(300)).ok()?;
        s.set_read_timeout(Some(Duration::from_millis(1000))).ok()?;
        write!(s, "GET {path} HTTP/1.1\r\nHost: x\r\n\r\n").ok()?;
        let mut body = String::new();
        s.read_to_string(&mut body).ok()?;
        body.split_once("\r\n\r\n").map(|(_, b)| b.to_string())
    }

    fn metric_sum(&self, name: &str) -> f64 {
        (0..self.children.len())
            .filter_map(|i| self.http(i, "/metrics"))
            .flat_map(|t| {
                t.lines()
                    .filter(|l| l.starts_with(&format!("raftkv_{name}{{")))
                    .filter_map(|l| l.rsplit(' ').next().and_then(|v| v.parse::<f64>().ok()))
                    .collect::<Vec<_>>()
            })
            .sum()
    }

    fn wait_for_leader(&self, timeout: Duration) -> bool {
        let t0 = Instant::now();
        while t0.elapsed() < timeout {
            for i in 0..self.children.len() {
                if let Some(s) = self.http(i, "/status") {
                    if s.contains("\"role\": \"leader\"") {
                        return true;
                    }
                }
            }
            thread::sleep(Duration::from_millis(50));
        }
        false
    }
}

fn iptables(args: &[&str]) -> bool {
    Command::new("iptables").args(args).stderr(Stdio::null()).status().map_or(false, |s| s.success())
}

impl Drop for Cluster {
    fn drop(&mut self) {
        if self.netfault {
            iptables(&["-F", "RAFTKV"]);
            iptables(&["-D", "OUTPUT", "-j", "RAFTKV"]);
            iptables(&["-X", "RAFTKV"]);
        }
        for i in 0..self.children.len() {
            self.signal(i, "-CONT");
            self.kill9(i);
        }
        if std::env::var("RAFTKV_KEEP").is_err() {
            let _ = fs::remove_dir_all(&self.dir);
        }
    }
}

// ------------------------------------------------------------ client

struct Client {
    addrs: Vec<String>,
    target: usize,
    conn: Option<(TcpStream, BufReader<TcpStream>)>,
    rng: Rng,
}

impl Client {
    fn new(addrs: Vec<String>, seed: u64) -> Self {
        Client { addrs, target: 0, conn: None, rng: Rng::new(seed) }
    }

    fn try_once(&mut self, req: &ClientReq) -> Option<ClientResp> {
        if self.conn.is_none() {
            let s = TcpStream::connect_timeout(&self.addrs[self.target].parse().unwrap(), Duration::from_millis(200)).ok()?;
            s.set_nodelay(true).ok();
            s.set_read_timeout(Some(Duration::from_millis(500))).ok();
            let r = BufReader::new(s.try_clone().ok()?);
            self.conn = Some((s, r));
        }
        let (s, r) = self.conn.as_mut().unwrap();
        let b = req.encode();
        let mut f = (b.len() as u32).to_le_bytes().to_vec();
        f.extend_from_slice(&b);
        if s.write_all(&f).is_err() {
            self.conn = None;
            return None;
        }
        // Replies carry the request's seq; skip any late reply to an older request.
        loop {
            let mut len = [0u8; 4];
            if r.read_exact(&mut len).is_err() {
                self.conn = None;
                return None;
            }
            let mut buf = vec![0u8; u32::from_le_bytes(len) as usize];
            if r.read_exact(&mut buf).is_err() || buf.len() < 8 {
                self.conn = None;
                return None;
            }
            if u64::from_le_bytes(buf[..8].try_into().unwrap()) == req.seq {
                return ClientResp::decode(&buf[8..]).ok();
            }
        }
    }

    /// Pinned: talk only to `target`, never follow leader hints (Jepsen-style
    /// per-node clients). Used for readers so a stale leader gets asked.
    fn call_pinned(&mut self, req: &ClientReq, deadline: Instant) -> Option<ClientResp> {
        while Instant::now() < deadline {
            match self.try_once(req) {
                Some(r @ (ClientResp::AppendOk | ClientResp::ReadOk(_))) => return Some(r),
                _ => thread::sleep(Duration::from_millis(15)),
            }
        }
        None
    }

    /// Retry the same (client, seq) until a definitive answer or the deadline.
    /// None means the outcome is unknown (indeterminate).
    fn call(&mut self, req: &ClientReq, deadline: Instant) -> Option<ClientResp> {
        while Instant::now() < deadline {
            match self.try_once(req) {
                Some(r @ (ClientResp::AppendOk | ClientResp::ReadOk(_))) => return Some(r),
                Some(ClientResp::NotLeader(Some(h))) if (h as usize) <= self.addrs.len() => {
                    self.target = h as usize - 1;
                    self.conn = None;
                }
                Some(ClientResp::NotLeader(_)) | None => {
                    self.target = self.rng.range(0, self.addrs.len() as u64) as usize;
                    self.conn = None;
                    thread::sleep(Duration::from_millis(10));
                }
                Some(ClientResp::Retry) => thread::sleep(Duration::from_millis(5)),
            }
        }
        None
    }
}

fn pct(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let i = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[i]
}

fn disk_fsync_baseline(dir: &Path) -> (f64, f64) {
    let p = dir.join("fsync-probe");
    let mut f = fs::File::create(&p).unwrap();
    let mut lat = vec![];
    for _ in 0..200 {
        f.write_all(&[7u8; 256]).unwrap();
        let t = Instant::now();
        f.sync_data().unwrap();
        lat.push(t.elapsed().as_secs_f64() * 1e3);
    }
    let _ = fs::remove_file(&p);
    lat.sort_by(|a, b| a.partial_cmp(b).unwrap());
    (pct(&lat, 0.5), pct(&lat, 0.99))
}

fn cpu_count() -> usize {
    thread::available_parallelism().map(|n| n.get()).unwrap_or(1)
}

// ------------------------------------------------------------ perf

fn run_phase(c: &Cluster, clients: usize, secs: u64, reads: bool, seed: u64) -> (u64, Vec<f64>, u64) {
    let stop = Arc::new(AtomicBool::new(false));
    let lats = Arc::new(Mutex::new(Vec::<f64>::new()));
    let failed = Arc::new(AtomicU64::new(0));
    let mut hs = vec![];
    for k in 0..clients {
        let (stop, lats, failed) = (stop.clone(), lats.clone(), failed.clone());
        let addrs = c.client_addrs.clone();
        hs.push(thread::spawn(move || {
            let mut cl = Client::new(addrs, seed ^ k as u64);
            let mut mine = vec![];
            let mut seq = 0;
            let id = seed * 1000 + k as u64 + 1;
            while !stop.load(Ordering::Relaxed) {
                seq += 1;
                let key = cl.rng.range(0, 100);
                let op = if reads { ClientOp::Read { key } } else { ClientOp::Append { key, val: id * 1_000_000_000 + seq } };
                let req = ClientReq { client: id, seq, op };
                let t = Instant::now();
                match cl.call(&req, t + Duration::from_secs(2)) {
                    Some(_) => mine.push(t.elapsed().as_secs_f64() * 1e3),
                    None => {
                        failed.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            lats.lock().unwrap().extend(mine);
        }));
    }
    thread::sleep(Duration::from_secs(secs));
    stop.store(true, Ordering::Relaxed);
    for h in hs {
        h.join().unwrap();
    }
    let mut l = Arc::try_unwrap(lats).unwrap().into_inner().unwrap();
    l.sort_by(|a, b| a.partial_cmp(b).unwrap());
    (l.len() as u64, l, failed.load(Ordering::Relaxed))
}

fn perf() {
    let nodes: usize = arg("--nodes", 3);
    let secs: u64 = arg("--seconds", 10);
    let clients: usize = arg("--clients", 16);
    let out: String = arg("--out", format!("results/perf_{nodes}.json"));
    let c = Cluster::start(nodes);
    assert!(c.wait_for_leader(Duration::from_secs(10)), "no leader elected");
    thread::sleep(Duration::from_millis(500));
    let (f50, f99) = disk_fsync_baseline(&c.dir);
    let lc0 = c.metric_sum("leader_changes_total");
    let fs0 = c.metric_sum("fsyncs_total");
    let (wn, wl, wfail) = run_phase(&c, clients, secs, false, 1);
    let fs1 = c.metric_sum("fsyncs_total");
    let (rn, rl, rfail) = run_phase(&c, clients, (secs / 2).max(2), true, 2);
    let lc1 = c.metric_sum("leader_changes_total");
    let rsecs = (secs / 2).max(2);
    let json = format!(
        "{{\n  \"nodes\": {nodes},\n  \"clients\": {clients},\n  \"cpu_cores\": {},\n  \"disk_fsync_ms\": {{\"p50\": {f50:.3}, \"p99\": {f99:.3}}},\n  \"writes\": {{\"seconds\": {secs}, \"ops\": {wn}, \"ops_per_sec\": {:.0}, \"latency_ms\": {{\"p50\": {:.2}, \"p99\": {:.2}, \"p999\": {:.2}}}, \"timed_out\": {wfail}, \"ops_per_fsync_cluster_wide\": {:.2}}},\n  \"reads\": {{\"seconds\": {rsecs}, \"ops\": {rn}, \"ops_per_sec\": {:.0}, \"latency_ms\": {{\"p50\": {:.2}, \"p99\": {:.2}, \"p999\": {:.2}}}, \"timed_out\": {rfail}}},\n  \"leader_changes_during_run\": {}\n}}\n",
        cpu_count(),
        wn as f64 / secs as f64,
        pct(&wl, 0.5),
        pct(&wl, 0.99),
        pct(&wl, 0.999),
        wn as f64 / (fs1 - fs0).max(1.0),
        rn as f64 / rsecs as f64,
        pct(&rl, 0.5),
        pct(&rl, 0.99),
        pct(&rl, 0.999),
        lc1 - lc0
    );
    print!("{json}");
    if let Some(p) = Path::new(&out).parent() {
        fs::create_dir_all(p).ok();
    }
    fs::write(&out, json).unwrap();
}

// ------------------------------------------------------------ chaos

fn chaos() {
    let nodes: usize = arg("--nodes", 3);
    let secs: u64 = arg("--seconds", 30);
    let clients: usize = arg("--clients", 6);
    let keys: u64 = arg("--keys", 5);
    let seed: u64 = arg("--seed", 1);
    let out: String = arg("--out", format!("results/chaos_{nodes}.json"));
    let c = Arc::new(Mutex::new(Cluster::start(nodes)));
    assert!(c.lock().unwrap().wait_for_leader(Duration::from_secs(10)));
    let addrs = c.lock().unwrap().client_addrs.clone();
    let t0 = Instant::now();
    let us = move || t0.elapsed().as_micros() as u64;
    let history = Arc::new(Mutex::new(Vec::<Op>::new()));
    let stop = Arc::new(AtomicBool::new(false));

    let mut hs = vec![];
    for k in 0..clients {
        let (history, stop, addrs) = (history.clone(), stop.clone(), addrs.clone());
        hs.push(thread::spawn(move || {
            let n = addrs.len();
            let mut cl = Client::new(addrs, seed * 7919 + k as u64);
            let id = k as u64 + 1;
            // The first `n` clients are readers pinned one per node.
            let pinned = k < n;
            cl.target = k % n;
            let mut seq = 0;
            while !stop.load(Ordering::Relaxed) {
                seq += 1;
                // Keys rotate every 500 ms (as in Jepsen's Elle) so lists, and
                // the history that stores every read of them, stay short.
                let epoch = t0.elapsed().as_millis() as u64 / 500;
                let key = epoch * keys + cl.rng.range(0, keys);
                let append = !pinned && cl.rng.chance(0.5);
                let val = id * 1_000_000_000 + seq;
                let op = if append { ClientOp::Append { key, val } } else { ClientOp::Read { key } };
                let call = us();
                let req = ClientReq { client: id, seq, op };
                let deadline = Instant::now() + Duration::from_secs(3);
                let r = if pinned { cl.call_pinned(&req, deadline) } else { cl.call(&req, deadline) };
                let ret = r.as_ref().map(|_| us());
                let kind = match (append, r) {
                    (true, _) => OpKind::Append(val),
                    (false, Some(ClientResp::ReadOk(v))) => OpKind::Read(Some(v)),
                    (false, _) => OpKind::Read(None),
                };
                history.lock().unwrap().push(Op { process: id, key, call, ret, kind });
            }
        }));
    }

    // Nemesis: kill -9 or SIGSTOP a random node, then bring it back.
    let mut rng = Rng::stream(seed, "real-nemesis", 0);
    let (mut kills, mut pauses, mut partitions) = (0u64, 0u64, 0u64);
    let netfault = c.lock().unwrap().netfault;
    let mut log = vec![];
    while t0.elapsed() < Duration::from_secs(secs) {
        thread::sleep(Duration::from_millis(rng.range(800, 2500)));
        let i = rng.range(0, nodes as u64) as usize;
        let down = Duration::from_millis(rng.range(300, 2000));
        let only_partitions = std::env::args().any(|a| a == "--only-partitions");
        if netfault && (only_partitions || rng.chance(0.4)) {
            // Prefer the leader: an isolated leader that clients can still reach
            // is the classic way to expose stale reads.
            let target = c.lock().unwrap().leader().unwrap_or(i);
            c.lock().unwrap().isolate(target);
            partitions += 1;
            log.push(format!("{:.1}s isolate n{} from its peers for {}ms", t0.elapsed().as_secs_f64(), target + 1, down.as_millis()));
            thread::sleep(down);
            c.lock().unwrap().heal();
        } else if rng.chance(0.6) {
            c.lock().unwrap().kill9(i);
            kills += 1;
            log.push(format!("{:.1}s kill -9 n{} for {}ms", t0.elapsed().as_secs_f64(), i + 1, down.as_millis()));
            thread::sleep(down);
            c.lock().unwrap().spawn(i);
        } else {
            c.lock().unwrap().signal(i, "-STOP");
            pauses += 1;
            log.push(format!("{:.1}s SIGSTOP n{} for {}ms", t0.elapsed().as_secs_f64(), i + 1, down.as_millis()));
            thread::sleep(down);
            c.lock().unwrap().signal(i, "-CONT");
        }
    }
    stop.store(true, Ordering::Relaxed);
    for h in hs {
        h.join().unwrap();
    }
    // Quiesce, then one final read per key: every acknowledged append must be there.
    assert!(c.lock().unwrap().wait_for_leader(Duration::from_secs(10)));
    let mut fin = Client::new(addrs, 99);
    let mut all_keys: Vec<u64> = history.lock().unwrap().iter().map(|o| o.key).collect();
    all_keys.sort();
    all_keys.dedup();
    for (n, &key) in all_keys.iter().enumerate() {
        let call = us();
        let r = fin.call(&ClientReq { client: 999, seq: n as u64 + 1, op: ClientOp::Read { key } }, Instant::now() + Duration::from_secs(10));
        let kind = OpKind::Read(match r {
            Some(ClientResp::ReadOk(v)) => Some(v),
            _ => None,
        });
        let ret = if matches!(kind, OpKind::Read(Some(_))) { Some(us()) } else { None };
        history.lock().unwrap().push(Op { process: 999, key, call, ret, kind });
    }
    let h = history.lock().unwrap().clone();
    let hist_path: String = arg("--history", String::new());
    if !hist_path.is_empty() {
        let lines: Vec<String> = h
            .iter()
            .map(|o| {
                let (k, v) = match &o.kind {
                    OpKind::Append(v) => ("append", format!("{v}")),
                    OpKind::Read(Some(l)) => ("read", format!("{l:?}")),
                    OpKind::Read(None) => ("read", "null".into()),
                };
                format!(
                    "{{\"p\": {}, \"key\": {}, \"f\": \"{k}\", \"value\": {v}, \"call\": {}, \"ret\": {}}}",
                    o.process,
                    o.key,
                    o.call,
                    o.ret.map(|r| r.to_string()).unwrap_or("null".into())
                )
            })
            .collect();
        fs::write(&hist_path, lines.join("\n") + "\n").unwrap();
    }
    let report = checker::check(&h, 20_000_000);
    let ok = h.iter().filter(|o| o.ret.is_some()).count();
    let acked = h.iter().filter(|o| o.ret.is_some() && matches!(o.kind, OpKind::Append(_))).count();
    let verdict = format!("{:?}", report.validity);
    let anomalies: Vec<String> = report.anomalies.iter().take(5).map(|a| format!("\"{} key={}: {}\"", a.kind, a.key, a.detail.replace('"', "'"))).collect();
    let bug: String = arg("--bug", String::new());
    let json = format!(
        "{{\n  \"nodes\": {nodes},\n  \"seconds\": {secs},\n  \"seed\": {seed},\n  \"seeded_bug\": \"{bug}\",\n  \"kill9\": {kills},\n  \"sigstop\": {pauses},\n  \"partitions\": {partitions},\n  \"ops\": {},\n  \"ops_ok\": {ok},\n  \"acked_writes\": {acked},\n  \"indeterminate\": {},\n  \"linearizable\": \"{verdict}\",\n  \"anomalies\": [{}],\n  \"nemesis\": [{}]\n}}\n",
        h.len(),
        h.len() - ok,
        anomalies.join(", "),
        log.iter().map(|l| format!("\"{l}\"")).collect::<Vec<_>>().join(", ")
    );
    print!("{json}");
    if let Some(p) = Path::new(&out).parent() {
        fs::create_dir_all(p).ok();
    }
    fs::write(&out, json).unwrap();
    if !report.is_valid() {
        std::process::exit(1);
    }
}

fn main() {
    match std::env::args().nth(1).as_deref() {
        Some("perf") => perf(),
        Some("chaos") => chaos(),
        _ => {
            eprintln!("usage: raftkv-bench perf|chaos [--nodes N] [--seconds S] [--clients C] [--out PATH]");
            std::process::exit(2);
        }
    }
}
