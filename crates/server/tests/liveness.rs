//! Regression tests for the two availability bugs found by the milestone-2
//! review, against real `raftkv` processes on localhost.
//!   1. A burst of pipelined requests from one client must not starve peer
//!      traffic (the leader used to fail CheckQuorum and step down).
//!   2. A client that never reads its replies must not freeze the node (the
//!      Raft thread used to block on the socket write).

use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use host::{ClientOp, ClientReq};

struct Cluster {
    kids: Vec<Child>,
    http: Vec<String>,
    client: Vec<String>,
    dir: std::path::PathBuf,
}

impl Cluster {
    fn start(base: u16) -> Self {
        let dir = std::env::temp_dir().join(format!("raftkv-liveness-{base}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let peers: Vec<String> = (1..=3).map(|i| format!("{i}=127.0.0.1:{}", base + i)).collect();
        let peers = peers.join(",");
        let mut c = Cluster { kids: vec![], http: vec![], client: vec![], dir: dir.clone() };
        for i in 1..=3u16 {
            let client = format!("127.0.0.1:{}", base + 10 + i);
            let http = format!("127.0.0.1:{}", base + 20 + i);
            let kid = Command::new(env!("CARGO_BIN_EXE_raftkv"))
                .args(["--id", &i.to_string(), "--peers", &peers, "--client", &client, "--http", &http])
                .args(["--data", dir.join(format!("n{i}")).to_str().unwrap()])
                .args(["--parent-pid", &std::process::id().to_string()])
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            c.kids.push(kid);
            c.http.push(http);
            c.client.push(client);
        }
        c
    }

    fn get(&self, i: usize, path: &str) -> Option<String> {
        let mut s = TcpStream::connect_timeout(&self.http[i].parse().unwrap(), Duration::from_millis(300)).ok()?;
        s.set_read_timeout(Some(Duration::from_secs(2))).ok()?;
        write!(s, "GET {path} HTTP/1.1\r\n\r\n").ok()?;
        let mut b = String::new();
        s.read_to_string(&mut b).ok()?;
        Some(b)
    }

    fn leader(&self) -> usize {
        let t0 = Instant::now();
        while t0.elapsed() < Duration::from_secs(10) {
            for i in 0..3 {
                if self.get(i, "/status").map_or(false, |s| s.contains("\"role\": \"leader\"")) {
                    return i;
                }
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!("no leader");
    }

    fn leader_changes(&self) -> f64 {
        (0..3)
            .filter_map(|i| self.get(i, "/metrics"))
            .flat_map(|m| {
                m.lines()
                    .filter(|l| l.starts_with("raftkv_leader_changes_total{"))
                    .filter_map(|l| l.rsplit(' ').next()?.parse::<f64>().ok())
                    .collect::<Vec<_>>()
            })
            .sum()
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for k in &mut self.kids {
            let _ = k.kill();
            let _ = k.wait();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn frame(req: &ClientReq) -> Vec<u8> {
    let b = req.encode();
    let mut f = (b.len() as u32).to_le_bytes().to_vec();
    f.extend_from_slice(&b);
    f
}

#[test]
fn pipelined_burst_does_not_depose_the_leader() {
    let c = Cluster::start(34_000);
    let l = c.leader();
    let before = c.leader_changes();
    let n = 50_000u64;
    let mut s = TcpStream::connect(&c.client[l]).unwrap();
    let mut r = s.try_clone().unwrap();
    let writer = std::thread::spawn(move || {
        let mut buf = vec![];
        for i in 0..n {
            buf.extend(frame(&ClientReq { client: 1_000_000 + i, seq: 1, op: ClientOp::Append { key: 1, val: i } }));
        }
        s.write_all(&buf).unwrap();
    });
    let mut ok = 0;
    for _ in 0..n {
        let mut len = [0u8; 4];
        r.read_exact(&mut len).unwrap();
        let mut b = vec![0u8; u32::from_le_bytes(len) as usize];
        r.read_exact(&mut b).unwrap();
        ok += (b[8] == 1) as u64; // [seq][tag], tag 1 = AppendOk
    }
    writer.join().unwrap();
    assert_eq!(ok, n, "every write in the burst should be acknowledged");
    assert_eq!(c.leader_changes(), before, "the burst caused a leader change");
}

#[test]
fn client_that_never_reads_does_not_freeze_the_node() {
    let c = Cluster::start(34_100);
    let l = c.leader();
    let mut s = TcpStream::connect(&c.client[l]).unwrap();
    // Make each reply big, then ask for thousands and never read them.
    let mut setup = TcpStream::connect(&c.client[l]).unwrap();
    for i in 0..2000u64 {
        setup.write_all(&frame(&ClientReq { client: 7, seq: i + 1, op: ClientOp::Append { key: 3, val: i } })).unwrap();
    }
    let mut sink = vec![0u8; 1 << 20];
    let t0 = Instant::now();
    let mut got = 0;
    setup.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    while got < 2000 * 13 && t0.elapsed() < Duration::from_secs(20) {
        got += setup.read(&mut sink).unwrap_or(0);
    }
    let mut buf = vec![];
    for i in 0..6000u64 {
        buf.extend(frame(&ClientReq { client: 8, seq: i + 1, op: ClientOp::Read { key: 3 } }));
    }
    let _ = s.set_write_timeout(Some(Duration::from_secs(3)));
    let _ = s.write_all(&buf);
    std::thread::sleep(Duration::from_secs(2));
    for _ in 0..5 {
        let st = c.get(l, "/status");
        assert!(st.map_or(false, |b| b.contains("\"role\"")), "node stopped answering /status");
        std::thread::sleep(Duration::from_millis(300));
    }
    drop(s);
}
