//! raftkv: one Raft node as a real process.
//!
//!   raftkv --id 1 --data ./data/n1 \
//!          --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 \
//!          --client 127.0.0.1:7101 --http 127.0.0.1:7201
//!
//! One thread owns the node (`host::Node`, the same code the simulator runs).
//! Everything else (peer sockets, client sockets, HTTP) talks to it through a
//! channel. Logs are JSON lines on stderr. GET /status and GET /metrics on --http.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use host::{ClientReq, ClientResp, Node, NodeConfig};
use raft::{Config, Message, NodeId, Role};
use storage::RealFs;

mod metrics;
use metrics::Histogram;

/// Peer messages and HTTP queries travel on an unbounded channel that the
/// main loop drains completely every iteration. Client requests travel on a
/// separate bounded channel, so a burst of clients can neither starve the
/// heartbeats and acks Raft needs (milestone-2 review: a 100k-request burst
/// made the leader fail CheckQuorum) nor grow memory without limit: when the
/// queue is full the reader thread blocks and TCP pushes back on the client.
enum Input {
    Peer(Message),
    Http(String, Sender<(u16, String, &'static str)>),
    /// A client request was queued on the client channel.
    Wake,
}

const CLIENT_QUEUE: usize = 2048;
const CLIENTS_PER_BATCH: usize = 256;
/// Per-connection reply queue. A client that stops reading gets disconnected
/// instead of blocking the Raft thread (milestone-2 review).
const REPLY_QUEUE: usize = 4096;
/// Requests one connection may have waiting on Raft; a pipelining client
/// beyond this waits (TCP backpressure) instead of being cut off.
const MAX_OUTSTANDING_PER_CONN: u64 = 1024;

fn now_ms() -> u128 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis()
}

fn json_escape(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"")
}

fn log(node: &Node<RealFs>, event: &str, detail: &str) {
    let st = node.status();
    eprintln!(
        "{{\"ts\":{},\"node\":{},\"term\":{},\"role\":\"{}\",\"leader\":{},\"commit\":{},\"applied\":{},\"event\":\"{}\",\"detail\":\"{}\"}}",
        now_ms(),
        st.id,
        st.term,
        st.role.as_str(),
        st.leader.unwrap_or(0),
        st.commit,
        st.applied,
        event,
        json_escape(detail)
    );
}

fn read_frame(r: &mut impl Read) -> std::io::Result<Vec<u8>> {
    let mut len = [0u8; 4];
    r.read_exact(&mut len)?;
    let n = u32::from_le_bytes(len) as usize;
    if n > storage::wal::MAX_RECORD + 1024 {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "frame too large"));
    }
    let mut buf = vec![0u8; n];
    r.read_exact(&mut buf)?;
    Ok(buf)
}

fn write_frame(w: &mut impl Write, b: &[u8]) -> std::io::Result<()> {
    let mut v = Vec::with_capacity(4 + b.len());
    v.extend_from_slice(&(b.len() as u32).to_le_bytes());
    v.extend_from_slice(b);
    w.write_all(&v)
}

struct Args {
    id: NodeId,
    data: String,
    peers: BTreeMap<NodeId, String>,
    client: String,
    http: String,
    tick_ms: u64,
    election_ticks: u64,
    snapshot_every: u64,
    bug: String,
    parent_pid: Option<u32>,
}

fn parse_args() -> Args {
    let a: Vec<String> = std::env::args().collect();
    let get = |k: &str| a.iter().position(|x| x == k).and_then(|i| a.get(i + 1)).cloned();
    let need = |k: &str| {
        get(k).unwrap_or_else(|| {
            eprintln!("missing {k}\nusage: raftkv --id N --data DIR --peers 1=host:port,... --client host:port --http host:port");
            std::process::exit(2)
        })
    };
    let peers = need("--peers")
        .split(',')
        .map(|p| {
            let (i, addr) = p.split_once('=').expect("peer as id=host:port");
            (i.parse().expect("peer id"), addr.to_string())
        })
        .collect();
    Args {
        id: need("--id").parse().expect("id"),
        data: need("--data"),
        peers,
        client: need("--client"),
        http: need("--http"),
        tick_ms: get("--tick-ms").and_then(|v| v.parse().ok()).unwrap_or(10),
        // 300-600 ms election timeout, 20 ms heartbeats. The simulator uses
        // 100-200 ms; real processes sharing 2 cores need more slack.
        election_ticks: get("--election-ticks").and_then(|v| v.parse().ok()).unwrap_or(30),
        snapshot_every: get("--snapshot-every").and_then(|v| v.parse().ok()).unwrap_or(10_000),
        // Seeded bugs, only to prove the real-process chaos test can fail.
        bug: get("--bug").unwrap_or_default(),
        // Exit when this process disappears (used by raftkv-bench so a killed
        // benchmark never leaves orphan nodes behind).
        parent_pid: get("--parent-pid").and_then(|v| v.parse().ok()),
    }
}

/// One outbound queue per peer. Messages are dropped when the queue is full or
/// the peer is unreachable: Raft retries everything that matters.
fn spawn_peer_sender(to: NodeId, addr: String, dropped: Arc<AtomicU64>) -> SyncSender<Vec<u8>> {
    let (tx, rx) = mpsc::sync_channel::<Vec<u8>>(4096);
    thread::Builder::new()
        .name(format!("send-{to}"))
        .spawn(move || {
            let mut conn: Option<TcpStream> = None;
            let mut backoff = Duration::from_millis(20);
            let mut next_try = Instant::now();
            for frame in rx {
                if conn.is_none() && Instant::now() >= next_try {
                    match TcpStream::connect_timeout(&addr.parse().unwrap(), Duration::from_millis(200)) {
                        Ok(s) => {
                            s.set_nodelay(true).ok();
                            conn = Some(s);
                            backoff = Duration::from_millis(20);
                        }
                        Err(_) => {
                            next_try = Instant::now() + backoff;
                            backoff = (backoff * 2).min(Duration::from_secs(1));
                        }
                    }
                }
                match conn.as_mut() {
                    Some(s) => {
                        if write_frame(s, &frame).is_err() {
                            conn = None;
                            dropped.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    None => {
                        dropped.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        })
        .unwrap();
    tx
}

struct ClientConn {
    replies: SyncSender<Vec<u8>>,
    stream: TcpStream,
    outstanding: Arc<AtomicU64>,
}

fn spawn_listeners(
    args: &Args,
    tx: Sender<Input>,
    ctx: SyncSender<(u64, ClientReq)>,
    wake: Arc<AtomicBool>,
    clients: Arc<Mutex<BTreeMap<u64, ClientConn>>>,
) {
    let peer_addr = args.peers[&args.id].clone();
    let ptx = tx.clone();
    let pl = TcpListener::bind(&peer_addr).unwrap_or_else(|e| panic!("bind {peer_addr}: {e}"));
    thread::spawn(move || {
        for s in pl.incoming().flatten() {
            let tx = ptx.clone();
            thread::spawn(move || {
                s.set_nodelay(true).ok();
                let mut r = BufReader::new(s);
                while let Ok(f) = read_frame(&mut r) {
                    match Message::decode(&f) {
                        Ok(m) => {
                            if tx.send(Input::Peer(m)).is_err() {
                                return;
                            }
                        }
                        Err(_) => return,
                    }
                }
            });
        }
    });

    let wtx = tx.clone();
    let cl = TcpListener::bind(&args.client).unwrap_or_else(|e| panic!("bind {}: {e}", args.client));
    let next_conn = Arc::new(AtomicU64::new(1));
    thread::spawn(move || {
        for s in cl.incoming().flatten() {
            let (ctx, wtx, wake) = (ctx.clone(), wtx.clone(), wake.clone());
            let id = next_conn.fetch_add(1, Ordering::Relaxed);
            s.set_nodelay(true).ok();
            let (rtx, rrx) = mpsc::sync_channel::<Vec<u8>>(REPLY_QUEUE);
            let mut w = s.try_clone().unwrap();
            thread::spawn(move || {
                for frame in rrx {
                    if write_frame(&mut w, &frame).is_err() {
                        break;
                    }
                }
                let _ = w.shutdown(std::net::Shutdown::Both);
            });
            let outstanding = Arc::new(AtomicU64::new(0));
            clients.lock().unwrap().insert(id, ClientConn { replies: rtx, stream: s.try_clone().unwrap(), outstanding: outstanding.clone() });
            let clients = clients.clone();
            thread::spawn(move || {
                let mut r = BufReader::new(s);
                while let Ok(f) = read_frame(&mut r) {
                    match ClientReq::decode(&f) {
                        Ok(req) => {
                            while outstanding.load(Ordering::Acquire) >= MAX_OUTSTANDING_PER_CONN {
                                thread::sleep(Duration::from_micros(500));
                            }
                            outstanding.fetch_add(1, Ordering::AcqRel);
                            if ctx.send((id, req)).is_err() {
                                break;
                            }
                            if !wake.swap(true, Ordering::AcqRel) && wtx.send(Input::Wake).is_err() {
                                break;
                            }
                        }
                        Err(_) => break,
                    }
                }
                clients.lock().unwrap().remove(&id);
            });
        }
    });

    let htx = tx;
    let hl = TcpListener::bind(&args.http).unwrap_or_else(|e| panic!("bind {}: {e}", args.http));
    thread::spawn(move || {
        for mut s in hl.incoming().flatten() {
            s.set_read_timeout(Some(Duration::from_secs(2))).ok();
            s.set_write_timeout(Some(Duration::from_secs(2))).ok();
            let mut line = String::new();
            let mut r = BufReader::new(s.try_clone().unwrap());
            if r.read_line(&mut line).is_err() {
                continue;
            }
            // drain headers
            let mut h = String::new();
            while r.read_line(&mut h).map(|n| n > 2).unwrap_or(false) {
                h.clear();
            }
            let path = line.split_whitespace().nth(1).unwrap_or("/").to_string();
            let (rtx, rrx) = mpsc::channel();
            if htx.send(Input::Http(path, rtx)).is_err() {
                return;
            }
            let (code, body, ctype) = rrx.recv_timeout(Duration::from_secs(2)).unwrap_or((503, "busy\n".into(), "text/plain"));
            let _ = write!(
                s,
                "HTTP/1.1 {code} OK\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
}

struct Telemetry {
    started: Instant,
    propose_latency: Histogram,
    read_latency: Histogram,
    fsync: Histogram,
    batch_size: Histogram,
    /// token -> (connection, client seq, started, is_read)
    inflight: BTreeMap<u64, (u64, u64, Instant, bool)>,
    next_token: u64,
    slow_clients_dropped: u64,
    dropped: Arc<AtomicU64>,
    last_heard: BTreeMap<NodeId, Instant>,
}

fn status_json(node: &Node<RealFs>, t: &Telemetry) -> String {
    let st = node.status();
    let peers: Vec<String> = t
        .last_heard
        .iter()
        .map(|(p, i)| format!("\"{p}\": {:.3}", i.elapsed().as_secs_f64()))
        .collect();
    format!(
        "{{\"id\": {}, \"role\": \"{}\", \"term\": {}, \"leader\": {}, \"commit\": {}, \"applied\": {}, \"last_index\": {}, \"snapshot_index\": {}, \"uptime_s\": {:.1}, \"seconds_since_heard\": {{{}}}}}\n",
        st.id,
        st.role.as_str(),
        st.term,
        st.leader.unwrap_or(0),
        st.commit,
        st.applied,
        st.last_index,
        st.snapshot_index,
        t.started.elapsed().as_secs_f64(),
        peers.join(", ")
    )
}

fn metrics_text(node: &Node<RealFs>, t: &Telemetry) -> String {
    let st = node.status();
    let m = &node.metrics;
    let id = st.id;
    let mut s = String::new();
    let mut g = |name: &str, help: &str, kind: &str, v: f64| {
        s.push_str(&format!("# HELP raftkv_{name} {help}\n# TYPE raftkv_{name} {kind}\nraftkv_{name}{{node=\"{id}\"}} {v}\n"));
    };
    g("term", "Current Raft term.", "gauge", st.term as f64);
    g("is_leader", "1 if this node is leader.", "gauge", (st.role == Role::Leader) as u8 as f64);
    g("commit_index", "Highest committed log index.", "gauge", st.commit as f64);
    g("applied_index", "Highest applied log index.", "gauge", st.applied as f64);
    g("last_index", "Last log index.", "gauge", st.last_index as f64);
    g("snapshot_index", "Index covered by the latest snapshot.", "gauge", st.snapshot_index as f64);
    g("leader_changes_total", "Times this node became leader.", "counter", m.became_leader as f64);
    g("elections_started_total", "Real elections (term bumps) started here.", "counter", m.elections_started as f64);
    g("prevotes_started_total", "PreVote rounds started here.", "counter", m.prevotes_started as f64);
    g("step_downs_total", "Transitions back to follower.", "counter", m.step_downs as f64);
    g("proposals_total", "Client writes proposed while leader.", "counter", m.proposals as f64);
    g("reads_served_total", "Linearizable reads served.", "counter", m.reads_served as f64);
    g("retries_sent_total", "Client requests answered with Retry.", "counter", m.retries_sent as f64);
    g("snapshots_taken_total", "Local snapshots taken.", "counter", m.snapshots_taken as f64);
    g("snapshots_installed_total", "Snapshots installed from the leader.", "counter", m.snapshots_installed as f64);
    g("fsyncs_total", "WAL fsync calls.", "counter", node.storage.stats.fsyncs as f64);
    g("peer_messages_dropped_total", "Outbound peer messages dropped.", "counter", t.dropped.load(Ordering::Relaxed) as f64);
    g("slow_clients_disconnected_total", "Clients cut off for not reading replies.", "counter", t.slow_clients_dropped as f64);
    g("client_requests_in_flight", "Client requests waiting on Raft.", "gauge", t.inflight.len() as f64);
    s.push_str(&t.fsync.prometheus("fsync_seconds", "WAL fsync latency.", id));
    s.push_str(&t.propose_latency.prometheus("write_latency_seconds", "Client write latency inside the leader.", id));
    s.push_str(&t.read_latency.prometheus("read_latency_seconds", "Client read latency inside the leader.", id));
    s.push_str(&t.batch_size.prometheus("batch_inputs", "Inputs handled per fsync.", id));
    s
}

fn main() {
    let args = parse_args();
    let voters: Vec<NodeId> = args.peers.keys().copied().collect();
    let mut rc = Config::new(args.id, voters);
    rc.election_ticks = args.election_ticks;
    for bug in args.bug.split(',').filter(|b| !b.is_empty()) {
        match bug {
            "unsafe-reads" => rc.bugs.unsafe_reads = true,
            "commit-old-term" => rc.bugs.commit_old_term = true,
            "no-prevote" => rc.bugs.no_prevote = true,
            other => {
                eprintln!("unknown --bug {other}");
                std::process::exit(2);
            }
        }
    }
    let cfg = NodeConfig {
        raft: rc,
        seed: (now_ms() as u64) ^ (args.id << 48),
        snapshot_every: args.snapshot_every,
        bugs: Default::default(),
    };
    let fs = RealFs::open(&args.data).expect("open data dir");
    let (mut node, events) = match Node::open(fs, cfg) {
        Ok(x) => x,
        Err(e) => {
            eprintln!(
                "{{\"ts\":{},\"node\":{},\"event\":\"refused_to_start\",\"detail\":\"{}\"}}",
                now_ms(),
                args.id,
                json_escape(&e.to_string())
            );
            std::process::exit(1);
        }
    };
    for e in &events {
        log(&node, e.what, &e.detail);
    }

    if let Some(pid) = args.parent_pid {
        thread::spawn(move || loop {
            if !std::path::Path::new(&format!("/proc/{pid}")).exists() {
                std::process::exit(0);
            }
            thread::sleep(Duration::from_millis(300));
        });
    }

    let (tx, rx): (Sender<Input>, Receiver<Input>) = mpsc::channel();
    let (ctx, crx) = mpsc::sync_channel::<(u64, ClientReq)>(CLIENT_QUEUE);
    let wake = Arc::new(AtomicBool::new(false));
    let clients: Arc<Mutex<BTreeMap<u64, ClientConn>>> = Arc::new(Mutex::new(BTreeMap::new()));
    spawn_listeners(&args, tx, ctx, wake.clone(), clients.clone());
    let dropped = Arc::new(AtomicU64::new(0));
    let senders: BTreeMap<NodeId, SyncSender<Vec<u8>>> = args
        .peers
        .iter()
        .filter(|(id, _)| **id != args.id)
        .map(|(id, a)| (*id, spawn_peer_sender(*id, a.clone(), dropped.clone())))
        .collect();
    log(&node, "started", &format!("peers={:?} client={} http={}", args.peers, args.client, args.http));

    let mut t = Telemetry {
        started: Instant::now(),
        propose_latency: Histogram::new(),
        read_latency: Histogram::new(),
        fsync: Histogram::new(),
        batch_size: Histogram::new(),
        inflight: BTreeMap::new(),
        next_token: 1,
        slow_clients_dropped: 0,
        dropped,
        last_heard: BTreeMap::new(),
    };
    let tick = Duration::from_millis(args.tick_ms);
    let mut next_tick = Instant::now() + tick;

    let mut backlog = false;
    loop {
        // Block only if no client requests are already waiting.
        let wait = if backlog { Duration::ZERO } else { next_tick.saturating_duration_since(Instant::now()) };
        let first = match rx.recv_timeout(wait) {
            Ok(i) => Some(i),
            Err(RecvTimeoutError::Timeout) => None,
            Err(RecvTimeoutError::Disconnected) => return,
        };
        wake.store(false, Ordering::Release);
        let mut inputs: Vec<Input> = first.into_iter().collect();
        // Peers first and all of them: heartbeats and acks are never queued
        // behind client traffic.
        while let Ok(i) = rx.try_recv() {
            inputs.push(i);
        }
        let mut msgs = vec![];
        let mut reqs = vec![];
        for i in inputs {
            match i {
                Input::Peer(m) => {
                    t.last_heard.insert(m.from, Instant::now());
                    msgs.push(m);
                }
                Input::Wake => {}
                Input::Http(path, reply) => {
                    let r = match path.as_str() {
                        "/status" => (200, status_json(&node, &t), "application/json"),
                        "/metrics" => (200, metrics_text(&node, &t), "text/plain; version=0.0.4"),
                        _ => (404, "try /status or /metrics\n".into(), "text/plain"),
                    };
                    let _ = reply.send(r);
                }
            }
        }
        // Then a bounded slice of client work (group commit).
        while reqs.len() < CLIENTS_PER_BATCH {
            match crx.try_recv() {
                Ok((conn, req)) => {
                    let token = t.next_token;
                    t.next_token += 1;
                    let is_read = matches!(req.op, host::ClientOp::Read { .. });
                    t.inflight.insert(token, (conn, req.seq, Instant::now(), is_read));
                    reqs.push((token, req));
                }
                Err(_) => break,
            }
        }
        backlog = reqs.len() == CLIENTS_PER_BATCH;
        let ticks = if Instant::now() >= next_tick {
            next_tick += tick;
            if next_tick < Instant::now() {
                next_tick = Instant::now() + tick;
            }
            1
        } else {
            0
        };
        if msgs.is_empty() && reqs.is_empty() && ticks == 0 {
            continue;
        }
        let n_inputs = msgs.len() + reqs.len();
        let fsyncs_before = node.storage.stats.fsyncs;
        let t0 = Instant::now();
        let out = match node.batch(ticks, msgs, reqs) {
            Ok(o) => o,
            Err(e) => {
                log(&node, "storage_error_exiting", &e.to_string());
                std::process::exit(1);
            }
        };
        if node.storage.stats.fsyncs > fsyncs_before {
            t.fsync.observe(t0.elapsed().as_secs_f64() / (node.storage.stats.fsyncs - fsyncs_before) as f64);
            t.batch_size.observe(n_inputs as f64);
        }
        for e in &out.events {
            log(&node, e.what, &e.detail);
        }
        for m in out.messages {
            if let Some(s) = senders.get(&m.to) {
                if let Err(TrySendError::Full(_)) = s.try_send(m.encode()) {
                    t.dropped.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        if !out.replies.is_empty() {
            let mut cl = clients.lock().unwrap();
            for (token, resp) in out.replies {
                let Some((conn, seq, started, is_read)) = t.inflight.remove(&token) else { continue };
                match resp {
                    ClientResp::AppendOk => t.propose_latency.observe(started.elapsed().as_secs_f64()),
                    ClientResp::ReadOk(_) if is_read => t.read_latency.observe(started.elapsed().as_secs_f64()),
                    _ => {}
                }
                // Reply frame: [client seq: u64][response], so clients can match
                // replies to requests even when they pipeline.
                let mut frame = seq.to_le_bytes().to_vec();
                frame.extend_from_slice(&resp.encode());
                let gone = match cl.get(&conn) {
                    Some(c) => match {
                        c.outstanding.fetch_sub(1, Ordering::AcqRel);
                        c.replies.try_send(frame)
                    } {
                        Ok(()) => false,
                        Err(TrySendError::Full(_)) => {
                            t.slow_clients_dropped += 1;
                            log(&node, "slow_client_disconnected", &format!("conn={conn}"));
                            true
                        }
                        Err(TrySendError::Disconnected(_)) => true,
                    },
                    None => false,
                };
                if gone {
                    if let Some(c) = cl.remove(&conn) {
                        let _ = c.stream.shutdown(std::net::Shutdown::Both);
                    }
                }
            }
        }
    }
}
