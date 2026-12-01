//! Command-line driver for the simulator.
//!
//!   sim run    --seed N [--nodes 5] [--trace] [--bug NAME]
//!   sim sweep  --seeds N [--start S] [--nodes 3] [--bug NAME] [--json PATH]
//!   sim repro  --seed N [--nodes 5]      (runs twice, prints full trace, compares hashes)

use std::time::Instant;

use sim::{run, AllBugs, SimConfig};

fn arg<T: std::str::FromStr>(args: &[String], name: &str, default: T) -> T {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1))
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn flag(args: &[String], name: &str) -> bool {
    args.iter().any(|a| a == name)
}

fn cfg_from(args: &[String], seed: u64) -> SimConfig {
    let mut c = SimConfig::new(seed, arg(args, "--nodes", 5usize));
    let bug: String = arg(args, "--bug", "none".to_string());
    c.bugs = AllBugs::by_name(&bug).unwrap_or_else(|| {
        eprintln!("unknown bug {bug}; known: {:?}", AllBugs::NAMES);
        std::process::exit(2)
    });
    c.chaos_ms = arg(args, "--chaos-ms", c.chaos_ms);
    c.clients = arg(args, "--clients", c.clients);
    c
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let cmd = args.get(1).map(String::as_str).unwrap_or("help");
    match cmd {
        "run" | "repro" => {
            let seed = arg(&args, "--seed", 1u64);
            let mut c = cfg_from(&args, seed);
            c.record_trace = cmd == "repro" || flag(&args, "--trace");
            let r = run(c.clone());
            if c.record_trace {
                for l in &r.trace {
                    println!("{l}");
                }
            }
            println!("{}", r.summary());
            if cmd == "repro" {
                let again = run(c);
                if again.trace_hash != r.trace_hash {
                    println!("NONDETERMINISM: second run hash {:016x}", again.trace_hash);
                    std::process::exit(3);
                }
                println!("deterministic: second run produced the identical trace {:016x}", r.trace_hash);
            }
            std::process::exit(if r.ok() { 0 } else { 1 });
        }
        "sweep" => {
            let n = arg(&args, "--seeds", 100u64);
            let start = arg(&args, "--start", 0u64);
            let t0 = Instant::now();
            let (mut pass, mut fail) = (0u64, 0u64);
            let (mut faults, mut acked, mut ops, mut msgs, mut dropped, mut elections) = (0, 0, 0, 0, 0, 0);
            let mut unknown = 0;
            let mut first_fail = None;
            let mut fault_kinds = std::collections::BTreeMap::new();
            let mut max_recovery = 0;
            for seed in start..start + n {
                let r = run(cfg_from(&args, seed));
                faults += r.stats.total_faults();
                acked += r.stats.writes_acked;
                ops += r.stats.ops_ok;
                msgs += r.stats.messages;
                dropped += r.stats.dropped;
                elections += r.stats.leader_elections;
                max_recovery = max_recovery.max(r.stats.recovery_ms.unwrap_or(0));
                for (k, v) in &r.stats.faults {
                    *fault_kinds.entry(*k).or_insert(0u64) += v;
                }
                if r.check.as_ref().map_or(false, |c| c.validity == checker::Validity::Unknown) {
                    unknown += 1;
                }
                if r.ok() {
                    pass += 1;
                } else {
                    fail += 1;
                    if first_fail.is_none() {
                        first_fail = Some(seed);
                        eprintln!("{}", r.summary());
                    }
                    if flag(&args, "--stop-on-fail") {
                        break;
                    }
                }
            }
            let secs = t0.elapsed().as_secs_f64();
            let nodes = arg(&args, "--nodes", 5usize);
            let bug: String = arg(&args, "--bug", "none".to_string());
            let kinds: Vec<String> = fault_kinds.iter().map(|(k, v)| format!("\"{k}\": {v}")).collect();
            let json = format!(
                "{{\"nodes\": {nodes}, \"bug\": \"{bug}\", \"seeds\": {}, \"start\": {start}, \"passed\": {pass}, \"failed\": {fail}, \"checker_unknown\": {unknown}, \"first_failing_seed\": {}, \"faults_injected\": {faults}, \"fault_kinds\": {{{}}}, \"messages\": {msgs}, \"messages_dropped\": {dropped}, \"acked_writes_verified\": {acked}, \"ops_checked\": {ops}, \"leader_elections\": {elections}, \"max_recovery_ms\": {max_recovery}, \"wall_seconds\": {secs:.1}}}",
                pass + fail,
                first_fail.map(|s| s.to_string()).unwrap_or("null".into()),
                kinds.join(", ")
            );
            println!("{json}");
            let out: String = arg(&args, "--json", String::new());
            if !out.is_empty() {
                std::fs::write(&out, format!("{json}\n")).expect("write json");
            }
            let expect_fail = flag(&args, "--expect-fail");
            std::process::exit(if (fail > 0) == expect_fail { 0 } else { 1 });
        }
        _ => {
            eprintln!("usage: sim run|repro|sweep [--seed N] [--seeds N] [--nodes N] [--bug NAME] [--json PATH]");
            std::process::exit(2);
        }
    }
}
