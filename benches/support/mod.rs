//! Shared process isolation, trial rotation, validation and CSV output.
use clap::Parser;
use std::{num::NonZeroUsize, process::Command};

#[derive(Parser)]
pub struct Args {
    #[arg(long, hide = true)]
    bench: bool,
    #[arg(long, default_value = "4")]
    repeat: NonZeroUsize,
    #[arg(long)]
    case: Option<String>,
    #[arg(long)]
    pub jobs: Option<usize>,
    /// Run a single method in this process for external profilers.
    #[arg(long,requires_all=["case","jobs"])]
    profile: Option<String>,
    #[arg(long, hide = true)]
    worker: Option<usize>,
}

pub type Case = (&'static str, usize, &'static str);

pub fn run(args: Args, cases: &[Case], columns: &str, sample: fn(Case)) {
    if let Some(id) = args.worker {
        return sample(cases[id]);
    }
    let exe = std::env::current_exe().unwrap();
    let mut matched = false;
    if args.profile.is_none() {
        println!("case,jobs,trial,method,edges,peak_kib,{columns}");
    }
    let mut start = 0;
    for group in cases.chunk_by(|a, b| (a.0, a.1) == (b.0, b.1)) {
        let (case, n, _) = group[0];
        let base = start;
        start += group.len();
        if args.case.as_deref().is_some_and(|s| s != case) || args.jobs.is_some_and(|v| v != n) {
            continue;
        }
        if let Some(method) = &args.profile {
            let selected = group
                .iter()
                .find(|c| c.2 == method)
                .expect("unknown method");
            for _ in 0..args.repeat.get() {
                sample(*selected);
            }
            return;
        }
        matched = true;
        let mut reference = None;
        for trial in 0..args.repeat.get() {
            for pos in 0..group.len() {
                let id = base + (trial + pos) % group.len();
                let method = cases[id].2;
                let out = Command::new(&exe)
                    .args(["--worker", &id.to_string(), "--jobs", &n.to_string()])
                    .output()
                    .unwrap();
                assert!(
                    out.status.success(),
                    "{case} {n} {method}: {}",
                    String::from_utf8_lossy(&out.stderr)
                );
                // A worker can append a deterministic graph snapshot after the metrics.
                let mut parts = out.stdout.splitn(2, |&b| b == b'\n');
                let metrics = std::str::from_utf8(parts.next().unwrap()).unwrap();
                assert_eq!(metrics.split(',').count(), 2 + columns.split(',').count());
                let snapshot = parts.next().unwrap();
                assert!(
                    reference
                        .get_or_insert_with(|| snapshot.to_vec())
                        .as_slice()
                        == snapshot,
                    "{case} {n} {method} mismatch"
                );
                println!("{case},{n},{},{method},{metrics}", trial + 1);
            }
        }
    }
    assert!(matched, "unknown workload");
}
pub fn kib(file: &str, key: &str) -> Option<usize> {
    std::fs::read_to_string(file)
        .ok()?
        .lines()
        .find_map(|line| line.strip_prefix(key))?
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}
pub fn field(n: Option<usize>) -> String {
    n.map(|x| x.to_string()).unwrap_or_default()
}

pub fn peak() -> String {
    field(kib("/proc/self/status", "VmHWM:"))
}
pub fn environment() -> std::collections::BTreeMap<String, String> {
    std::collections::BTreeMap::from([("PATH".to_owned(), "/usr/bin:/bin".to_owned())])
}
