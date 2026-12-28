use arbiter::graph::{build_graph, format_plan, Actor};
use clap::Parser;
mod support;
#[path = "support/workloads.rs"]
mod workloads;
use std::time::Instant;

const CASES: &[(&str, usize)] = &[
    ("independent", 1000),
    ("pairs", 1000),
    ("hot", 1000),
    ("dense", 250),
    ("pairs", 5000),
    ("independent", 10000),
    ("pairs", 10000),
];

fn main() {
    let cases: Vec<_> = CASES
        .iter()
        .map(|&(case, n)| (case, n, "production"))
        .collect();
    support::run(
        support::Args::parse(),
        &cases,
        "all_pairs,build_ns,sort_ns,pred_ns,audit_scan_ns,cli_ns,json_ns,json_bytes",
        measure,
    );
}
fn measure((mode, n, _): support::Case) {
    let expected = match mode {
        "independent" => 0,
        "pairs" => n / 2,
        "hot" => 4950,
        "dense" => n * (n - 1) / 2,
        _ => unreachable!(),
    };
    let cmds: Vec<_> = (0..n).map(|i| workloads::command(mode, i, n)).collect();
    let env = support::environment();
    let start = Instant::now();
    let g = build_graph(&cmds, Some("/tmp"), Some(&env), Actor::Human, None).unwrap();
    let build = start.elapsed();
    assert_eq!(g.edges.len(), expected);
    assert_eq!(
        g.nodes.iter().map(|v| v.serializes_on.len()).sum::<usize>(),
        n
    );
    let t = Instant::now();
    let ordered = g.topo_sort().unwrap();
    let sort = t.elapsed();
    assert!(ordered.iter().enumerate().all(|(i, j)| i == j.index));
    let t = Instant::now();
    let count: usize = ordered
        .iter()
        .map(|j| g.precedence_preds(&j.id).len() + g.blocking_exclusion_preds(&j.id).len())
        .sum();
    let pred = t.elapsed();
    assert_eq!(count, expected);
    let t = Instant::now();
    let count: usize = ordered
        .iter()
        .map(|j| {
            g.edges
                .iter()
                .filter(|e| e.src == j.id || e.dst == j.id)
                .count()
        })
        .sum();
    let audit = t.elapsed();
    assert_eq!(count, expected * 2);
    let t = Instant::now();
    let plan = format_plan(&g).unwrap();
    let cli = t.elapsed();
    assert!(!plan.is_empty());
    let t = Instant::now();
    let out = serde_json::to_string(&arbiter::mcp_server::serialize_graph(&g)).unwrap();
    let json = t.elapsed();
    let peak = support::peak();
    println!(
        "{expected},{peak},{},{},{},{},{},{},{},{}",
        n * (n - 1) / 2,
        build.as_nanos(),
        sort.as_nanos(),
        pred.as_nanos(),
        audit.as_nanos(),
        cli.as_nanos(),
        json.as_nanos(),
        out.len()
    );
}
