//! Actual scheduler execution, CLI audit payload construction and MCP serialization.
mod support;
#[path = "support/workloads.rs"]
mod workloads;
use arbiter::{
    cli::benchmark_audit_edges,
    graph::{build_graph, Actor},
    scheduler::Scheduler,
};
use clap::Parser;
use std::{hint::black_box, time::Instant};

fn main() {
    let mut cases = Vec::new();
    for case in ["independent", "pairs", "dense"] {
        cases.push((case, 16, "scheduler"));
        let n = if case == "dense" { 250 } else { 1000 };
        cases.extend([(case, n, "audit"), (case, n, "serialization")]);
    }
    support::run(support::Args::parse(), &cases, "total_ns", sample);
}

fn sample((case, n, method): support::Case) {
    let cmds: Vec<_> = (0..n).map(|i| workloads::command(case, i, n)).collect();
    let graph = build_graph(
        &cmds,
        Some("/tmp"),
        Some(&support::environment()),
        Actor::Human,
        None,
    )
    .unwrap();
    let elapsed = match method {
        "scheduler" => {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            let scheduler = Scheduler::new(Some(4), 2.0);
            let start = Instant::now();
            let results = runtime
                .block_on(scheduler.run(&graph, None, None, None, None))
                .unwrap();
            let elapsed = start.elapsed();
            assert_eq!(results.len(), n);
            assert!(results.values().all(|r| r.exit_code == 0 && !r.cancelled));
            elapsed
        }
        "audit" => {
            let start = Instant::now();
            let count: usize = graph
                .nodes
                .iter()
                .map(|node| black_box(benchmark_audit_edges(&graph, &node.id)).len())
                .sum();
            let elapsed = start.elapsed();
            assert_eq!(count, 2 * graph.edges.len());
            elapsed
        }
        "serialization" => {
            let start = Instant::now();
            let data = serde_json::to_vec(&arbiter::mcp_server::serialize_graph(&graph)).unwrap();
            let elapsed = start.elapsed();
            assert!(!data.is_empty());
            elapsed
        }
        _ => unreachable!(),
    };
    println!(
        "{},{},{}",
        graph.edges.len(),
        support::peak(),
        elapsed.as_nanos()
    );
}
