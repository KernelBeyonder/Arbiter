//! Compare the original planner with the public production entry point.
//! Each worker builds one graph, then serializes it outside the timed section.
use arbiter::graph::{bench::build_graph_all_pairs, build_graph, Actor, ExecutionGraph};
use clap::Parser;
mod support;
#[path = "support/workloads.rs"]
mod workloads;
use std::{collections::BTreeMap, time::Instant};
use workloads::command;
const CASES: &[(&str, usize)] = &[
    ("pairs", 2),
    ("pairs", 5),
    ("pairs", 10),
    ("pairs", 25),
    ("pairs", 50),
    ("no-src", 1000),
    ("no-dst", 1000),
    ("few-src", 1000),
    ("few-dst", 1000),
    ("late-src", 1000),
    ("reversed", 1000),
    ("duplicates", 128),
    ("independent", 1000),
    ("pairs", 1000),
    ("hot", 1000),
    ("readers", 1000),
    ("mixed", 1000),
    ("overlap", 1000),
    ("dense", 250),
    ("dense4", 250),
    ("cargo-disjoint", 250),
    ("cargo-readers", 250),
    ("cargo-partial", 250),
    ("cargo-shared", 250),
    ("profiles", 120),
    ("pairs", 10000),
];

// Each worker prints timings and then an exact, deterministic representation
// for the parent to compare. Neither serialization nor validation is timed.
fn snapshot(graph: &ExecutionGraph) -> Vec<u8> {
    let ids: BTreeMap<_, _> = graph.node_map.iter().collect();
    let nodes: Vec<_> = graph
        .nodes
        .iter()
        .map(|n| (&n.id, n.index, &n.raw))
        .collect();
    serde_json::to_vec(&(ids, nodes, &graph.edges)).unwrap()
}

fn sample((case, n, method): support::Case) {
    let commands: Vec<_> = (0..n).map(|i| command(case, i, n)).collect();
    let env = support::environment();
    let planner = if method == "original" {
        build_graph_all_pairs
    } else {
        build_graph
    };
    let start = Instant::now();
    let graph = planner(&commands, Some("/tmp"), Some(&env), Actor::Human, None).unwrap();
    let elapsed = start.elapsed();
    println!(
        "{},{},{}",
        graph.edges.len(),
        support::peak(),
        elapsed.as_nanos()
    );
    std::io::Write::write_all(&mut std::io::stdout(), &snapshot(&graph)).unwrap();
}
fn main() {
    let cases: Vec<_> = CASES
        .iter()
        .flat_map(|&(case, n)| [(case, n, "original"), (case, n, "production")])
        .collect();
    support::run(support::Args::parse(), &cases, "total_ns", sample);
}
