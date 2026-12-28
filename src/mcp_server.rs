//! Non-interactive JSON MCP server front-end for Arbiter (JSON-RPC 2.0 over stdio).

use crate::resources::ResourceMode;
use crate::scheduler::{RunResources, Scheduler, SessionResources};
use serde::Deserialize;
use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::task::{Id, JoinSet};
use uuid::Uuid;

use serde_json::{json, Value};

use crate::audit::AuditLogger;
use crate::cli::execute_with_scheduler;
use crate::graph::{build_graph, format_plan, Actor, EdgeAction, EdgeKind, ExecutionGraph};
use crate::policy::PolicyEngine;

pub fn serialize_graph(graph: &ExecutionGraph) -> Value {
    let nodes: Vec<Value> = graph
        .nodes
        .iter()
        .map(|n| {
            json!({
                "id": n.id,
                "command": n.raw,
                "cwd": n.cwd,
                "actor": n.actor,
                "profile": n.profile,
                "reads": n.reads.iter().cloned().collect::<Vec<_>>(),
                "writes": n.writes.iter().cloned().collect::<Vec<_>>(),
                "serializes_on": n.serializes_on.iter().cloned().collect::<Vec<_>>(),
                "parallel_resources": n.parallel_resources.iter().cloned().collect::<Vec<_>>(),
                "display_resources": n.display_resources,
            })
        })
        .collect();

    let edges: Vec<Value> = graph
        .edges
        .iter()
        .map(|e| {
            json!({
                "src": e.src,
                "dst": e.dst,
                "kind": e.kind,
                "reason": e.reason,
                "shared_resources": e.shared_resources,
                "overridable": e.overridable,
                "resolved_action": e.resolved_action,
                "decided_by": e.decided_by,
                "decision_reason": e.decision_reason,
            })
        })
        .collect();

    json!({
        "nodes": nodes,
        "edges": edges,
    })
}

pub fn plan_commands(commands: &[String], cwd: Option<&str>) -> Result<Value, String> {
    let policy = PolicyEngine::new(cwd, None, None);
    let mut graph = build_graph(
        commands,
        cwd,
        None,
        Actor::Agent,
        Some(&policy.config.resources),
    )?;
    policy.apply_saved_rules(&mut graph);
    let serialized = serialize_graph(&graph);
    let edges_arr = serialized["edges"].as_array().cloned().unwrap_or_default();
    let ambiguous_edges: Vec<Value> = edges_arr
        .iter()
        .filter(|e| e["kind"] == "exclusion" && e["resolved_action"].is_null())
        .cloned()
        .collect();
    let conflicts: Vec<Value> = edges_arr
        .iter()
        .filter(|e| e["kind"] == "exclusion")
        .cloned()
        .collect();

    Ok(json!({
        "graph": serialized,
        "plan_text": format_plan(&graph)?,
        "ambiguous_edges": ambiguous_edges,
        "conflicts": conflicts,
    }))
}

#[derive(Deserialize)]
struct Decision {
    pair: [String; 2],
    action: EdgeAction,
    #[serde(default)]
    reason: String,
    #[serde(default)]
    permanent: bool,
}

#[derive(Deserialize)]
struct BatchArgs {
    commands: Vec<String>,
    cwd: Option<String>,
    audit_path: Option<String>,
    global_profile_path: Option<String>,
    jobs: Option<usize>,
    timeout_secs: Option<u32>,
    #[serde(default)]
    background: bool,
    #[serde(default)]
    decisions: Vec<Decision>,
}

struct Batch {
    critical: BTreeSet<String>,
    graph: ExecutionGraph,
    audit: AuditLogger,
    decision_ids: Vec<String>,
}

// Keep the Rust entry point compatible. MCP callers always have agent authority.
pub async fn run_batch(
    commands: &[String],
    decisions: Option<&[Value]>,
    _actor: Actor,
    jobs: Option<usize>,
    cwd: Option<&str>,
    audit_path: Option<&str>,
    global_profile_path: Option<&str>,
) -> Value {
    let decisions = match serde_json::from_value(json!(decisions.unwrap_or_default())) {
        Ok(d) => d,
        Err(e) => return json!({"ok":false,"error_code":"INVALID_DECISION","error":e.to_string()}),
    };
    let args = BatchArgs {
        commands: commands.to_vec(),
        decisions,
        jobs,
        cwd: cwd.map(String::from),
        audit_path: audit_path.map(String::from),
        global_profile_path: global_profile_path.map(String::from),
        background: false,
        timeout_secs: None,
    };
    match prepare(args) {
        Ok(batch) => {
            execute(
                batch,
                Arc::new(Scheduler::new(jobs, 2.0)),
                Uuid::new_v4().to_string(),
            )
            .await
        }
        Err(error) => error,
    }
}

fn prepare(args: BatchArgs) -> Result<Batch, Value> {
    let actor = Actor::Agent;
    let cwd = args.cwd.as_deref();
    let commands = &args.commands;
    let global_profile_path = args.global_profile_path;
    let audit_path = args.audit_path;
    let g_path = global_profile_path.map(PathBuf::from);
    let policy = PolicyEngine::new(cwd, g_path.as_deref(), None);
    let audit = AuditLogger::new(audit_path.map(PathBuf::from));

    let mut graph = match build_graph(commands, cwd, None, actor, Some(&policy.config.resources)) {
        Ok(g) => g,
        Err(e) => {
            return Err(json!({
                "ok": false,
                "error_code": "BUILD_GRAPH_ERROR",
                "error": e,
            }));
        }
    };
    policy.apply_saved_rules(&mut graph);

    let mut decision_audit_ids = Vec::new();
    for Decision {
        pair: [p0, p1],
        action,
        reason,
        permanent,
    } in args.decisions
    {
        let action_str = action.as_str();
        let reason = reason.as_str();
        let applied_edges = match policy.apply_decision(
            &mut graph,
            (&p0, &p1),
            action,
            actor,
            reason,
            permanent,
            None,
        ) {
            Ok(edges) => edges,
            Err(exc) => {
                audit.log_decision(
                    actor.as_str(),
                    &[p0, p1],
                    action_str,
                    reason,
                    Vec::new(),
                    permanent,
                    &format!("denied:{}", exc.code),
                );
                return Err(json!({
                    "ok": false,
                    "error_code": exc.code,
                    "error": exc.message,
                }));
            }
        };

        let edge_vals: Vec<Value> = applied_edges
            .iter()
            .map(|e| {
                json!({
                    "src": e.src,
                    "dst": e.dst,
                    "kind": match e.kind {
                        EdgeKind::Precedence => "precedence",
                        EdgeKind::Exclusion => "exclusion",
                    },
                    "shared_resources": e.shared_resources,
                })
            })
            .collect();

        let aid = audit.log_decision(
            actor.as_str(),
            &[p0, p1],
            action_str,
            reason,
            edge_vals,
            permanent,
            "applied",
        );
        decision_audit_ids.push(aid);
    }

    let critical = graph
        .nodes
        .iter()
        .flat_map(|node| &node.serializes_on)
        .filter(|key| {
            policy
                .config
                .resources
                .get(*key)
                .is_some_and(|spec| spec.critical && spec.mode == ResourceMode::Serial)
        })
        .cloned()
        .collect();
    Ok(Batch {
        critical,
        graph,
        audit,
        decision_ids: decision_audit_ids,
    })
}

async fn execute(batch: Batch, scheduler: Arc<Scheduler>, run_id: String) -> Value {
    let Batch {
        graph,
        audit,
        decision_ids: mut decision_audit_ids,
        ..
    } = batch;
    let (results, warnings, mut job_audit_ids) =
        match execute_with_scheduler(&graph, &audit, scheduler, false, Actor::Agent, false).await {
            Ok(r) => r,
            Err(e) => {
                return json!({
                    "ok": false,
                    "run_id":run_id,"error_code": "EXECUTION_ERROR",
                    "error": e,
                });
            }
        };

    let succeeded = results.values().filter(|r| r.exit_code == 0).count();
    let failed = results.values().filter(|r| r.exit_code != 0).count();

    let mut res_map = serde_json::Map::new();
    let mut logs_map = serde_json::Map::new();
    for (jid, res) in &results {
        let rounded_dur = (res.duration_s() * 10000.0).round() / 10000.0;
        res_map.insert(
            jid.clone(),
            json!({
                "job_id": res.job_id,
                "command": res.command,
                "exit_code": res.exit_code,
                "duration_s": rounded_dur,
                "cancelled": res.cancelled, "error":res.error,
            }),
        );
        logs_map.insert(jid.clone(), json!(res.output));
    }

    decision_audit_ids.append(&mut job_audit_ids);

    json!({
        "ok": failed == 0, "run_id":run_id,
        "summary": {
            "total": graph.nodes.len(),
            "succeeded": succeeded,
            "failed": failed,
        },
        "results": res_map,
        "logs": logs_map,
        "audit_ids": decision_audit_ids,
        "collision_warnings": warnings,
    })
}

pub fn get_audit(limit: usize) -> Value {
    let audit = AuditLogger::new(None);
    json!({ "records": audit.read_records(limit) })
}

fn tool_definitions() -> Value {
    json!([
        {
            "name": "plan_commands",
            "description": "Build the dependency/conflict graph and execution plan without running.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "commands": { "type": "array", "minItems":1, "items": { "type": "string" } },
                    "cwd": { "type": "string" }
                },
                "required": ["commands"]
            }
        },
        {
            "name": "run_batch",
            "description": "Validate decisions against policy and execute commands non-interactively.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "commands": { "type": "array", "minItems":1, "items": { "type": "string" } },
                    "decisions": { "type": "array", "items": {
                        "type":"object", "required":["pair","action"],
                        "properties":{
                            "pair":{"type":"array","minItems":2,"maxItems":2,"items":{"type":"string"}},
                            "action":{"enum":["parallel","serial"]},
                            "reason":{"type":"string","description":"Required by agent policy."},
                            "permanent":{"type":"boolean","default":false}
                        }
                    } },
                    "background": {"type":"boolean","default":false},
                    "timeout_secs":{"type":"integer","minimum":1,"maximum":u32::MAX,"description":"Time limit per command, starting at execution."},
                    "jobs": { "type": "integer","minimum":1 },
                    "cwd": { "type": "string" },
                    "audit_path": { "type": "string" },
                    "global_profile_path": { "type": "string" }
                },
                "required": ["commands"]
            }
        },
        {
            "name": "get_status",
            "description": "Return live or completed job statuses. Defaults to the latest run.",
            "inputSchema": { "type": "object", "properties": {"run_id":{"type":"string"}} }
        },
        {
            "name": "get_logs",
            "description": "Return buffered stdout/stderr lines for a given job_id.",
            "inputSchema": {
                "type": "object",
                "properties": { "run_id":{"type":"string"}, "job_id": { "type": "string" } },
                "required": ["job_id"]
            }
        },
        {
            "name":"cancel_run",
            "description":"Request cancellation of queued and running jobs.",
            "inputSchema":{"type":"object","properties":{"run_id":{"type":"string"}},"required":["run_id"]}
        },
        {
            "name": "get_audit",
            "description": "Return recent audit log entries.",
            "inputSchema": {
                "type": "object",
                "properties": { "limit": { "type": "integer", "default": 50 } }
            }
        }
    ])
}

// The stdio loop owns the registry in submission order. Only the scheduler's
// live snapshots are shared with worker tasks.
struct Run {
    id: String,
    request: Value,
    background: bool,
    scheduler: Arc<Scheduler>,
    task: Option<Id>,
    outcome: Option<Value>,
}

#[derive(Default)]
struct Server {
    resources: Arc<SessionResources>,
    runs: Vec<Run>,
    tasks: JoinSet<Value>,
}

fn error(id: &Value, code: i32, message: impl AsRef<str>) -> Value {
    json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message.as_ref()}})
}

fn tool_response(id: &Value, data: Value) -> Value {
    json!({"jsonrpc":"2.0","id":id,"result":{
        "isError":data["ok"] == false,
        "content":[{"type":"text","text":data.to_string()}],
        "structuredContent":data
    }})
}

impl Server {
    fn call(&mut self, id: &Value, params: &Value) -> Option<Value> {
        let invalid = |msg: &str| Some(error(id, -32602, msg));
        let Some(name) = params["name"].as_str() else {
            return invalid("Missing tool name");
        };
        let args = params
            .get("arguments")
            .cloned()
            .unwrap_or_else(|| json!({}));
        if !args.is_object() {
            return invalid("Expected arguments object");
        }
        let result = match name {
            "run_batch" | "plan_commands" => {
                let args: BatchArgs = match serde_json::from_value(args) {
                    Ok(a) => a,
                    Err(e) => return invalid(&e.to_string()),
                };
                if args.commands.is_empty()
                    || args
                        .jobs
                        .is_some_and(|n| n == 0 || n > tokio::sync::Semaphore::MAX_PERMITS)
                    || args.timeout_secs == Some(0)
                {
                    return invalid("Expected nonempty commands and positive jobs and timeout_secs within range");
                }
                if name == "plan_commands" {
                    plan_commands(&args.commands, args.cwd.as_deref()).unwrap_or_else(
                        |e| json!({"ok":false,"error_code":"BUILD_GRAPH_ERROR","error":e}),
                    )
                } else {
                    let background = args.background;
                    let mut scheduler = Scheduler::new(args.jobs, 0.5);
                    scheduler.command_timeout =
                        args.timeout_secs.map(|s| Duration::from_secs(s.into()));
                    let mut batch = match prepare(args) {
                        Ok(b) => b,
                        Err(e) => return Some(tool_response(id, e)),
                    };
                    let run_uuid = Uuid::new_v4();
                    scheduler.run_resources = Some(Arc::new(RunResources {
                        session: self.resources.clone(),
                        id: run_uuid,
                        critical: std::mem::take(&mut batch.critical),
                    }));
                    scheduler.initialize_jobs(&batch.graph.nodes);
                    let scheduler = Arc::new(scheduler);
                    let run_id = run_uuid.to_string();
                    let task = self
                        .tasks
                        .spawn(execute(batch, scheduler.clone(), run_id.clone()));
                    self.runs.push(Run {
                        id: run_id.clone(),
                        request: id.clone(),
                        background,
                        scheduler,
                        task: Some(task.id()),
                        outcome: None,
                    });
                    if !background {
                        return None;
                    }
                    json!({"ok":true,"run_id":run_id})
                }
            }
            "get_status" | "get_logs" | "cancel_run" => {
                let run = match args.get("run_id") {
                    Some(Value::String(key)) if !key.is_empty() => {
                        self.runs.iter().find(|r| r.id == *key)
                    }
                    None if name != "cancel_run" => self.runs.last(),
                    _ => return invalid("Expected run_id string"),
                };
                let job = args["job_id"].as_str().filter(|s| !s.is_empty());
                if name == "get_logs" && job.is_none() {
                    return invalid("Expected job_id string");
                }
                let Some(run) = run else {
                    if name == "get_status" && args.get("run_id").is_none() {
                        return Some(tool_response(id, json!({"statuses":{}})));
                    }
                    return Some(tool_response(
                        id,
                        json!({"ok":false,"error":"Unknown run_id"}),
                    ));
                };
                match name {
                    "get_status" => {
                        let statuses = run.scheduler.statuses.lock().unwrap();
                        json!({"run_id":run.id,"statuses":*statuses,"finished":run.task.is_none(),"outcome":run.outcome})
                    }
                    "get_logs" => {
                        let job = job.unwrap();
                        let logs = run.scheduler.logs.lock().unwrap();
                        match logs.get(job) {
                            Some(lines) => {
                                json!({"ok":true,"run_id":run.id,"job_id":job,"lines":lines})
                            }
                            None => json!({"ok":false,"error":format!("Unknown job_id: {job}")}),
                        }
                    }
                    _ => {
                        if run.task.is_some() {
                            run.scheduler.cancel_all()
                        }
                        json!({"ok":true,"run_id":run.id,"cancellation_requested":run.task.is_some()})
                    }
                }
            }
            "get_audit" => {
                let limit = match args.get("limit") {
                    None => 50,
                    Some(v) => match v.as_u64() {
                        Some(n) => n as usize,
                        None => return invalid("Expected nonnegative integer limit"),
                    },
                };
                get_audit(limit)
            }
            _ => return Some(error(id, -32601, format!("Unknown tool: {name}"))),
        };
        Some(tool_response(id, result))
    }

    fn dispatch(&mut self, line: &str) -> Option<Value> {
        let req: Value = match serde_json::from_str(line) {
            Ok(v) => v,
            Err(e) => return Some(error(&Value::Null, -32700, e.to_string())),
        };
        let id = &req["id"];
        let params = &req["params"];
        if req["jsonrpc"] != "2.0"
            || !req["method"].is_string()
            || !(id.is_null() || id.is_string() || id.is_number())
        {
            return Some(error(&Value::Null, -32600, "Invalid Request"));
        }
        let method = req["method"].as_str().unwrap();
        if req.get("id").is_none() {
            if method == "notifications/cancelled" {
                if let Some(request) = params.get("requestId") {
                    if let Some(run) = self
                        .runs
                        .iter()
                        .rev()
                        .find(|r| r.task.is_some() && r.request == *request)
                    {
                        run.scheduler.cancel_all();
                    }
                }
            }
            // Includes notifications/initialized.
            return None;
        }
        if req.get("params").is_some() && !params.is_object() {
            return Some(error(id, -32602, "Expected params object"));
        }
        let result = match method {
            "initialize" => {
                json!({"protocolVersion":"2024-11-05","capabilities":{"tools":{}},"serverInfo":{"name":"arbiter","version":env!("CARGO_PKG_VERSION")}})
            }
            "ping" => json!({}),
            "tools/list" => json!({"tools":tool_definitions()}),
            "tools/call" => return self.call(id, params),
            _ => return Some(error(id, -32601, format!("Method not found: {method}"))),
        };
        Some(json!({"jsonrpc":"2.0","id":id,"result":result}))
    }

    fn finish(&mut self, joined: Result<(Id, Value), tokio::task::JoinError>) -> Option<Value> {
        let (task, mut data) =
            joined.unwrap_or_else(|e| (e.id(), json!({"ok":false,"error":e.to_string()})));
        let run = self.runs.iter_mut().find(|r| r.task == Some(task))?;
        run.task = None;
        data["run_id"] = json!(run.id);
        let response = (!run.background).then(|| tool_response(&run.request, data.clone()));
        // Logs remain available through the scheduler, without storing a second copy.
        data.as_object_mut().unwrap().remove("logs");
        run.outcome = Some(data);
        response
    }
}

pub async fn run_mcp_stdio() {
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let mut stdout = tokio::io::stdout();
    let mut server = Server::default();
    let mut eof = false;
    while !eof || !server.tasks.is_empty() {
        let response = tokio::select! {
            line = lines.next_line(), if !eof => match line {
                Ok(Some(line)) => server.dispatch(&line),
                _ => {
                    eof = true;
                    for run in &server.runs {
                        if run.background && run.task.is_some() {
                            run.scheduler.cancel_all();
                        }
                    }
                    continue
                }
            },
            Some(joined) = server.tasks.join_next_with_id(), if !server.tasks.is_empty() => {
                server.finish(joined)
            }
        };
        if let Some(response) = response {
            if stdout
                .write_all(format!("{response}\n").as_bytes())
                .await
                .is_err()
                || stdout.flush().await.is_err()
            {
                for run in &server.runs {
                    run.scheduler.cancel_all()
                }
                while server.tasks.join_next().await.is_some() {}
                break;
            }
        }
    }
}
