use arbiter::audit::AuditLogger;
use arbiter::graph::{build_graph, Actor, EdgeAction};
use arbiter::mcp_server::{plan_commands, run_batch};
use arbiter::policy::{load_policy, PolicyEngine};
use serde_json::json;
use tempfile::TempDir;

#[test]
fn test_agent_cannot_override_precedence_or_critical_or_persist() {
    let tmp = TempDir::new().unwrap();
    let cwd = tmp.path().to_string_lossy().into_owned();
    let profile_path = tmp.path().join("profiles.toml");
    let policy = PolicyEngine::new(Some(&cwd), Some(&profile_path), None);

    // 1. Precedence locked
    let mut g_prec = build_graph(
        &[
            "sudo apt update".to_string(),
            "sudo apt upgrade -y".to_string(),
        ],
        Some(&cwd),
        None,
        Actor::Human,
        None,
    )
    .unwrap();
    let err1 = policy
        .apply_decision(
            &mut g_prec,
            ("sudo apt update", "sudo apt upgrade -y"),
            EdgeAction::Parallel,
            Actor::Agent,
            "try parallel",
            false,
            None,
        )
        .unwrap_err();
    assert_eq!(err1.code, "PRECEDENCE_LOCKED");

    // 2. Critical resource locked for agent
    let mut g_crit = build_graph(
        &[
            "echo a --resources=dpkg".to_string(),
            "echo b --resources=dpkg".to_string(),
        ],
        Some(&cwd),
        None,
        Actor::Human,
        None,
    )
    .unwrap();
    let err2 = policy
        .apply_decision(
            &mut g_crit,
            ("j1", "j2"),
            EdgeAction::Parallel,
            Actor::Agent,
            "try critical",
            false,
            None,
        )
        .unwrap_err();
    assert_eq!(err2.code, "CRITICAL_RESOURCE_LOCKED");

    // 3. Permanent write denied for agent
    let mut g_excl = build_graph(
        &[
            "echo a --resources=fs:./dist".to_string(),
            "echo b --resources=fs:./dist".to_string(),
        ],
        Some(&cwd),
        None,
        Actor::Human,
        None,
    )
    .unwrap();
    let err3 = policy
        .apply_decision(
            &mut g_excl,
            ("j1", "j2"),
            EdgeAction::Parallel,
            Actor::Agent,
            "persist attempt",
            true,
            None,
        )
        .unwrap_err();
    assert_eq!(err3.code, "POLICY_DENIED");
}

#[test]
fn test_human_can_persist_allow_rule_and_reload() {
    let tmp = TempDir::new().unwrap();
    let cwd = tmp.path().to_string_lossy().into_owned();
    let profile_path = tmp.path().join("profiles.toml");
    let policy = PolicyEngine::new(Some(&cwd), Some(&profile_path), None);

    let mut g = build_graph(
        &[
            "echo a --resources=fs:./dist".to_string(),
            "echo b --resources=fs:./dist".to_string(),
        ],
        Some(&cwd),
        None,
        Actor::Human,
        None,
    )
    .unwrap();

    policy
        .apply_decision(
            &mut g,
            (
                "echo a --resources=fs:./dist",
                "echo b --resources=fs:./dist",
            ),
            EdgeAction::Parallel,
            Actor::Human,
            "separate outputs",
            true,
            Some(&profile_path),
        )
        .unwrap();

    assert!(profile_path.exists());
    let reloaded = load_policy(Some(&cwd), Some(&profile_path), None);
    assert_eq!(reloaded.allow.len(), 1);
    assert_eq!(reloaded.allow[0].decided_by, "human");
}

#[tokio::test]
async fn test_mcp_plan_and_run_batch() {
    let tmp = TempDir::new().unwrap();
    let cwd = tmp.path().to_string_lossy().into_owned();

    let plan = plan_commands(
        &[
            "echo hello --resources=cpu".to_string(),
            "echo world --resources=cpu".to_string(),
        ],
        Some(&cwd),
    )
    .unwrap();
    assert_eq!(plan["graph"]["nodes"].as_array().unwrap().len(), 2);
    assert_eq!(plan["ambiguous_edges"].as_array().unwrap().len(), 0);

    let audit_path = tmp.path().join("audit.jsonl");
    let audit_str = audit_path.to_string_lossy().into_owned();

    let denied = run_batch(
        &[
            "sudo apt update".to_string(),
            "sudo apt upgrade -y".to_string(),
        ],
        Some(&[json!({
            "pair": ["sudo apt update", "sudo apt upgrade -y"],
            "action": "parallel",
            "reason": "speedup",
        })]),
        Actor::Agent,
        None,
        Some(&cwd),
        Some(&audit_str),
        None,
    )
    .await;
    assert_eq!(denied["ok"], false);
    assert_eq!(denied["error_code"], "PRECEDENCE_LOCKED");

    let res = run_batch(
        &[
            "echo mcp1 --resources=cpu".to_string(),
            "echo mcp2 --resources=cpu".to_string(),
        ],
        None,
        Actor::Agent,
        None,
        Some(&cwd),
        Some(&audit_str),
        None,
    )
    .await;
    assert_eq!(res["ok"], true);
    assert_eq!(res["summary"]["succeeded"], 2);
    assert!(res["logs"]["j1"][0].as_str().unwrap().contains("mcp1"));

    let records = AuditLogger::new(Some(audit_path)).read_records(50);
    assert!(records.len() >= 3);
}

use serde_json::Value;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdout, Command};

struct Client {
    child: Child,
    responses: tokio::io::Lines<BufReader<ChildStdout>>,
    _dir: TempDir,
}

impl Client {
    fn new() -> Self {
        let dir = TempDir::new().unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_arbiter-mcp"))
            .current_dir(dir.path())
            .env("XDG_STATE_HOME", dir.path())
            .env("XDG_CONFIG_HOME", dir.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let responses = BufReader::new(child.stdout.take().unwrap()).lines();
        Self {
            child,
            responses,
            _dir: dir,
        }
    }
    async fn send(&mut self, msg: Value) {
        self.child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(format!("{msg}\n").as_bytes())
            .await
            .unwrap();
    }
    async fn read(&mut self) -> Value {
        let line = tokio::time::timeout(Duration::from_secs(6), self.responses.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        serde_json::from_str(&line).unwrap()
    }
    async fn call(&mut self, name: &str, args: Value) -> Value {
        self.send(json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":name,"arguments":args}})).await;
        let response = self.read().await;
        assert_eq!(response["id"], 1, "{response}");
        response
    }
}

#[tokio::test]
async fn mcp_forces_agent_and_distinguishes_protocol_errors() {
    let mut c = Client::new();
    c.send(json!({"jsonrpc":"2.0","method":"notifications/initialized"}))
        .await;
    let plan = c.call("plan_commands", json!({"commands":["true"]})).await;
    assert_eq!(
        plan["result"]["structuredContent"]["graph"]["nodes"][0]["actor"],
        "agent"
    );
    for (permanent, code) in [(false, "CRITICAL_RESOURCE_LOCKED"), (true, "POLICY_DENIED")] {
        let response=c.call("run_batch",json!({"actor":"human","commands":["echo a --resources=dpkg","echo b --resources=dpkg"],"decisions":[{"pair":["j1","j2"],"action":"parallel","reason":"test","permanent":permanent}]})).await;
        let result = &response["result"];
        assert_eq!(result["isError"], true);
        assert_eq!(result["structuredContent"]["error_code"], code);
        assert!(result["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains(code));
    }
    assert_eq!(
        c.call("run_batch", json!({"commands":[42]})).await["error"]["code"],
        -32602
    );
    assert_eq!(c.call("missing", json!({})).await["error"]["code"], -32601);
    assert_eq!(
        c.call("plan_commands", json!({"commands":["echo '"]}))
            .await["result"]["isError"],
        true
    );
    assert_eq!(
        c.call("run_batch", json!({"commands":["false"]})).await["result"]["isError"],
        true
    );
}

#[tokio::test]
async fn mcp_timeout_reaps_process_and_reports_reason() {
    let mut c = Client::new();
    let response = c
        .call(
            "run_batch",
            json!({"commands":["sleep 30"],"timeout_secs":1}),
        )
        .await;
    let data = &response["result"]["structuredContent"];
    assert_eq!(response["result"]["isError"], true);
    assert_eq!(data["results"]["j1"]["cancelled"], true);
    assert!(data["results"]["j1"]["error"]
        .as_str()
        .unwrap()
        .contains("timeout"));
    assert!(data["logs"]["j1"][0].as_str().unwrap().contains("timeout"));
    let status = c.call("get_status", json!({})).await;
    let latest = &status["result"]["structuredContent"];
    assert_eq!(latest["run_id"], data["run_id"]);
    let pid = latest["statuses"]["j1"]["pid"].as_i64().unwrap();
    assert!(!std::path::Path::new(&format!("/proc/{pid}")).exists());
}

#[tokio::test]
async fn mcp_live_logs_and_cancellation_are_isolated_by_run() {
    let mut c = Client::new();
    let start = c
        .call(
            "run_batch",
            json!({"commands":["echo ready && sleep 30"],"background":true}),
        )
        .await;
    let id = start["result"]["structuredContent"]["run_id"]
        .as_str()
        .unwrap();
    let other = c
        .call("run_batch", json!({"commands":["echo other"]}))
        .await;
    assert_ne!(other["result"]["structuredContent"]["run_id"], id);
    let latest = c.call("get_logs", json!({"job_id":"j1"})).await;
    assert_eq!(latest["result"]["structuredContent"]["lines"][0], "other");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let logs = c.call("get_logs", json!({"run_id":id,"job_id":"j1"})).await;
            if logs["result"]["structuredContent"]["lines"][0] == "ready" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let status = c.call("get_status", json!({"run_id":id})).await;
        assert_eq!(
            status["result"]["structuredContent"]["statuses"]["j1"]["state"],
            "running"
        );
        let cancel = c.call("cancel_run", json!({"run_id":id})).await;
        assert_eq!(
            cancel["result"]["structuredContent"]["cancellation_requested"],
            true
        );
        loop {
            let status = c.call("get_status", json!({"run_id":id})).await;
            let data = &status["result"]["structuredContent"];
            if data["finished"] == true {
                assert_eq!(data["statuses"]["j1"]["state"], "cancelled");
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn foreground_request_accepts_cancellation_notification() {
    let mut c = Client::new();
    c.send(json!({"jsonrpc":"2.0","id":"batch","method":"tools/call","params":{"name":"run_batch","arguments":{"commands":["sleep 30"]}}})).await;
    let status = c.call("get_status", json!({})).await;
    assert!(status["result"]["structuredContent"]["run_id"].is_string());
    c.send(
        json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":"batch"}}),
    )
    .await;
    let response = c.read().await;
    assert_eq!(response["id"], "batch");
    assert_eq!(
        response["result"]["structuredContent"]["results"]["j1"]["cancelled"],
        true
    );
}

impl Client {
    async fn start_job(&mut self, command: &str) -> String {
        let reply = self
            .call(
                "run_batch",
                json!({"commands":[command],"background":true,"timeout_secs":10}),
            )
            .await;
        reply["result"]["structuredContent"]["run_id"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    async fn job(&mut self, id: &str, jid: &str) -> Value {
        let mut reply = self.call("get_status", json!({"run_id":id})).await;
        reply["result"]["structuredContent"]["statuses"][jid].take()
    }

    async fn wait_job(&mut self, id: &str, jid: &str, state: &str) -> Value {
        tokio::time::timeout(Duration::from_secs(4), async {
            loop {
                let job = self.job(id, jid).await;
                if job["state"] == state && (state != "running" || job["pid"].is_number()) {
                    return job;
                }
                assert!(job["exit_code"].is_null(), "expected {state}, got {job}");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    }
}

#[tokio::test]
async fn critical_resource_is_exclusive_across_mcp_runs() {
    let mut c = Client::new();
    let owner = c.start_job("sleep 8 --resources=dpkg").await;
    c.wait_job(&owner, "j1", "running").await;
    let queued = c.start_job("echo queued --resources=apt-lists,dpkg").await;
    assert!(c.wait_job(&queued, "j1", "waiting").await["pid"].is_null());
    let independent = c
        .call(
            "run_batch",
            json!({"commands":["echo independent --resources=apt-lists"]}),
        )
        .await;
    assert_eq!(
        independent["result"]["structuredContent"]["logs"]["j1"][0],
        "independent"
    );
    c.call("cancel_run", json!({"run_id":queued})).await;
    assert!(c.wait_job(&queued, "j1", "cancelled").await["pid"].is_null());
    assert_eq!(c.job(&owner, "j1").await["state"], "running");

    let next = c.start_job("echo next --resources=dpkg").await;
    c.wait_job(&next, "j1", "waiting").await;
    c.call("cancel_run", json!({"run_id":owner})).await;
    c.wait_job(&next, "j1", "done").await;
    assert_eq!(c.job(&owner, "j1").await["state"], "cancelled");
}

#[tokio::test]
async fn saved_parallel_pair_keeps_custom_critical_resource_until_both_exit() {
    let mut c = Client::new();
    std::fs::write(
        c._dir.path().join("async.toml"),
        r#"
[resources.device]
critical = true
mode = "serial"

[[allow]]
pair = ["sleep 8 --resources=device", "echo allowed --resources=device"]
decided_by = "human"
"#,
    )
    .unwrap();
    let reply = c
        .call(
            "run_batch",
            json!({
                "commands":["sleep 8 --resources=device", "echo allowed --resources=device"],
                "background":true, "jobs":2
            }),
        )
        .await;
    let owner = reply["result"]["structuredContent"]["run_id"]
        .as_str()
        .unwrap();
    c.wait_job(owner, "j1", "running").await;
    c.wait_job(owner, "j2", "done").await;
    let other = c.start_job("echo outside --resources=device").await;
    c.wait_job(&other, "j1", "waiting").await;
    c.call("cancel_run", json!({"run_id":owner})).await;
    c.wait_job(&other, "j1", "done").await;
}
