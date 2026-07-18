//! A small [Model Context Protocol](https://modelcontextprotocol.io) server that exposes
//! jest-companion over stdio, so MCP clients (like Claude) can run tests through a tool
//! call instead of shelling out to the CLI.
//!
//! The actual test running still happens exactly like the one-shot CLI: the HTTP server in
//! `main.rs` waits for the Studio plugin to poll, hands it the requested options, and
//! collects the output. The difference is that in MCP mode we keep the HTTP server alive
//! across many runs and route each run through the shared machine-local broker rather than
//! printing it and exiting the process.

use crate::{
    broker::{BrokerClient, BrokerRunRequest, BrokerRunResponse},
    cli::Cli,
    config::Config,
};
use log::{debug, warn};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{collections::HashMap, sync::Arc};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::{sync::Mutex, task::JoinHandle};

/// Run the MCP stdio loop until stdin closes (the client disconnects).
pub async fn serve(broker: Arc<BrokerClient>, cli: Arc<Cli>) -> anyhow::Result<()> {
    serve_io(tokio::io::stdin(), tokio::io::stdout(), broker, cli).await
}

/// The actual serve loop, generic over the transport so tests can drive it in-memory.
async fn serve_io<R, W>(
    reader: R,
    writer: W,
    broker: Arc<BrokerClient>,
    cli: Arc<Cli>,
) -> anyhow::Result<()>
where
    R: tokio::io::AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let mut lines = BufReader::new(reader).lines();

    // Requests are handled concurrently (below), so responses funnel through a channel to a
    // single writer task that owns stdout, one line at a time.
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Value>();
    tokio::spawn(async move {
        let mut stdout = writer;
        while let Some(response) = rx.recv().await {
            let mut out = match serde_json::to_string(&response) {
                Ok(out) => out,
                Err(e) => {
                    warn!("Failed to serialize JSON-RPC response: {e}");
                    continue;
                }
            };
            out.push('\n');
            if stdout.write_all(out.as_bytes()).await.is_err() {
                return;
            }
            let _ = stdout.flush().await;
        }
    });

    debug!("MCP server ready on stdio");
    let in_flight = Arc::new(Mutex::new(HashMap::<String, JoinHandle<()>>::new()));

    while let Some(line) = lines.next_line().await? {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }

        let msg: Value = match serde_json::from_str(line) {
            Ok(v) => v,
            Err(e) => {
                warn!("Ignoring invalid JSON-RPC message: {e}");
                continue;
            }
        };

        {
            let mut tasks = in_flight.lock().await;
            tasks.retain(|_, task| !task.is_finished());
        }

        if msg.get("method").and_then(Value::as_str) == Some("notifications/cancelled") {
            if let Some(key) = msg
                .get("params")
                .and_then(|params| params.get("requestId"))
                .and_then(request_key)
                && let Some(task) = in_flight.lock().await.remove(&key)
            {
                // Dropping the broker submission closes its waiter. The broker sweeper removes
                // cancelled queued/active work and immediately promotes the next live request.
                task.abort();
            }
            continue;
        }

        // Handle each request on its own task. MCP clients multiplex several agents over one
        // server process, so a long run_tests must not block pings, tools/list, or another
        // agent's call — with a sequential loop, one agent's 5-minute run made the server look
        // dead to everyone else sharing the connection.
        let broker = broker.clone();
        let cli = cli.clone();
        let tx = tx.clone();
        let request_key = msg.get("id").and_then(request_key);
        let task = tokio::spawn(async move {
            if let Some(response) = handle_message(&msg, &broker, &cli).await {
                let _ = tx.send(response);
            }
        });
        if let Some(request_key) = request_key
            && let Some(previous) = in_flight.lock().await.insert(request_key, task)
        {
            previous.abort();
        }
    }

    // The client is gone, so cancel every detached request. This closes their broker waiters and
    // lets another MCP process continue the shared FIFO while the owner drains cleanly.
    for (_, task) in in_flight.lock().await.drain() {
        task.abort();
    }
    debug!("stdin closed, shutting down MCP server");
    Ok(())
}

fn request_key(id: &Value) -> Option<String> {
    matches!(id, Value::String(_) | Value::Number(_))
        .then(|| serde_json::to_string(id).expect("JSON-RPC request IDs always serialize"))
}

const SERVER_NAME: &str = "jest-companion";
const DEFAULT_PROTOCOL_VERSION: &str = "2025-06-18";

async fn handle_message(msg: &Value, broker: &Arc<BrokerClient>, cli: &Arc<Cli>) -> Option<Value> {
    let method = msg.get("method").and_then(Value::as_str)?;
    // Notifications have no `id` and never get a response.
    let id = msg.get("id").cloned();
    let params = msg.get("params").cloned().unwrap_or(Value::Null);

    match method {
        "initialize" => {
            let protocol_version = params
                .get("protocolVersion")
                .and_then(Value::as_str)
                .unwrap_or(DEFAULT_PROTOCOL_VERSION)
                .to_string();

            Some(success(
                id,
                json!({
                    "protocolVersion": protocol_version,
                    "capabilities": { "tools": {} },
                    "serverInfo": {
                        "name": SERVER_NAME,
                        "version": env!("CARGO_PKG_VERSION"),
                    },
                }),
            ))
        }
        "ping" => Some(success(id, json!({}))),
        "tools/list" => Some(success(id, json!({ "tools": tool_definitions() }))),
        "tools/call" => {
            let name = params
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let arguments = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            let result = call_tool(name, arguments, broker, cli).await;
            Some(success(id, result))
        }
        // We don't offer resources or prompts, but answering keeps clients that probe happy.
        "resources/list" => Some(success(id, json!({ "resources": [] }))),
        "prompts/list" => Some(success(id, json!({ "prompts": [] }))),
        // Notifications such as notifications/initialized: nothing to send back.
        _ if id.is_none() => None,
        other => Some(error(id, -32601, format!("Method not found: {other}"))),
    }
}

fn success(id: Option<Value>, result: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id.unwrap_or(Value::Null), "result": result })
}

fn error(id: Option<Value>, code: i64, message: String) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id.unwrap_or(Value::Null),
        "error": { "code": code, "message": message },
    })
}

/// Build an MCP tool result with a single text block.
fn text_result(text: impl Into<String>, is_error: bool) -> Value {
    json!({
        "content": [{ "type": "text", "text": text.into() }],
        "isError": is_error,
    })
}

fn tool_definitions() -> Value {
    json!([
        {
            "name": "run_tests",
            "description": "Run jest-lua tests in the connected Roblox Studio instance and return \
                the test output. Roblox Studio must be open with the jest-companion plugin \
                installed. All arguments are optional; any provided runCLI option overrides the \
                jest-companion CLI default. clearStudioOutput is a jest-companion transport option.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "clearStudioOutput": {
                        "type": "boolean",
                        "description": "Clear Roblox Studio's Output window before this run. Defaults to false; captured Jest output is already run-scoped."
                    },
                    "testNamePattern": {
                        "type": "string",
                        "description": "Run only tests whose full name (test name plus surrounding describe blocks) matches this regex."
                    },
                    "testPathPattern": {
                        "type": "string",
                        "description": "Run only tests whose path matches this regex."
                    },
                    "testPathIgnorePatterns": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Skip tests whose path matches any of these regexes."
                    },
                    "testMatch": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Glob patterns Jest uses to detect test files."
                    },
                    "testTimeout": {
                        "type": "integer",
                        "description": "Default timeout of a test in milliseconds."
                    },
                    "verbose": {
                        "type": "boolean",
                        "description": "Display individual test results with the test suite hierarchy."
                    },
                    "updateSnapshot": {
                        "type": "boolean",
                        "description": "Re-record every snapshot that fails during this run."
                    },
                    "expand": {
                        "type": "boolean",
                        "description": "Show full diffs and errors instead of a patch."
                    },
                    "noStackTrace": {
                        "type": "boolean",
                        "description": "Disable stack traces in the test results output."
                    },
                    "clearMocks": {
                        "type": "boolean",
                        "description": "Clear mock calls, instances, contexts and results before every test."
                    },
                    "resetMocks": {
                        "type": "boolean",
                        "description": "Reset mock state before every test."
                    },
                    "oldFunctionSpying": {
                        "type": "boolean",
                        "description": "Use the old jest.spyOn() behaviour (overwrite the spied method with a mock object)."
                    },
                    "passWithNoTests": {
                        "type": "boolean",
                        "description": "Allow the test suite to pass when no test files are found."
                    },
                    "projects": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Subset of configured project names to run. Omit to run every configured project. Use list_projects to see the names."
                    }
                }
            }
        },
        {
            "name": "list_projects",
            "description": "List the project names configured in jest-companion.toml that can be passed to run_tests.",
            "inputSchema": { "type": "object", "properties": {} }
        }
    ])
}

async fn call_tool(
    name: &str,
    arguments: Value,
    broker: &Arc<BrokerClient>,
    cli: &Arc<Cli>,
) -> Value {
    match name {
        "run_tests" => run_tests_tool(arguments, broker, cli).await,
        "list_projects" => match load_config(cli).await {
            Ok(config) => list_projects_tool(&config),
            Err(error) => text_result(error.to_string(), true),
        },
        other => text_result(format!("Unknown tool: {other}"), true),
    }
}

fn list_projects_tool(config: &Config) -> Value {
    if config.projects.is_empty() {
        return text_result(
            "No projects are configured. Add a [projects] table to jest-companion.toml.",
            false,
        );
    }

    let mut lines: Vec<String> = config
        .projects
        .iter()
        .map(|(name, path)| format!("- {name} -> {}", path.display()))
        .collect();
    lines.sort();

    text_result(format!("Configured projects:\n{}", lines.join("\n")), false)
}

async fn load_config(cli: &Cli) -> anyhow::Result<Config> {
    let path = cli.path.join("jest-companion.toml");
    let contents = tokio::fs::read_to_string(&path).await.map_err(|error| {
        anyhow::anyhow!(
            "Could not read jest-companion config '{}': {error}",
            path.display()
        )
    })?;
    toml::from_str(&contents).map_err(|error| {
        anyhow::anyhow!(
            "Could not parse jest-companion config '{}': {error}",
            path.display()
        )
    })
}

/// runCLI options accepted by the `run_tests` tool. Mirrors [`crate::cli::JestOptions`] but with
/// plain optional fields so it both deserializes cleanly from tool arguments and serializes to a
/// JSON object containing only the keys the caller provided (`skip_serializing_if`).
#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ToolOptions {
    #[serde(skip_serializing_if = "Option::is_none")]
    clear_studio_output: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    clear_mocks: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    expand: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    no_stack_trace: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    old_function_spying: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pass_with_no_tests: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reset_mocks: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    test_match: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    test_name_pattern: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    test_path_ignore_patterns: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    test_path_pattern: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    test_timeout: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    verbose: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    update_snapshot: Option<bool>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RunTestsParams {
    #[serde(flatten)]
    options: ToolOptions,
    #[serde(default)]
    projects: Option<Vec<String>>,
}

async fn run_tests_tool(arguments: Value, broker: &Arc<BrokerClient>, cli: &Arc<Cli>) -> Value {
    let params: RunTestsParams = match serde_json::from_value(arguments) {
        Ok(params) => params,
        Err(e) => return text_result(format!("Invalid arguments for run_tests: {e}"), true),
    };

    let config = match load_config(cli).await {
        Ok(config) => Arc::new(config),
        Err(error) => return text_result(error.to_string(), true),
    };

    match run_tests(params, broker, cli, &config).await {
        Ok((output, success)) => {
            let header = if success {
                "Test run PASSED"
            } else {
                "Test run FAILED"
            };
            let body = if output.trim().is_empty() {
                "(the plugin reported no output)".to_string()
            } else {
                output
            };
            // A completed run is not a tool error, even when tests fail; the header makes the
            // outcome obvious and `isError` is reserved for "couldn't run at all".
            text_result(format!("{header}\n\n{body}"), false)
        }
        Err(e) => text_result(format!("{e}"), true),
    }
}

async fn run_tests(
    params: RunTestsParams,
    broker: &Arc<BrokerClient>,
    cli: &Arc<Cli>,
    config: &Arc<Config>,
) -> anyhow::Result<(String, bool)> {
    let all_projects: Vec<String> = config.projects.keys().cloned().collect();
    if all_projects.is_empty() {
        anyhow::bail!("No projects are configured. Add a [projects] table to jest-companion.toml.");
    }

    let projects = match &params.projects {
        Some(requested) => {
            if requested.is_empty() {
                anyhow::bail!("`projects` was provided but empty; omit it to run every project.");
            }
            for name in requested {
                if !all_projects.contains(name) {
                    anyhow::bail!(
                        "Unknown project '{name}'. Configured projects: {}.",
                        all_projects.join(", ")
                    );
                }
            }
            requested.clone()
        }
        None => all_projects,
    };

    // Merge: start from the CLI defaults, then overlay only the keys the tool call provided.
    let mut options = serde_json::to_value(&cli.options)?;
    let overlay = serde_json::to_value(&params.options)?;
    if let (Value::Object(base), Value::Object(over)) = (&mut options, overlay) {
        for (key, value) in over {
            base.insert(key, value);
        }
    }

    let project_root = tokio::fs::canonicalize(&cli.path).await.map_err(|error| {
        anyhow::anyhow!(
            "Could not canonicalize jest-companion project root '{}': {error}",
            cli.path.display()
        )
    })?;

    // A missing/deleted marker means compilation is pending or failed. Wait before enqueueing so
    // the globally shared broker never advertises a knowingly stale run.
    let freshness = crate::freshness::wait(config, &project_root).await?;
    let response = broker
        .submit(BrokerRunRequest {
            run_id: uuid::Uuid::new_v4().to_string(),
            project_root,
            config: (**config).clone(),
            projects,
            options,
            freshness,
            connect_timeout_seconds: cli.server_timeout,
            run_timeout_seconds: cli.run_timeout,
        })
        .await?;

    match response {
        BrokerRunResponse::Finished { success, output } => Ok((strip_ansi(&output), success)),
        BrokerRunResponse::NotConnected => anyhow::bail!(
            "Roblox Studio did not pick up the test run within {}s. Make sure Studio is open with \
             a place that has the matching jest-companion plugin installed.",
            cli.server_timeout
        ),
        BrokerRunResponse::RunError { message, output } => {
            let output = strip_ansi(&output);
            if output.trim().is_empty() && message.trim().is_empty() {
                anyhow::bail!(
                    "The test runner reported an error. Check the Studio output for details."
                )
            } else if output.trim().is_empty() {
                anyhow::bail!("The test runner reported an error: {message}")
            } else if message.trim().is_empty() {
                anyhow::bail!("The test runner reported an error. Captured output:\n\n{output}")
            } else {
                anyhow::bail!(
                    "The test runner reported an error: {message}\n\nCaptured output:\n\n{output}"
                )
            }
        }
        BrokerRunResponse::TimedOut { output } => {
            let output = strip_ansi(&output);
            if output.trim().is_empty() {
                anyhow::bail!(
                    "Timed out after {}s waiting for test results. The suite may be hanging, or Studio may have abandoned the run.",
                    cli.run_timeout
                )
            } else {
                anyhow::bail!(
                    "Timed out after {}s waiting for test results. Captured output:\n\n{output}",
                    cli.run_timeout
                )
            }
        }
        BrokerRunResponse::Cancelled { output } => {
            let output = strip_ansi(&output);
            if output.trim().is_empty() {
                anyhow::bail!("The test run was cancelled.")
            } else {
                anyhow::bail!("The test run was cancelled. Captured output:\n\n{output}")
            }
        }
        BrokerRunResponse::BuildNotReady { message } => anyhow::bail!(
            "Build output became stale while the run was queued: {message}. Tests were not \
             dispatched."
        ),
    }
}

/// Remove ANSI escape sequences (Jest's output is colored via Chalk) so the text returned to the
/// MCP client is clean.
fn strip_ansi(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();

    while let Some(c) = chars.next() {
        if c != '\u{1B}' {
            out.push(c);
            continue;
        }

        if chars.peek() == Some(&'[') {
            chars.next(); // consume '['
            // Consume parameter/intermediate bytes until the final byte (0x40..=0x7E).
            while let Some(&next) = chars.peek() {
                chars.next();
                if ('\u{40}'..='\u{7E}').contains(&next) {
                    break;
                }
            }
        } else {
            // Some other escape; drop it and the following byte.
            chars.next();
        }
    }

    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;
    use std::{collections::HashMap, time::Duration};

    fn test_config() -> Arc<Config> {
        let mut projects = HashMap::new();
        projects.insert("Game".to_string(), std::path::PathBuf::from("game"));
        Arc::new(Config {
            projects,
            freshness: None,
        })
    }

    /// Completes runs through the same run-scoped HTTP protocol used by the Studio plugin.
    fn spawn_plugin_simulator(broker: Arc<BrokerClient>, runs_to_complete: usize) {
        tokio::spawn(async move {
            let http = reqwest::Client::new();
            let mut completed = 0;
            while completed < runs_to_complete {
                tokio::time::sleep(Duration::from_millis(10)).await;
                let probe: Value = http
                    .post(format!("{}/poll", broker.test_url()))
                    .json(&json!({
                        "protocolVersion": crate::broker::PROTOCOL_VERSION,
                        "rojoConnected": true,
                        "studioId": "mcp-test-studio",
                        "placeId": 0,
                        "gameId": 0,
                        "rojoConnectionUrl": "http://localhost:34872",
                        "probe": null,
                    }))
                    .send()
                    .await
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                if probe["probe"].is_null() {
                    continue;
                }
                let response: Value = http
                    .post(format!("{}/poll", broker.test_url()))
                    .json(&json!({
                        "protocolVersion": crate::broker::PROTOCOL_VERSION,
                        "rojoConnected": true,
                        "studioId": "mcp-test-studio",
                        "placeId": 0,
                        "gameId": 0,
                        "rojoConnectionUrl": "http://localhost:34872",
                        "probe": {
                            "runId": probe["probe"]["runId"],
                            "token": probe["probe"]["token"],
                            "matches": true,
                            "reason": "",
                        },
                    }))
                    .send()
                    .await
                    .unwrap()
                    .error_for_status()
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                if response["run"] != true {
                    continue;
                }
                let run_id = response["runId"].as_str().unwrap();
                http.post(format!("{}/started", broker.test_url()))
                    .json(&json!({
                        "runId": run_id,
                        "studioId": "mcp-test-studio",
                    }))
                    .send()
                    .await
                    .unwrap()
                    .error_for_status()
                    .unwrap();
                http.post(format!("{}/write", broker.test_url()))
                    .header(crate::broker::RUN_ID_HEADER, run_id)
                    .header(crate::broker::WRITE_SEQUENCE_HEADER, "1")
                    .body("ok")
                    .send()
                    .await
                    .unwrap()
                    .error_for_status()
                    .unwrap();
                http.post(format!("{}/results", broker.test_url()))
                    .json(&json!({
                        "runId": run_id,
                        "success": true,
                        "expectedWriteCount": 1,
                    }))
                    .send()
                    .await
                    .unwrap()
                    .error_for_status()
                    .unwrap();
                completed += 1;
            }
        });
    }

    // The fix for one agent locking out the rest: requests used to be handled one at a time, so
    // a 5-minute run_tests left pings (and every other agent's calls) unanswered and the client
    // could declare the whole server dead. Now a ping must come back while run_tests is still
    // in flight.
    #[tokio::test]
    async fn ping_is_answered_while_run_tests_is_in_flight() {
        let (client, server) = tokio::io::duplex(64 * 1024);
        let (server_read, server_write) = tokio::io::split(server);
        let temp = tempfile::tempdir().unwrap();
        std::fs::write(
            temp.path().join("jest-companion.toml"),
            "[projects]\nGame = \"game\"\n",
        )
        .unwrap();

        let broker = crate::broker::test_client().await;
        // Never polled + short server timeout: run_tests resolves on its own after ~1s.
        let cli = Arc::new(Cli::parse_from([
            "jest-companion".into(),
            "--mcp".into(),
            "--server-timeout".into(),
            "1".into(),
            temp.path().as_os_str().to_owned(),
        ]));
        tokio::spawn(serve_io(server_read, server_write, broker, cli));

        let (client_read, mut client_write) = tokio::io::split(client);
        client_write
            .write_all(
                b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"run_tests\",\"arguments\":{}}}\n\
                  {\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"ping\"}\n",
            )
            .await
            .unwrap();

        let mut lines = BufReader::new(client_read).lines();
        let first: Value =
            serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(
            first["id"], 2,
            "the ping must be answered before the in-flight run_tests finishes"
        );
        let second: Value =
            serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(second["id"], 1);
    }

    // With concurrent handling, two agents can call run_tests at once; the second must queue
    // behind the first (and then run), not fail with "already in progress".
    #[tokio::test]
    async fn concurrent_run_tests_calls_queue_instead_of_failing() {
        let broker = crate::broker::test_client().await;
        let cli = Arc::new(Cli::parse_from(["jest-companion", "--mcp", "/tmp"]));
        let config = test_config();

        spawn_plugin_simulator(broker.clone(), 2);

        let spawn_run = |broker: Arc<BrokerClient>, cli: Arc<Cli>, config: Arc<Config>| {
            tokio::spawn(async move {
                run_tests(RunTestsParams::default(), &broker, &cli, &config).await
            })
        };
        let first = spawn_run(broker.clone(), cli.clone(), config.clone());
        let second = spawn_run(broker, cli, config);

        let (first, second) = tokio::join!(first, second);
        let (output, success) = first.unwrap().expect("first run should succeed");
        assert!(success);
        assert_eq!(output, "ok");
        let (output, success) = second
            .unwrap()
            .expect("queued run should succeed, not error");
        assert!(success);
        assert_eq!(output, "ok");
    }

    #[test]
    fn strips_ansi_color_codes() {
        let colored = "\u{1B}[31mFAIL\u{1B}[39m \u{1B}[1msuite\u{1B}[22m";
        assert_eq!(strip_ansi(colored), "FAIL suite");
    }

    #[test]
    fn strips_256_color_codes_and_keeps_unicode() {
        let colored = "\u{1B}[38;5;123m✓ passed — ok\u{1B}[39m";
        assert_eq!(strip_ansi(colored), "✓ passed — ok");
    }

    #[test]
    fn leaves_plain_text_untouched() {
        assert_eq!(strip_ansi("no escapes here"), "no escapes here");
    }

    #[test]
    fn tool_options_only_serialize_provided_fields() {
        let opts = ToolOptions {
            clear_studio_output: Some(true),
            test_name_pattern: Some("auth".to_string()),
            verbose: Some(true),
            ..Default::default()
        };
        let value = serde_json::to_value(&opts).unwrap();
        let obj = value.as_object().unwrap();
        assert_eq!(obj.len(), 3);
        assert_eq!(obj.get("clearStudioOutput").unwrap(), true);
        assert_eq!(obj.get("testNamePattern").unwrap(), "auth");
        assert_eq!(obj.get("verbose").unwrap(), true);
    }

    #[test]
    fn run_tests_params_split_options_from_projects() {
        let params: RunTestsParams = serde_json::from_value(json!({
            "testNamePattern": "auth",
            "projects": ["Foo", "Bar"],
        }))
        .unwrap();
        assert_eq!(
            params.projects,
            Some(vec!["Foo".to_string(), "Bar".to_string()])
        );
        assert_eq!(params.options.test_name_pattern.as_deref(), Some("auth"));
    }

    #[tokio::test]
    async fn every_tool_request_reloads_the_config_from_disk() {
        let temp = tempfile::tempdir().unwrap();
        let config_path = temp.path().join("jest-companion.toml");
        std::fs::write(&config_path, "[projects]\nFirst = \"first\"\n").unwrap();
        let cli = Arc::new(Cli::parse_from([
            "jest-companion".into(),
            "--mcp".into(),
            temp.path().as_os_str().to_owned(),
        ]));
        let broker = crate::broker::test_client().await;

        let first = call_tool("list_projects", json!({}), &broker, &cli).await;
        assert!(
            first["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("First")
        );

        std::fs::write(&config_path, "[projects]\nSecond = \"second\"\n").unwrap();
        let second = call_tool("list_projects", json!({}), &broker, &cli).await;
        let text = second["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("Second"));
        assert!(!text.contains("First"));

        std::fs::write(&config_path, "this is not valid = [toml").unwrap();
        let invalid = call_tool("run_tests", json!({}), &broker, &cli).await;
        assert_eq!(invalid["isError"], true);
        let text = invalid["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("Could not parse jest-companion config"));
        assert!(text.contains(config_path.to_str().unwrap()));
    }

    #[tokio::test]
    async fn cancelled_tool_call_releases_the_global_queue_for_the_next_request() {
        let temp = tempfile::tempdir().unwrap();
        std::fs::write(
            temp.path().join("jest-companion.toml"),
            "[projects]\nGame = \"game\"\n",
        )
        .unwrap();
        let (client, server) = tokio::io::duplex(64 * 1024);
        let (server_read, server_write) = tokio::io::split(server);
        let broker = crate::broker::test_client().await;
        let cli = Arc::new(Cli::parse_from([
            "jest-companion".into(),
            "--mcp".into(),
            "--server-timeout".into(),
            "10".into(),
            temp.path().as_os_str().to_owned(),
        ]));
        tokio::spawn(serve_io(server_read, server_write, broker.clone(), cli));

        let (client_read, mut client_write) = tokio::io::split(client);
        client_write
            .write_all(
                b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"run_tests\",\"arguments\":{}}}\n\
                  {\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{\"name\":\"run_tests\",\"arguments\":{}}}\n\
                  {\"jsonrpc\":\"2.0\",\"method\":\"notifications/cancelled\",\"params\":{\"requestId\":1,\"reason\":\"caller stopped waiting\"}}\n",
            )
            .await
            .unwrap();

        // Let the broker observe the cancelled HTTP waiter before Studio asks for work.
        tokio::time::sleep(Duration::from_millis(500)).await;
        spawn_plugin_simulator(broker, 1);
        let mut lines = BufReader::new(client_read).lines();
        let response: Value = serde_json::from_str(
            &tokio::time::timeout(Duration::from_secs(3), lines.next_line())
                .await
                .expect("the uncancelled request should not remain blocked")
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(response["id"], 2);
        assert!(
            response["result"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("Test run PASSED")
        );
    }
}
