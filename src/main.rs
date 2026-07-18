use crate::{
    broker::{BrokerClient, PROTOCOL_VERSION, RUN_ID_HEADER},
    cli::Cli,
    config::Config,
    freshness::FreshnessExpectation,
    resolver::resolve_path,
};
use anyhow::Context;
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path as AxumPath, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{delete, get, post, put},
};
use clap::Parser;
use fs_err::tokio as fs;
use indicatif::{MultiProgress, ProgressBar, ProgressStyle};
use indicatif_log_bridge::LogWrapper;
use log::{debug, error, warn};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::Mutex;

mod broker;
mod cli;
mod config;
mod freshness;
mod mcp;
mod resolver;
mod rojo_json;

/// The one-shot CLI owns this port.
const CLI_PORT: u16 = 28860;
#[derive(Clone)]
struct AppState {
    args: Arc<Cli>,
    config: Arc<Config>,
    coord: Arc<CliCoord>,
}

struct CliCoord {
    run_id: String,
    writes: Mutex<BTreeMap<u64, String>>,
    spinner: Mutex<ProgressBar>,
    plugin_connected: Mutex<bool>,
    received_first_write: Mutex<bool>,
    /// We warn once when an extra plugin polls after one has already connected, then stay quiet —
    /// otherwise every duplicate poll (a second Studio window, or a stale plugin loop left behind
    /// by a hot-reload) floods the log every 0.5s for the whole run.
    duplicate_poll_warned: Mutex<bool>,
    probe_tokens: Mutex<HashMap<String, CliProbe>>,
    target_studio_id: Mutex<Option<String>>,
    dispatched_freshness: Mutex<Vec<FreshnessExpectation>>,
    connect_started_at: Mutex<Instant>,
    freshness_started_at: Mutex<Option<Instant>>,
    probe_started_at: Mutex<Option<Instant>>,
    last_probe_error: Mutex<Option<String>>,
    claimed_at: Mutex<Option<Instant>>,
    started_at: Mutex<Option<Instant>>,
    completed: AtomicBool,
    completion: Mutex<Option<CliCompletion>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum CliCompletion {
    Results {
        success: bool,
        expected_write_count: u64,
    },
    RunError {
        message: String,
        expected_write_count: u64,
        output_complete: bool,
    },
    TimedOut,
}

struct CliProbe {
    token: String,
    freshness: Vec<FreshnessExpectation>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Cli::parse();

    if args.mcp {
        run_mcp(args).await
    } else {
        run_cli(args).await
    }
}

/// The original one-shot behaviour: spin up the server, wait for the Studio plugin to run the
/// tests once, print the output, and exit with the test result.
async fn run_cli(args: Cli) -> anyhow::Result<()> {
    let mut args = args;
    args.path = tokio::fs::canonicalize(&args.path).await.with_context(|| {
        format!(
            "Could not canonicalize jest-companion project root '{}'",
            args.path.display()
        )
    })?;

    let logger =
        env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info"))
            .format_timestamp(None)
            .format_module_path(false)
            .build();
    let level = logger.filter();

    let multi = MultiProgress::new();

    LogWrapper::new(multi.clone(), logger).try_init().unwrap();
    log::set_max_level(level);

    let config = fs::read_to_string(args.path.join("jest-companion.toml")).await?;
    let config: Config = toml::from_str(&config).context("Failed to parse config file")?;

    let spinner = multi.add(ProgressBar::new_spinner());
    spinner.set_style(ProgressStyle::default_spinner());
    spinner.enable_steady_tick(Duration::from_millis(100));

    spinner.set_message("Waiting for fresh build output");
    freshness::wait(&config, &args.path).await?;
    spinner.set_message("Waiting for plugin");

    let coord = Arc::new(CliCoord {
        run_id: uuid::Uuid::new_v4().to_string(),
        writes: Mutex::new(BTreeMap::new()),
        spinner: Mutex::new(spinner),
        plugin_connected: Mutex::new(false),
        received_first_write: Mutex::new(false),
        duplicate_poll_warned: Mutex::new(false),
        probe_tokens: Mutex::new(HashMap::new()),
        target_studio_id: Mutex::new(None),
        dispatched_freshness: Mutex::new(Vec::new()),
        connect_started_at: Mutex::new(Instant::now()),
        freshness_started_at: Mutex::new(None),
        probe_started_at: Mutex::new(None),
        last_probe_error: Mutex::new(None),
        claimed_at: Mutex::new(None),
        started_at: Mutex::new(None),
        completed: AtomicBool::new(false),
        completion: Mutex::new(None),
    });

    let state = AppState {
        args: Arc::new(args),
        config: Arc::new(config),
        coord,
    };

    let listener = tokio::net::TcpListener::bind(("127.0.0.1", CLI_PORT)).await?;

    {
        let state = state.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(100)).await;
                if state.coord.completed.load(Ordering::Relaxed) {
                    return;
                }
                let started_at = *state.coord.started_at.lock().await;
                let claimed_at = *state.coord.claimed_at.lock().await;
                let freshness_started_at = *state.coord.freshness_started_at.lock().await;
                let probe_started_at = *state.coord.probe_started_at.lock().await;
                let timed_out = if let Some(started_at) = started_at {
                    (started_at.elapsed()
                        >= Duration::from_secs(state.args.run_timeout) + broker::delivery_grace())
                    .then(|| "The test run exceeded its run timeout".to_string())
                } else if let Some(claimed_at) = claimed_at {
                    let freshness_timeout = state
                        .config
                        .freshness
                        .as_ref()
                        .map_or(state.args.server_timeout, |freshness| {
                            freshness.timeout_seconds
                        });
                    (claimed_at.elapsed()
                        >= Duration::from_secs(freshness_timeout) + Duration::from_secs(5))
                    .then(|| "Studio did not acknowledge a fresh test start".to_string())
                } else if let Some(freshness_started_at) = freshness_started_at {
                    let freshness_timeout = state
                        .config
                        .freshness
                        .as_ref()
                        .map_or(state.args.server_timeout, |freshness| {
                            freshness.timeout_seconds
                        });
                    (freshness_started_at.elapsed() >= Duration::from_secs(freshness_timeout))
                        .then(|| "Build output did not become ready".to_string())
                } else if let Some(probe_started_at) = probe_started_at {
                    let freshness_timeout = state
                        .config
                        .freshness
                        .as_ref()
                        .map_or(state.args.server_timeout, |freshness| {
                            freshness.timeout_seconds
                        });
                    if probe_started_at.elapsed() >= Duration::from_secs(freshness_timeout) {
                        let last_probe_error = state.coord.last_probe_error.lock().await;
                        Some(probe_timeout_message(last_probe_error.as_deref()))
                    } else {
                        None
                    }
                } else {
                    (state.coord.connect_started_at.lock().await.elapsed()
                        >= Duration::from_secs(state.args.server_timeout))
                    .then(|| "No matching Studio picked up the test run".to_string())
                };
                if let Some(message) = timed_out {
                    let mut completion = state.coord.completion.lock().await;
                    if completion.is_some() {
                        return;
                    }
                    *completion = Some(CliCompletion::TimedOut);
                    state.coord.completed.store(true, Ordering::Relaxed);
                    let spinner = state.coord.spinner.lock().await;
                    let writes = state.coord.writes.lock().await;
                    for chunk in writes.values() {
                        spinner.println(chunk);
                    }
                    spinner.finish_and_clear();
                    error!("{message}");
                    std::process::exit(1);
                }
            }
        })
    };

    axum::serve(listener, router(state)).await?;

    Ok(())
}

fn probe_timeout_message(last_probe_error: Option<&str>) -> String {
    let summary = "No connected Studio matched the configured project and build output";
    match last_probe_error.filter(|reason| !reason.is_empty()) {
        Some(reason) => format!("{summary}: {reason}"),
        None => summary.to_string(),
    }
}

/// Run as an MCP server. Every stdio process submits to the single machine-local broker; the first
/// process to need it becomes its owner, and followers share its global FIFO.
async fn run_mcp(args: Cli) -> anyhow::Result<()> {
    // The MCP protocol owns stdout, so logs must go to stderr and we skip the spinner entirely.
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info"))
        .format_timestamp(None)
        .format_module_path(false)
        .target(env_logger::Target::Stderr)
        .init();

    let args = Arc::new(args);

    let broker = Arc::new(BrokerClient::new());
    let result = mcp::serve(broker.clone(), args).await;
    broker.drain_owned_broker(Duration::from_secs(2)).await;
    result
}

fn router(state: AppState) -> Router {
    Router::new()
        .route("/poll", post(poll))
        .route("/started", post(started))
        .route("/run-status", post(run_status))
        .route("/write", post(write))
        .route("/results", post(results))
        .route("/run-error", post(run_error))
        .route("/fs/file/{*path}", put(fs_write))
        .route("/fs/dir/{*path}", put(fs_create_dir_all))
        .route("/fs/exists/{*path}", get(fs_exists))
        .route("/fs/file/{*path}", delete(fs_delete))
        .with_state(state)
        .layer(DefaultBodyLimit::max(1024 * 1024 * 1024))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PollRequestBody {
    protocol_version: String,
    rojo_connected: bool,
    studio_id: String,
    place_id: u64,
    game_id: u64,
    rojo_connection_url: Option<String>,
    probe: Option<CliProbeResult>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CliProbeResult {
    run_id: String,
    token: String,
    matches: bool,
    #[serde(default)]
    reason: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CliProbeRequest {
    run_id: String,
    token: String,
    projects: Vec<String>,
    freshness: Vec<FreshnessExpectation>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PollResponseBody {
    projects: Vec<String>,
    options: Value,
    /// Whether the plugin should actually run the tests now. In CLI mode this is always true; in
    /// MCP mode it's only true when a `run_tests` call is waiting, so the plugin can poll quietly
    /// the rest of the time.
    run: bool,
    run_id: Option<String>,
    /// How many seconds the plugin should let the run go before abandoning it and reporting a run
    /// error (mirrors this server's --run-timeout). Without this, a hanging suite wedged the
    /// plugin's poll loop forever, blocking every other server until the place was reopened.
    run_timeout: u64,
    freshness_timeout: u64,
    freshness: Vec<FreshnessExpectation>,
    probe: Option<CliProbeRequest>,
}

async fn poll(
    State(state): State<AppState>,
    Json(body): Json<PollRequestBody>,
) -> impl IntoResponse {
    if body.protocol_version != PROTOCOL_VERSION {
        warn!(
            "The plugin tried to connect with protocol version {} but we are expecting {PROTOCOL_VERSION}. Make sure your versions align.",
            body.protocol_version
        );

        return (
            StatusCode::BAD_REQUEST,
            format!(
                "Incorrect protocol version: expected {PROTOCOL_VERSION}, got {}",
                body.protocol_version
            ),
        )
            .into_response();
    }
    if body.studio_id.is_empty() {
        return (StatusCode::BAD_REQUEST, "studioId must not be empty").into_response();
    }
    let _studio_metadata = (
        body.place_id,
        body.game_id,
        body.rojo_connection_url.as_deref(),
    );

    let coord = &state.coord;
    let mut plugin_connected = coord.plugin_connected.lock().await;
    if *plugin_connected {
        let mut warned = coord.duplicate_poll_warned.lock().await;
        if !*warned {
            *warned = true;
            warn!("Another Studio plugin polled while one already owns this CLI run; ignoring it");
        }
        return idle_poll_response(&state);
    }

    let freshness = match freshness::snapshot(&state.config, &state.args.path).await {
        Ok(freshness) => freshness,
        Err(error) => {
            if error.is_terminal() {
                let spinner = state.coord.spinner.lock().await;
                spinner.finish_and_clear();
                log::error!("{error}");
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                    std::process::exit(1);
                });
            }
            state
                .coord
                .freshness_started_at
                .lock()
                .await
                .get_or_insert_with(Instant::now);
            *state.coord.probe_started_at.lock().await = None;
            *state.coord.last_probe_error.lock().await = None;
            state.coord.probe_tokens.lock().await.clear();
            debug!("Build output not ready for CLI dispatch: {error}");
            return idle_poll_response(&state);
        }
    };
    if state
        .coord
        .freshness_started_at
        .lock()
        .await
        .take()
        .is_some()
    {
        *state.coord.connect_started_at.lock().await = Instant::now();
    }
    if !body.rojo_connected {
        warn!("Rojo is not connected on the running Studio instance");
    }

    let projects: Vec<String> = state.config.projects.keys().cloned().collect();
    let mut probe_tokens = coord.probe_tokens.lock().await;
    if probe_tokens
        .values()
        .any(|issued| issued.freshness != freshness)
    {
        probe_tokens.clear();
        *coord.probe_started_at.lock().await = Some(Instant::now());
        *coord.last_probe_error.lock().await = None;
    }
    let probe_matches = body.probe.as_ref().is_some_and(|probe| {
        probe.run_id == coord.run_id
            && probe_tokens
                .get(&body.studio_id)
                .is_some_and(|issued| issued.token == probe.token && issued.freshness == freshness)
            && probe.matches
    });
    if let Some(probe) = &body.probe
        && probe.run_id == coord.run_id
        && probe_tokens
            .get(&body.studio_id)
            .is_some_and(|issued| issued.token == probe.token)
    {
        probe_tokens.remove(&body.studio_id);
        if !probe.matches {
            *coord.last_probe_error.lock().await = Some(if probe.reason.is_empty() {
                format!(
                    "Studio '{}' did not match the configured project and build output",
                    body.studio_id
                )
            } else {
                probe.reason.clone()
            });
            debug!(
                "Studio '{}' did not match CLI run: {}",
                body.studio_id, probe.reason
            );
        }
    }

    if probe_matches {
        *plugin_connected = true;
        probe_tokens.clear();
        *coord.target_studio_id.lock().await = Some(body.studio_id);
        *coord.dispatched_freshness.lock().await = freshness.clone();
        *coord.claimed_at.lock().await = Some(Instant::now());
        *coord.probe_started_at.lock().await = None;
        *coord.last_probe_error.lock().await = None;

        let spinner = coord.spinner.lock().await;
        spinner.set_message("Waiting for Studio freshness acknowledgement");
        let options = serde_json::to_value(&state.args.options).unwrap_or(Value::Null);
        return (
            StatusCode::OK,
            Json(PollResponseBody {
                projects,
                options,
                run: true,
                run_id: Some(coord.run_id.clone()),
                run_timeout: state.args.run_timeout,
                freshness_timeout: state
                    .config
                    .freshness
                    .as_ref()
                    .map_or(state.args.server_timeout, |freshness| {
                        freshness.timeout_seconds
                    }),
                freshness,
                probe: None,
            }),
        )
            .into_response();
    }

    let token = uuid::Uuid::new_v4().to_string();
    probe_tokens.insert(
        body.studio_id,
        CliProbe {
            token: token.clone(),
            freshness: freshness.clone(),
        },
    );
    coord
        .probe_started_at
        .lock()
        .await
        .get_or_insert_with(Instant::now);
    (
        StatusCode::OK,
        Json(PollResponseBody {
            projects: Vec::new(),
            options: Value::Object(Default::default()),
            run: false,
            run_id: None,
            run_timeout: 0,
            freshness_timeout: 0,
            freshness: Vec::new(),
            probe: Some(CliProbeRequest {
                run_id: coord.run_id.clone(),
                token,
                projects,
                freshness,
            }),
        }),
    )
        .into_response()
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CliStarted {
    run_id: String,
    studio_id: String,
}

async fn run_status(
    State(state): State<AppState>,
    Json(request): Json<CliStarted>,
) -> impl IntoResponse {
    if request.run_id != state.coord.run_id
        || state.coord.target_studio_id.lock().await.as_deref() != Some(&request.studio_id)
        || state.coord.started_at.lock().await.is_none()
        || state.coord.completed.load(Ordering::Relaxed)
    {
        return (StatusCode::CONFLICT, "stale run or wrong Studio identity").into_response();
    }
    (StatusCode::OK, Json(json!({ "cancelled": false }))).into_response()
}

async fn started(
    State(state): State<AppState>,
    Json(started): Json<CliStarted>,
) -> impl IntoResponse {
    if started.run_id != state.coord.run_id
        || state.coord.target_studio_id.lock().await.as_deref() != Some(&started.studio_id)
    {
        return (StatusCode::CONFLICT, "stale run or wrong Studio identity").into_response();
    }
    if state.coord.started_at.lock().await.is_some() {
        return (StatusCode::OK, ()).into_response();
    }

    let current = freshness::snapshot(&state.config, &state.args.path).await;
    let expected = state.coord.dispatched_freshness.lock().await.clone();
    match current {
        Ok(current) if current == expected => {
            *state.coord.started_at.lock().await = Some(Instant::now());
            let spinner = state.coord.spinner.lock().await;
            spinner.set_message("Waiting for test results");
            (StatusCode::OK, ()).into_response()
        }
        other => {
            if let Err(error) = &other
                && error.is_terminal()
            {
                let spinner = state.coord.spinner.lock().await;
                spinner.finish_and_clear();
                error!("{error}");
                state.coord.completed.store(true, Ordering::Relaxed);
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                    std::process::exit(1);
                });
                return (StatusCode::CONFLICT, error.to_string()).into_response();
            }

            *state.coord.plugin_connected.lock().await = false;
            *state.coord.target_studio_id.lock().await = None;
            *state.coord.claimed_at.lock().await = None;
            *state.coord.connect_started_at.lock().await = Instant::now();
            *state.coord.probe_started_at.lock().await = None;
            state.coord.probe_tokens.lock().await.clear();
            state.coord.dispatched_freshness.lock().await.clear();
            if other.is_err() {
                *state.coord.freshness_started_at.lock().await = Some(Instant::now());
            }
            (
                StatusCode::TOO_EARLY,
                "build generation changed; abandon this dispatch and poll again",
            )
                .into_response()
        }
    }
}

fn idle_poll_response(state: &AppState) -> axum::response::Response {
    (
        StatusCode::OK,
        Json(PollResponseBody {
            projects: Vec::new(),
            options: Value::Object(Default::default()),
            run: false,
            run_id: None,
            run_timeout: state.args.run_timeout,
            freshness_timeout: 0,
            freshness: Vec::new(),
            probe: None,
        }),
    )
        .into_response()
}

fn valid_run_id(state: &AppState, headers: &HeaderMap) -> bool {
    headers
        .get(RUN_ID_HEADER)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|run_id| run_id == state.coord.run_id)
}

async fn valid_active_run(state: &AppState, headers: &HeaderMap) -> bool {
    valid_run_id(state, headers)
        && state.coord.started_at.lock().await.is_some()
        && !state.coord.completed.load(Ordering::Relaxed)
}

async fn write(
    State(state): State<AppState>,
    headers: HeaderMap,
    data: String,
) -> impl IntoResponse {
    if !valid_active_run(&state, &headers).await {
        return (StatusCode::CONFLICT, "stale or missing run ID").into_response();
    }
    let sequence = match headers
        .get(broker::WRITE_SEQUENCE_HEADER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|sequence| *sequence > 0)
    {
        Some(sequence) => sequence,
        None => {
            return (StatusCode::BAD_REQUEST, "missing or invalid write sequence").into_response();
        }
    };
    let spinner = state.coord.spinner.lock().await;
    let mut received_first_write = state.coord.received_first_write.lock().await;
    if !*received_first_write {
        *received_first_write = true;
        spinner.set_message("Receiving results");
    }
    let mut writes = state.coord.writes.lock().await;
    if let Some(existing) = writes.get(&sequence) {
        return if existing == &data {
            (StatusCode::OK, ()).into_response()
        } else {
            (StatusCode::CONFLICT, "conflicting duplicate write sequence").into_response()
        };
    }
    writes.insert(sequence, data);
    (StatusCode::OK, ()).into_response()
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Results {
    run_id: String,
    success: bool,
    expected_write_count: u64,
}

async fn results(State(state): State<AppState>, Json(results): Json<Results>) -> impl IntoResponse {
    if results.run_id != state.coord.run_id {
        return (StatusCode::CONFLICT, "stale or unknown run ID").into_response();
    }
    let completion = CliCompletion::Results {
        success: results.success,
        expected_write_count: results.expected_write_count,
    };
    let mut accepted_completion = state.coord.completion.lock().await;
    if let Some(accepted) = accepted_completion.as_ref() {
        return if accepted == &completion {
            (StatusCode::OK, ()).into_response()
        } else {
            (
                StatusCode::CONFLICT,
                "run already completed with a different outcome",
            )
                .into_response()
        };
    }
    if state.coord.started_at.lock().await.is_none() {
        return (StatusCode::CONFLICT, "test run has not acknowledged start").into_response();
    }
    let spinner = state.coord.spinner.lock().await;
    let writes = state.coord.writes.lock().await;
    if writes
        .keys()
        .next_back()
        .is_some_and(|sequence| *sequence > results.expected_write_count)
    {
        return (
            StatusCode::BAD_REQUEST,
            "expectedWriteCount is lower than a received write sequence",
        )
            .into_response();
    }
    if !(1..=results.expected_write_count).all(|sequence| writes.contains_key(&sequence)) {
        return (
            StatusCode::CONFLICT,
            "result arrived before all output writes",
        )
            .into_response();
    }
    for sequence in 1..=results.expected_write_count {
        spinner.println(
            writes
                .get(&sequence)
                .expect("validated complete write sequence"),
        );
    }
    spinner.finish_and_clear();
    *accepted_completion = Some(completion);
    state.coord.completed.store(true, Ordering::Relaxed);
    tokio::spawn(async move {
        // Give the HTTP response a chance to flush. Output itself is already fully acknowledged.
        tokio::time::sleep(Duration::from_millis(25)).await;
        std::process::exit(if results.success { 0 } else { 1 });
    });

    (StatusCode::OK, ()).into_response()
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RunError {
    run_id: String,
    #[serde(default)]
    message: String,
    expected_write_count: u64,
    output_complete: bool,
}

async fn run_error(
    State(state): State<AppState>,
    Json(run_error): Json<RunError>,
) -> impl IntoResponse {
    if run_error.run_id != state.coord.run_id {
        return (StatusCode::CONFLICT, "stale or unknown run ID").into_response();
    }
    let completion = CliCompletion::RunError {
        message: run_error.message.clone(),
        expected_write_count: run_error.expected_write_count,
        output_complete: run_error.output_complete,
    };
    let mut accepted_completion = state.coord.completion.lock().await;
    if let Some(accepted) = accepted_completion.as_ref() {
        return if accepted == &completion {
            (StatusCode::OK, ()).into_response()
        } else {
            (
                StatusCode::CONFLICT,
                "run already completed with a different outcome",
            )
                .into_response()
        };
    }
    let spinner = state.coord.spinner.lock().await;
    let writes = state.coord.writes.lock().await;
    if writes
        .keys()
        .next_back()
        .is_some_and(|sequence| *sequence > run_error.expected_write_count)
    {
        return (
            StatusCode::BAD_REQUEST,
            "expectedWriteCount is lower than a received write sequence",
        )
            .into_response();
    }
    if run_error.output_complete
        && !(1..=run_error.expected_write_count).all(|sequence| writes.contains_key(&sequence))
    {
        return (
            StatusCode::CONFLICT,
            "run error arrived before all output writes",
        )
            .into_response();
    }
    for sequence in 1..=run_error.expected_write_count {
        if let Some(chunk) = writes.get(&sequence) {
            spinner.println(chunk);
        }
    }
    spinner.finish_and_clear();
    *accepted_completion = Some(completion);
    state.coord.completed.store(true, Ordering::Relaxed);
    error!(
        "The test runner encountered an error: {}",
        run_error.message
    );
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(25)).await;
        std::process::exit(1);
    });

    (StatusCode::OK, ()).into_response()
}

async fn fs_write(
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath(virtual_path): AxumPath<String>,
    body: String,
) -> impl IntoResponse {
    if !valid_active_run(&state, &headers).await {
        return (StatusCode::CONFLICT, "stale or missing run ID").into_response();
    }
    match resolve_path(&state.config, &virtual_path, &state.args.path) {
        Some(real_path) => {
            if let Some(parent) = real_path.parent()
                && let Err(e) = fs::create_dir_all(parent).await
            {
                return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response();
            }
            match fs::write(&real_path, body).await {
                Ok(_) => {
                    debug!("File written: {}", real_path.display());
                    (StatusCode::OK, ()).into_response()
                }
                Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
            }
        }
        None => (StatusCode::NOT_FOUND, "Could not resolve path").into_response(),
    }
}

async fn fs_create_dir_all(
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath(virtual_path): AxumPath<String>,
) -> impl IntoResponse {
    if !valid_active_run(&state, &headers).await {
        return (StatusCode::CONFLICT, "stale or missing run ID").into_response();
    }
    match resolve_path(&state.config, &virtual_path, &state.args.path) {
        Some(real_path) => match fs::create_dir_all(&real_path).await {
            Ok(_) => {
                debug!("Directory created: {}", real_path.display());
                (StatusCode::OK, ()).into_response()
            }
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
        },
        None => (StatusCode::NOT_FOUND, "Could not resolve path").into_response(),
    }
}

async fn fs_exists(
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath(virtual_path): AxumPath<String>,
) -> impl IntoResponse {
    if !valid_active_run(&state, &headers).await {
        return (StatusCode::CONFLICT, "stale or missing run ID").into_response();
    }
    match resolve_path(&state.config, &virtual_path, &state.args.path) {
        Some(real_path) => match fs::metadata(&real_path).await {
            Ok(_) => (StatusCode::OK, ()).into_response(),
            Err(e) => (StatusCode::NOT_FOUND, e.to_string()).into_response(),
        },
        None => (StatusCode::NOT_FOUND, "Could not resolve path").into_response(),
    }
}

async fn fs_delete(
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath(virtual_path): AxumPath<String>,
) -> impl IntoResponse {
    if !valid_active_run(&state, &headers).await {
        return (StatusCode::CONFLICT, "stale or missing run ID").into_response();
    }
    match resolve_path(&state.config, &virtual_path, &state.args.path) {
        Some(real_path) => match fs::remove_file(&real_path).await {
            Ok(_) => {
                debug!("File deleted: {}", real_path.display());
                (StatusCode::OK, ()).into_response()
            }
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
        },
        None => (StatusCode::NOT_FOUND, "Could not resolve path").into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use serde_json::json;
    use tower::ServiceExt; // for `oneshot`

    fn cli_state() -> AppState {
        let coord = Arc::new(CliCoord {
            run_id: "test-run".to_string(),
            writes: Mutex::new(BTreeMap::new()),
            spinner: Mutex::new(ProgressBar::hidden()),
            plugin_connected: Mutex::new(false),
            received_first_write: Mutex::new(false),
            duplicate_poll_warned: Mutex::new(false),
            probe_tokens: Mutex::new(HashMap::new()),
            target_studio_id: Mutex::new(None),
            dispatched_freshness: Mutex::new(Vec::new()),
            connect_started_at: Mutex::new(Instant::now()),
            freshness_started_at: Mutex::new(None),
            probe_started_at: Mutex::new(None),
            last_probe_error: Mutex::new(None),
            claimed_at: Mutex::new(None),
            started_at: Mutex::new(None),
            completed: AtomicBool::new(false),
            completion: Mutex::new(None),
        });
        AppState {
            args: Arc::new(Cli::parse_from(["jest-companion", "/tmp"])),
            config: Arc::new(Config::default()),
            coord,
        }
    }

    fn cli_app() -> Router {
        router(cli_state())
    }

    fn active_cli_app(writes: BTreeMap<u64, String>) -> Router {
        let coord = Arc::new(CliCoord {
            run_id: "test-run".to_string(),
            writes: Mutex::new(writes),
            spinner: Mutex::new(ProgressBar::hidden()),
            plugin_connected: Mutex::new(true),
            received_first_write: Mutex::new(false),
            duplicate_poll_warned: Mutex::new(false),
            probe_tokens: Mutex::new(HashMap::new()),
            target_studio_id: Mutex::new(Some("studio-a".into())),
            dispatched_freshness: Mutex::new(Vec::new()),
            connect_started_at: Mutex::new(Instant::now()),
            freshness_started_at: Mutex::new(None),
            probe_started_at: Mutex::new(None),
            last_probe_error: Mutex::new(None),
            claimed_at: Mutex::new(Some(Instant::now())),
            started_at: Mutex::new(Some(Instant::now())),
            completed: AtomicBool::new(false),
            completion: Mutex::new(None),
        });
        router(AppState {
            args: Arc::new(Cli::parse_from(["jest-companion", "/tmp"])),
            config: Arc::new(Config::default()),
            coord,
        })
    }

    async fn post_poll(
        app: &Router,
        protocol_version: &str,
        studio_id: &str,
        probe: Option<Value>,
    ) -> (StatusCode, Value) {
        let body = json!({
            "protocolVersion": protocol_version,
            "rojoConnected": true,
            "studioId": studio_id,
            "placeId": 0,
            "gameId": 0,
            "rojoConnectionUrl": "http://localhost:34872",
            "probe": probe,
        });
        let req = Request::builder()
            .method("POST")
            .uri("/poll")
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&body).unwrap()))
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, body)
    }

    // The bug fix: in one-shot CLI mode the first poll runs the tests, but every later poll (a
    // second Studio window, or a stale plugin loop after a hot-reload) used to get a 400 that the
    // plugin retried loudly, flooding the log. Now duplicates get a quiet 200 {run:false}.
    #[tokio::test]
    async fn cli_first_poll_runs_then_duplicates_idle() {
        let app = cli_app();

        let (status, probe) = post_poll(&app, PROTOCOL_VERSION, "studio-a", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(probe["run"], Value::Bool(false));
        let (status, body) = post_poll(
            &app,
            PROTOCOL_VERSION,
            "studio-a",
            Some(json!({
                "runId": "test-run",
                "token": probe["probe"]["token"],
                "matches": true,
                "reason": "",
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["run"], Value::Bool(true));
        assert_eq!(body["runId"], "test-run");

        for _ in 0..3 {
            let (status, body) = post_poll(&app, PROTOCOL_VERSION, "studio-b", None).await;
            assert_eq!(status, StatusCode::OK, "duplicate polls must not 400");
            assert_eq!(
                body["run"],
                Value::Bool(false),
                "duplicate polls must be told to stay idle"
            );
        }
    }

    #[tokio::test]
    async fn cli_rejects_wrong_protocol_version() {
        let app = cli_app();
        let (status, _) = post_poll(&app, "999", "studio-a", None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn cli_probe_timeout_preserves_the_plugins_last_mismatch_reason() {
        let state = cli_state();
        let app = router(state.clone());

        let (status, probe) = post_poll(&app, PROTOCOL_VERSION, "studio-a", None).await;
        assert_eq!(status, StatusCode::OK);
        let reason = "'ReplicatedStorage/tests' has stale or mismatched script Source bytes";
        let (status, _) = post_poll(
            &app,
            PROTOCOL_VERSION,
            "studio-a",
            Some(json!({
                "runId": "test-run",
                "token": probe["probe"]["token"],
                "matches": false,
                "reason": reason,
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let last_probe_error = state.coord.last_probe_error.lock().await;
        assert_eq!(last_probe_error.as_deref(), Some(reason));
        assert_eq!(
            probe_timeout_message(last_probe_error.as_deref()),
            format!(
                "No connected Studio matched the configured project and build output: {reason}"
            )
        );
    }

    #[test]
    fn cli_probe_timeout_keeps_a_useful_generic_fallback() {
        assert_eq!(
            probe_timeout_message(None),
            "No connected Studio matched the configured project and build output"
        );
        assert_eq!(
            probe_timeout_message(Some("")),
            "No connected Studio matched the configured project and build output"
        );
    }

    async fn post_json(app: &Router, uri: &str, body: Value) -> StatusCode {
        app.clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(uri)
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_vec(&body).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap()
            .status()
    }

    #[tokio::test]
    async fn cli_results_and_run_errors_reject_sequences_above_the_declared_frame() {
        let mut writes = BTreeMap::new();
        writes.insert(1, "first".into());
        writes.insert(2, "extra".into());

        let results_app = active_cli_app(writes.clone());
        assert_eq!(
            post_json(
                &results_app,
                "/results",
                json!({
                    "runId": "test-run",
                    "success": true,
                    "expectedWriteCount": 1,
                }),
            )
            .await,
            StatusCode::BAD_REQUEST
        );

        let error_app = active_cli_app(writes);
        assert_eq!(
            post_json(
                &error_app,
                "/run-error",
                json!({
                    "runId": "test-run",
                    "message": "failure",
                    "expectedWriteCount": 1,
                    "outputComplete": true,
                }),
            )
            .await,
            StatusCode::BAD_REQUEST
        );
    }

    #[tokio::test]
    async fn cli_write_retries_are_idempotent_only_for_identical_bytes() {
        let app = active_cli_app(BTreeMap::new());
        let write = |body: &'static str| {
            app.clone().oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/write")
                    .header(RUN_ID_HEADER, "test-run")
                    .header(broker::WRITE_SEQUENCE_HEADER, "1")
                    .body(Body::from(body))
                    .unwrap(),
            )
        };
        assert_eq!(write("same").await.unwrap().status(), StatusCode::OK);
        assert_eq!(write("same").await.unwrap().status(), StatusCode::OK);
        assert_eq!(
            write("different").await.unwrap().status(),
            StatusCode::CONFLICT
        );
    }
}
