//! A single machine-local broker shared by every MCP stdio process.
//!
//! The first process binds the well-known port; followers submit runs to it over HTTP. This gives
//! Studio one endpoint to poll, one global FIFO, and no artificial per-agent port ceiling. If the
//! owner exits, the next submitter binds the now-free port and becomes the broker.

use crate::{
    config::Config,
    freshness::{self, FreshnessExpectation},
    resolver::resolve_path,
};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path as AxumPath, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{delete, get, post, put},
};
use fs_err::tokio as fs;
use log::{debug, info, warn};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::{Mutex, Notify, oneshot};

pub const BROKER_PORT: u16 = 28861;
pub const BROKER_URL: &str = "http://127.0.0.1:28861";
pub const PROTOCOL_VERSION: &str = "4";
pub const RUN_ID_HEADER: &str = "x-jest-companion-run-id";
pub const WRITE_SEQUENCE_HEADER: &str = "x-jest-companion-write-sequence";
const COMPLETED_CACHE_TTL: Duration = Duration::from_secs(300);
const START_ACK_GRACE: Duration = Duration::from_secs(5);
const DELIVERY_GRACE: Duration = Duration::from_secs(5);

pub fn delivery_grace() -> Duration {
    DELIVERY_GRACE
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BrokerRunRequest {
    pub run_id: String,
    pub project_root: PathBuf,
    pub config: Config,
    pub projects: Vec<String>,
    pub options: Value,
    pub freshness: Vec<FreshnessExpectation>,
    pub connect_timeout_seconds: u64,
    pub run_timeout_seconds: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", tag = "outcome")]
pub enum BrokerRunResponse {
    Finished { success: bool, output: String },
    RunError { message: String, output: String },
    NotConnected,
    TimedOut { output: String },
    Cancelled { output: String },
    BuildNotReady { message: String },
}

struct QueuedRun {
    request: BrokerRunRequest,
    waiters: Vec<oneshot::Sender<BrokerRunResponse>>,
}

struct ActiveRun {
    request: BrokerRunRequest,
    writes: BTreeMap<u64, String>,
    waiters: Vec<oneshot::Sender<BrokerRunResponse>>,
    activated_at: Instant,
    dispatched_at: Option<Instant>,
    started_at: Option<Instant>,
    last_freshness_error: Option<String>,
    freshness_started_at: Option<Instant>,
    probe_started_at: Option<Instant>,
    last_probe_error: Option<String>,
    probe_tokens: HashMap<String, String>,
    target_studio_id: Option<String>,
    cancel_requested: bool,
}

#[derive(Clone)]
struct CompletedRun {
    response: BrokerRunResponse,
    completed_at: Instant,
    was_started: bool,
    acknowledged: Option<CompletionRequest>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum CompletionRequest {
    Results {
        success: bool,
        expected_write_count: u64,
    },
    RunError {
        message: String,
        expected_write_count: u64,
        output_complete: bool,
    },
}

#[derive(Default)]
struct BrokerInner {
    queue: VecDeque<QueuedRun>,
    active: Option<ActiveRun>,
    completed: HashMap<String, CompletedRun>,
}

#[derive(Clone, Default)]
struct BrokerState {
    inner: Arc<Mutex<BrokerInner>>,
    changed: Arc<Notify>,
}

fn waiters_open(waiters: &[oneshot::Sender<BrokerRunResponse>]) -> bool {
    waiters.iter().any(|waiter| !waiter.is_closed())
}

fn active_from_queued(queued: QueuedRun) -> ActiveRun {
    ActiveRun {
        request: queued.request,
        writes: BTreeMap::new(),
        waiters: queued.waiters,
        activated_at: Instant::now(),
        dispatched_at: None,
        started_at: None,
        last_freshness_error: None,
        freshness_started_at: None,
        probe_started_at: None,
        last_probe_error: None,
        probe_tokens: HashMap::new(),
        target_studio_id: None,
        cancel_requested: false,
    }
}

/// Promote exactly one live waiter whenever the active slot is empty. Every code path that clears
/// `active` calls this helper while holding the lock; promotion never depends on another poll.
fn promote_next(inner: &mut BrokerInner) {
    if inner.active.is_some() {
        return;
    }
    while let Some(queued) = inner.queue.pop_front() {
        if waiters_open(&queued.waiters) {
            inner.active = Some(active_from_queued(queued));
            return;
        }
    }
}

struct Completion {
    waiters: Vec<oneshot::Sender<BrokerRunResponse>>,
    response: BrokerRunResponse,
}

fn finish_active(
    inner: &mut BrokerInner,
    response: BrokerRunResponse,
    acknowledged: Option<CompletionRequest>,
) -> Option<Completion> {
    let active = inner.active.take()?;
    let run_id = active.request.run_id;
    inner.completed.insert(
        run_id,
        CompletedRun {
            response: response.clone(),
            completed_at: Instant::now(),
            was_started: active.started_at.is_some(),
            acknowledged,
        },
    );
    promote_next(inner);
    Some(Completion {
        waiters: active.waiters,
        response,
    })
}

fn broadcast(completion: Completion) {
    for waiter in completion.waiters {
        let _ = waiter.send(completion.response.clone());
    }
}

fn ordered_output(active: &ActiveRun) -> String {
    let mut output = String::new();
    for chunk in active.writes.values() {
        output.push_str(chunk);
    }
    output
}

fn ordered_output_up_to(active: &ActiveRun, expected_write_count: u64) -> String {
    let mut output = String::new();
    for sequence in 1..=expected_write_count {
        if let Some(chunk) = active.writes.get(&sequence) {
            output.push_str(chunk);
        }
    }
    output
}

fn timed_out_response(active: &ActiveRun) -> BrokerRunResponse {
    BrokerRunResponse::TimedOut {
        output: ordered_output(active),
    }
}

/// Client used by each MCP stdio process. It also performs broker election when needed.
pub struct BrokerClient {
    http: reqwest::Client,
    url: String,
    election_enabled: bool,
    owns_broker: AtomicBool,
    election: Mutex<()>,
    owned_state: Mutex<Option<BrokerState>>,
}

struct CancellationGuard {
    http: reqwest::Client,
    url: String,
    run_id: String,
    armed: bool,
}

impl Drop for CancellationGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let http = self.http.clone();
        let url = self.url.clone();
        let run_id = self.run_id.clone();
        runtime.spawn(async move {
            for attempt in 0..3 {
                if http
                    .post(format!("{url}/cancel"))
                    .json(&CancelRun {
                        run_id: run_id.clone(),
                    })
                    .send()
                    .await
                    .is_ok_and(|response| response.status().is_success())
                {
                    return;
                }
                if attempt < 2 {
                    tokio::time::sleep(Duration::from_millis(50 * (attempt + 1))).await;
                }
            }
        });
    }
}

impl BrokerClient {
    pub fn new() -> Self {
        Self {
            http: reqwest::Client::new(),
            url: BROKER_URL.to_string(),
            election_enabled: true,
            owns_broker: AtomicBool::new(false),
            election: Mutex::new(()),
            owned_state: Mutex::new(None),
        }
    }

    #[cfg(test)]
    fn for_url(url: String) -> Self {
        Self {
            http: reqwest::Client::new(),
            url,
            election_enabled: false,
            owns_broker: AtomicBool::new(false),
            election: Mutex::new(()),
            owned_state: Mutex::new(None),
        }
    }

    #[cfg(test)]
    pub fn test_url(&self) -> &str {
        &self.url
    }

    /// Ensure some process owns the fixed broker port. An existing healthy owner wins; otherwise
    /// this process binds it. The mutex prevents competing elections within one process.
    pub async fn ensure_broker(&self) -> anyhow::Result<()> {
        if !self.election_enabled || self.health().await {
            return Ok(());
        }

        let _election = self.election.lock().await;
        if self.health().await {
            return Ok(());
        }

        match tokio::net::TcpListener::bind(("127.0.0.1", BROKER_PORT)).await {
            Ok(listener) => {
                self.owns_broker.store(true, Ordering::Relaxed);
                info!("jest-companion MCP broker elected on 127.0.0.1:{BROKER_PORT}");
                let state = BrokerState::default();
                *self.owned_state.lock().await = Some(state.clone());
                start_server(listener, state);
            }
            Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => {
                // Another process won the election between our health check and bind. Give its
                // HTTP task a moment to begin accepting requests.
                for _ in 0..20 {
                    if self.health().await {
                        return Ok(());
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                anyhow::bail!(
                    "The jest-companion broker port {BROKER_PORT} is occupied but not responding"
                );
            }
            Err(error) => return Err(error.into()),
        }

        for _ in 0..20 {
            if self.health().await {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        anyhow::bail!("The newly elected jest-companion broker did not start responding")
    }

    pub async fn submit(&self, request: BrokerRunRequest) -> anyhow::Result<BrokerRunResponse> {
        let mut cancellation = CancellationGuard {
            http: self.http.clone(),
            url: self.url.clone(),
            run_id: request.run_id.clone(),
            armed: true,
        };
        let mut last_error = None;
        for attempt in 0..3 {
            self.ensure_broker().await?;
            match self
                .http
                .post(format!("{}/run", self.url))
                .json(&request)
                .send()
                .await
            {
                Ok(response) if response.status().is_success() => {
                    let response = response.json().await?;
                    cancellation.armed = false;
                    return Ok(response);
                }
                Ok(response) => {
                    let status = response.status();
                    let message = response.text().await.unwrap_or_default();
                    anyhow::bail!(
                        "The jest-companion broker rejected the run ({status}): {message}"
                    );
                }
                Err(error) => {
                    last_error = Some(error);
                    if !self.election_enabled {
                        break;
                    }
                    // The request is idempotent by runId. If the broker survived, a retry attaches
                    // to the same active/queued run or reads its completion cache. If it died, the
                    // next ensure elects a replacement and safely reruns the request.
                    if !self.health().await {
                        self.owns_broker.store(false, Ordering::Relaxed);
                        *self.owned_state.lock().await = None;
                    }
                    if attempt < 2 {
                        tokio::time::sleep(Duration::from_millis(100 * (attempt + 1))).await;
                    }
                }
            }
        }

        Err(last_error
            .map(anyhow::Error::from)
            .unwrap_or_else(|| anyhow::anyhow!("The jest-companion broker request failed")))
    }

    async fn health(&self) -> bool {
        self.http
            .get(format!("{}/health", self.url))
            .timeout(Duration::from_millis(200))
            .send()
            .await
            .is_ok_and(|response| response.status().is_success())
    }

    /// When this process owns the broker, keep serving after MCP stdin closes until all globally
    /// queued work is finished, then remain idle for `grace` so followers can observe the clean
    /// handoff. Followers return immediately.
    pub async fn drain_owned_broker(&self, grace: Duration) {
        if !self.owns_broker.load(Ordering::Relaxed) {
            return;
        }
        let Some(state) = self.owned_state.lock().await.clone() else {
            return;
        };

        let mut idle_since = None;
        loop {
            let notified = state.changed.notified();
            let idle = {
                let inner = state.inner.lock().await;
                inner.active.is_none() && inner.queue.is_empty()
            };
            if idle {
                let since = idle_since.get_or_insert_with(Instant::now);
                let remaining = grace.saturating_sub(since.elapsed());
                if remaining.is_zero() {
                    return;
                }
                let _ = tokio::time::timeout(remaining, notified).await;
            } else {
                idle_since = None;
                notified.await;
            }
        }
    }
}

fn start_server(listener: tokio::net::TcpListener, state: BrokerState) {
    spawn_sweeper(state.clone());
    tokio::spawn(async move {
        if let Err(error) = axum::serve(listener, router(state)).await {
            warn!("Jest Companion broker stopped: {error}");
        }
    });
}

fn spawn_sweeper(state: BrokerState) {
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(250)).await;
            let (completion, changed) = {
                let mut inner = state.inner.lock().await;
                let queue_len = inner.queue.len();
                inner.queue.retain(|queued| waiters_open(&queued.waiters));
                inner
                    .completed
                    .retain(|_, completed| completed.completed_at.elapsed() < COMPLETED_CACHE_TTL);
                let mut changed = queue_len != inner.queue.len();

                if inner.active.is_none() {
                    promote_next(&mut inner);
                    changed |= inner.active.is_some();
                }

                if inner
                    .active
                    .as_ref()
                    .is_some_and(|active| !waiters_open(&active.waiters))
                {
                    if inner
                        .active
                        .as_ref()
                        .is_some_and(|active| active.dispatched_at.is_some())
                    {
                        let active = inner.active.as_mut().unwrap();
                        changed |= !active.cancel_requested;
                        active.cancel_requested = true;
                        (None, changed)
                    } else {
                        inner.active.take();
                        promote_next(&mut inner);
                        changed = true;
                        (None, changed)
                    }
                } else if let Some(active) = inner.active.as_ref() {
                    let outcome = if let Some(started_at) = active.started_at {
                        (started_at.elapsed()
                            >= Duration::from_secs(active.request.run_timeout_seconds)
                                + DELIVERY_GRACE)
                            .then(|| timed_out_response(active))
                    } else if let Some(dispatched_at) = active.dispatched_at {
                        (dispatched_at.elapsed()
                            >= Duration::from_secs(freshness_timeout(&active.request))
                                + START_ACK_GRACE)
                            .then_some(BrokerRunResponse::BuildNotReady {
                                message: "Studio did not acknowledge a fresh test start"
                                    .to_string(),
                            })
                    } else if active.last_freshness_error.is_some()
                        && active.freshness_started_at.is_some_and(|started| {
                            started.elapsed()
                                >= Duration::from_secs(freshness_timeout(&active.request))
                        })
                    {
                        Some(BrokerRunResponse::BuildNotReady {
                            message: active.last_freshness_error.clone().unwrap_or_default(),
                        })
                    } else if active.probe_started_at.is_some_and(|started| {
                        started.elapsed() >= Duration::from_secs(freshness_timeout(&active.request))
                    }) {
                        Some(BrokerRunResponse::BuildNotReady {
                            message: active.last_probe_error.clone().unwrap_or_else(|| {
                                "No connected Studio matched the configured project and build marker"
                                    .to_string()
                            }),
                        })
                    } else if active.activated_at.elapsed()
                        >= Duration::from_secs(active.request.connect_timeout_seconds)
                        && active.probe_started_at.is_none()
                        && active.last_freshness_error.is_none()
                    {
                        Some(BrokerRunResponse::NotConnected)
                    } else {
                        None
                    };

                    let completion =
                        outcome.and_then(|outcome| finish_active(&mut inner, outcome, None));
                    changed |= completion.is_some();
                    (completion, changed)
                } else {
                    (None, changed)
                }
            };

            if let Some(completion) = completion {
                broadcast(completion);
            }
            if changed {
                state.changed.notify_waiters();
            }
        }
    });
}

fn freshness_timeout(request: &BrokerRunRequest) -> u64 {
    request
        .config
        .freshness
        .as_ref()
        .map_or(request.connect_timeout_seconds, |freshness| {
            freshness.timeout_seconds
        })
}

fn router(state: BrokerState) -> Router {
    Router::new()
        .route("/health", get(|| async { StatusCode::OK }))
        .route("/run", post(enqueue_run))
        .route("/cancel", post(cancel_run))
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

async fn enqueue_run(
    State(state): State<BrokerState>,
    Json(request): Json<BrokerRunRequest>,
) -> impl IntoResponse {
    if request.run_id.is_empty() {
        return (StatusCode::BAD_REQUEST, "runId must not be empty").into_response();
    }

    let (tx, rx) = oneshot::channel();
    let mut tx = Some(tx);
    let (cached, changed) = {
        let mut inner = state.inner.lock().await;
        if let Some(completed) = inner.completed.get(&request.run_id) {
            (Some(completed.response.clone()), false)
        } else if let Some(active) = inner
            .active
            .as_mut()
            .filter(|active| active.request.run_id == request.run_id)
        {
            active.waiters.push(tx.take().unwrap());
            (None, false)
        } else if let Some(queued) = inner
            .queue
            .iter_mut()
            .find(|queued| queued.request.run_id == request.run_id)
        {
            queued.waiters.push(tx.take().unwrap());
            (None, false)
        } else {
            inner.queue.push_back(QueuedRun {
                request,
                waiters: vec![tx.take().unwrap()],
            });
            promote_next(&mut inner);
            (None, true)
        }
    };
    if changed {
        state.changed.notify_waiters();
    }
    if let Some(response) = cached {
        return (StatusCode::OK, Json(response)).into_response();
    }

    match rx.await {
        Ok(response) => (StatusCode::OK, Json(response)).into_response(),
        Err(_) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "broker dropped the run without a result",
        )
            .into_response(),
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct CancelRun {
    run_id: String,
}

async fn cancel_run(
    State(state): State<BrokerState>,
    Json(cancel): Json<CancelRun>,
) -> impl IntoResponse {
    let (completion, found, changed) = {
        let mut inner = state.inner.lock().await;
        if inner.completed.contains_key(&cancel.run_id) {
            (None, true, false)
        } else if inner
            .active
            .as_ref()
            .is_some_and(|active| active.request.run_id == cancel.run_id)
        {
            if inner
                .active
                .as_ref()
                .is_some_and(|active| active.dispatched_at.is_some())
            {
                let active = inner.active.as_mut().unwrap();
                let changed = !active.cancel_requested;
                active.cancel_requested = true;
                (None, true, changed)
            } else {
                let completion = finish_active(
                    &mut inner,
                    BrokerRunResponse::Cancelled {
                        output: String::new(),
                    },
                    None,
                );
                (completion, true, true)
            }
        } else if let Some(index) = inner
            .queue
            .iter()
            .position(|queued| queued.request.run_id == cancel.run_id)
        {
            let queued = inner.queue.remove(index).unwrap();
            inner.completed.insert(
                cancel.run_id,
                CompletedRun {
                    response: BrokerRunResponse::Cancelled {
                        output: String::new(),
                    },
                    completed_at: Instant::now(),
                    was_started: false,
                    acknowledged: None,
                },
            );
            (
                Some(Completion {
                    waiters: queued.waiters,
                    response: BrokerRunResponse::Cancelled {
                        output: String::new(),
                    },
                }),
                true,
                true,
            )
        } else {
            (None, false, false)
        }
    };
    if let Some(completion) = completion {
        broadcast(completion);
    }
    if changed {
        state.changed.notify_waiters();
    }
    if found {
        (StatusCode::OK, ()).into_response()
    } else {
        (StatusCode::NOT_FOUND, "run was not found").into_response()
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RunStatusRequest {
    run_id: String,
    studio_id: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RunStatusResponse {
    cancelled: bool,
}

async fn run_status(
    State(state): State<BrokerState>,
    Json(request): Json<RunStatusRequest>,
) -> impl IntoResponse {
    let inner = state.inner.lock().await;
    match inner.active.as_ref() {
        Some(active)
            if active.request.run_id == request.run_id
                && active.target_studio_id.as_deref() == Some(&request.studio_id) =>
        {
            (
                StatusCode::OK,
                Json(RunStatusResponse {
                    cancelled: active.cancel_requested,
                }),
            )
                .into_response()
        }
        _ => (StatusCode::CONFLICT, "stale run or wrong Studio identity").into_response(),
    }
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
    probe: Option<ProbeResult>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProbeResult {
    run_id: String,
    token: String,
    matches: bool,
    #[serde(default)]
    reason: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ProbeRequest {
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
    run: bool,
    run_id: Option<String>,
    run_timeout: u64,
    freshness_timeout: u64,
    freshness: Vec<FreshnessExpectation>,
    probe: Option<ProbeRequest>,
}

fn idle_poll_response() -> axum::response::Response {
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
            probe: None,
        }),
    )
        .into_response()
}

async fn poll(
    State(state): State<BrokerState>,
    Json(body): Json<PollRequestBody>,
) -> impl IntoResponse {
    if body.protocol_version != PROTOCOL_VERSION {
        return (
            StatusCode::BAD_REQUEST,
            format!(
                "Incorrect protocol version: expected {PROTOCOL_VERSION}, got {}",
                body.protocol_version
            ),
        )
            .into_response();
    }
    if !body.rojo_connected {
        debug!("Rojo is not connected on the running Studio instance");
    }
    if body.studio_id.is_empty() {
        return (StatusCode::BAD_REQUEST, "studioId must not be empty").into_response();
    }
    let _studio_metadata = (
        body.place_id,
        body.game_id,
        body.rojo_connection_url.as_deref(),
    );

    let candidate = {
        let mut inner = state.inner.lock().await;
        promote_next(&mut inner);
        inner.active.as_ref().and_then(|active| {
            active
                .dispatched_at
                .is_none()
                .then_some(active.request.clone())
        })
    };

    let Some(candidate) = candidate else {
        return idle_poll_response();
    };

    // Re-scan immediately before dispatch. A source edit that landed after the caller's initial
    // wait cannot sneak an old marker through this second gate.
    let current_freshness = freshness::snapshot(&candidate.config, &candidate.project_root).await;
    let mut inner = state.inner.lock().await;
    let Some(active) = inner.active.as_mut() else {
        return idle_poll_response();
    };
    if active.request.run_id != candidate.run_id || active.dispatched_at.is_some() {
        return idle_poll_response();
    }

    let freshness = match current_freshness {
        Ok(freshness) => freshness,
        Err(error) => {
            let message = error.to_string();
            active.last_freshness_error = Some(message.clone());
            active.freshness_started_at.get_or_insert_with(Instant::now);
            active.probe_started_at = None;
            active.probe_tokens.clear();
            if error.is_terminal() {
                let completion = finish_active(
                    &mut inner,
                    BrokerRunResponse::BuildNotReady { message },
                    None,
                );
                drop(inner);
                if let Some(completion) = completion {
                    broadcast(completion);
                    state.changed.notify_waiters();
                }
            }
            return idle_poll_response();
        }
    };

    active.last_freshness_error = None;
    active.freshness_started_at = None;
    if active.request.freshness != freshness {
        active.probe_tokens.clear();
        active.probe_started_at = None;
        active.last_probe_error = None;
    }
    active.request.freshness = freshness.clone();

    let probe_matches = body.probe.as_ref().is_some_and(|probe| {
        probe.run_id == active.request.run_id
            && active
                .probe_tokens
                .get(&body.studio_id)
                .is_some_and(|token| token == &probe.token)
            && probe.matches
    });
    if let Some(probe) = &body.probe
        && probe.run_id == active.request.run_id
        && active
            .probe_tokens
            .get(&body.studio_id)
            .is_some_and(|token| token == &probe.token)
    {
        active.probe_tokens.remove(&body.studio_id);
        if !probe.matches {
            active.last_probe_error = Some(if probe.reason.is_empty() {
                format!(
                    "Studio '{}' did not match the requested project",
                    body.studio_id
                )
            } else {
                probe.reason.clone()
            });
        }
    }

    if probe_matches {
        active.target_studio_id = Some(body.studio_id.clone());
        active.dispatched_at = Some(Instant::now());
        active.probe_tokens.clear();
        state.changed.notify_waiters();
        return (
            StatusCode::OK,
            Json(PollResponseBody {
                projects: active.request.projects.clone(),
                options: active.request.options.clone(),
                run: true,
                run_id: Some(active.request.run_id.clone()),
                run_timeout: active.request.run_timeout_seconds,
                freshness_timeout: freshness_timeout(&active.request),
                freshness,
                probe: None,
            }),
        )
            .into_response();
    }

    let token = uuid::Uuid::new_v4().to_string();
    active.probe_started_at.get_or_insert_with(Instant::now);
    active
        .probe_tokens
        .insert(body.studio_id.clone(), token.clone());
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
            probe: Some(ProbeRequest {
                run_id: active.request.run_id.clone(),
                token,
                projects: active.request.projects.clone(),
                freshness,
            }),
        }),
    )
        .into_response()
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Started {
    run_id: String,
    studio_id: String,
}

async fn started(
    State(state): State<BrokerState>,
    Json(started): Json<Started>,
) -> impl IntoResponse {
    let candidate = {
        let inner = state.inner.lock().await;
        if let Some(completed) = inner.completed.get(&started.run_id) {
            return if completed.was_started {
                (StatusCode::OK, ()).into_response()
            } else {
                (
                    StatusCode::CONFLICT,
                    "run completed before start was acknowledged",
                )
                    .into_response()
            };
        }
        if inner.active.as_ref().is_some_and(|active| {
            active.request.run_id == started.run_id
                && active.target_studio_id.as_deref() == Some(&started.studio_id)
                && active.cancel_requested
        }) {
            return (StatusCode::CONFLICT, "run was cancelled").into_response();
        }
        match inner.active.as_ref() {
            Some(active)
                if active.request.run_id == started.run_id
                    && active.target_studio_id.as_deref() == Some(&started.studio_id)
                    && active.dispatched_at.is_some() =>
            {
                Some((
                    active.request.config.clone(),
                    active.request.project_root.clone(),
                ))
            }
            _ => None,
        }
    };
    let Some((config, project_root)) = candidate else {
        return (StatusCode::CONFLICT, "stale run or wrong Studio identity").into_response();
    };

    // Close the edit-after-dispatch race: the compiler marker must still be current at the exact
    // point Studio commits to starting Jest, not merely when the probe was issued.
    let current_freshness = freshness::snapshot(&config, &project_root).await;
    let mut inner = state.inner.lock().await;
    let Some(active) = inner.active.as_mut() else {
        return (StatusCode::CONFLICT, "stale run or wrong Studio identity").into_response();
    };
    if active.cancel_requested {
        return (StatusCode::CONFLICT, "run was cancelled").into_response();
    }
    if active.request.run_id != started.run_id
        || active.target_studio_id.as_deref() != Some(&started.studio_id)
        || active.dispatched_at.is_none()
    {
        return (StatusCode::CONFLICT, "stale run or wrong Studio identity").into_response();
    }

    match current_freshness {
        Ok(expectations) if expectations == active.request.freshness => {
            active.started_at.get_or_insert_with(Instant::now);
            drop(inner);
            state.changed.notify_waiters();
            (StatusCode::OK, ()).into_response()
        }
        Ok(expectations) => {
            active.request.freshness = expectations;
            active.dispatched_at = None;
            active.started_at = None;
            active.target_studio_id = None;
            active.probe_tokens.clear();
            active.probe_started_at = Some(Instant::now());
            active.freshness_started_at = None;
            active.last_probe_error = Some(
                "Build generation changed between Studio probe and test start; probing again"
                    .to_string(),
            );
            drop(inner);
            state.changed.notify_waiters();
            (
                StatusCode::TOO_EARLY,
                "build generation changed; abandon this dispatch and poll again",
            )
                .into_response()
        }
        Err(error) if error.is_terminal() => {
            let message = error.to_string();
            let completion = finish_active(
                &mut inner,
                BrokerRunResponse::BuildNotReady {
                    message: message.clone(),
                },
                None,
            );
            drop(inner);
            if let Some(completion) = completion {
                broadcast(completion);
            }
            state.changed.notify_waiters();
            (StatusCode::CONFLICT, message).into_response()
        }
        Err(error) => {
            active.dispatched_at = None;
            active.started_at = None;
            active.target_studio_id = None;
            active.probe_tokens.clear();
            active.last_freshness_error = Some(error.to_string());
            active.freshness_started_at = Some(Instant::now());
            active.probe_started_at = None;
            drop(inner);
            state.changed.notify_waiters();
            (
                StatusCode::TOO_EARLY,
                "build is no longer ready; abandon this dispatch and poll again",
            )
                .into_response()
        }
    }
}

fn request_run_id(headers: &HeaderMap) -> Result<&str, (StatusCode, &'static str)> {
    headers
        .get(RUN_ID_HEADER)
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.is_empty())
        .ok_or((StatusCode::BAD_REQUEST, "missing run ID header"))
}

async fn write(
    State(state): State<BrokerState>,
    headers: HeaderMap,
    data: String,
) -> impl IntoResponse {
    let run_id = match request_run_id(&headers) {
        Ok(run_id) => run_id,
        Err(error) => return error.into_response(),
    };
    let sequence = match headers
        .get(WRITE_SEQUENCE_HEADER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|sequence| *sequence > 0)
    {
        Some(sequence) => sequence,
        None => {
            return (StatusCode::BAD_REQUEST, "missing or invalid write sequence").into_response();
        }
    };
    let mut inner = state.inner.lock().await;
    match inner.active.as_mut() {
        Some(active) if active.request.run_id == run_id && active.started_at.is_some() => {
            if let Some(existing) = active.writes.get(&sequence) {
                return if existing == &data {
                    (StatusCode::OK, ()).into_response()
                } else {
                    (StatusCode::CONFLICT, "conflicting duplicate write sequence").into_response()
                };
            }
            active.writes.insert(sequence, data);
            drop(inner);
            state.changed.notify_waiters();
            (StatusCode::OK, ()).into_response()
        }
        _ => (StatusCode::CONFLICT, "stale or unknown run ID").into_response(),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Results {
    run_id: String,
    success: bool,
    expected_write_count: u64,
}

async fn results(
    State(state): State<BrokerState>,
    Json(results): Json<Results>,
) -> impl IntoResponse {
    let request = CompletionRequest::Results {
        success: results.success,
        expected_write_count: results.expected_write_count,
    };
    complete(
        &state,
        &results.run_id,
        results.expected_write_count,
        true,
        request,
        |output| BrokerRunResponse::Finished {
            success: results.success,
            output,
        },
    )
    .await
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
    State(state): State<BrokerState>,
    Json(error): Json<RunError>,
) -> impl IntoResponse {
    if !error.output_complete {
        return complete_partial_error(
            &state,
            &error.run_id,
            error.message,
            error.expected_write_count,
        )
        .await;
    }
    let request = CompletionRequest::RunError {
        message: error.message.clone(),
        expected_write_count: error.expected_write_count,
        output_complete: true,
    };
    let message = error.message;
    complete(
        &state,
        &error.run_id,
        error.expected_write_count,
        false,
        request,
        move |output| BrokerRunResponse::RunError {
            message: message.clone(),
            output,
        },
    )
    .await
}

async fn complete_partial_error(
    state: &BrokerState,
    run_id: &str,
    message: String,
    expected_write_count: u64,
) -> axum::response::Response {
    let request = CompletionRequest::RunError {
        message: message.clone(),
        expected_write_count,
        output_complete: false,
    };
    let completion = {
        let mut inner = state.inner.lock().await;
        if let Some(completed) = inner.completed.get(run_id) {
            return if completed.acknowledged.as_ref() == Some(&request) {
                (StatusCode::OK, ()).into_response()
            } else {
                (
                    StatusCode::CONFLICT,
                    "run already completed with a different outcome",
                )
                    .into_response()
            };
        }
        let Some(active) = inner.active.as_ref() else {
            return (StatusCode::CONFLICT, "stale or unknown run ID").into_response();
        };
        if active.request.run_id != run_id || active.dispatched_at.is_none() {
            return (StatusCode::CONFLICT, "stale or unknown run ID").into_response();
        }
        if active
            .writes
            .keys()
            .any(|sequence| *sequence > expected_write_count)
        {
            return (
                StatusCode::BAD_REQUEST,
                "expectedWriteCount is lower than a received write sequence",
            )
                .into_response();
        }
        let response = BrokerRunResponse::RunError {
            message,
            output: ordered_output_up_to(active, expected_write_count),
        };
        finish_active(&mut inner, response, Some(request))
    };
    if let Some(completion) = completion {
        broadcast(completion);
        state.changed.notify_waiters();
    }
    (StatusCode::OK, ()).into_response()
}

async fn complete(
    state: &BrokerState,
    run_id: &str,
    expected_write_count: u64,
    require_started: bool,
    request: CompletionRequest,
    make_response: impl Fn(String) -> BrokerRunResponse,
) -> axum::response::Response {
    loop {
        // Register for notification before checking to avoid missing a write between the check
        // and await. Results may legally arrive before asynchronous write requests.
        let notified = state.changed.notified();
        let (completion, remaining) = {
            let mut inner = state.inner.lock().await;
            if let Some(completed) = inner.completed.get(run_id) {
                return if completed.acknowledged.as_ref() == Some(&request) {
                    (StatusCode::OK, ()).into_response()
                } else {
                    (
                        StatusCode::CONFLICT,
                        "run already completed with a different outcome",
                    )
                        .into_response()
                };
            }
            let Some(active) = inner.active.as_ref() else {
                return (StatusCode::CONFLICT, "stale or unknown run ID").into_response();
            };
            if active.request.run_id != run_id || active.dispatched_at.is_none() {
                return (StatusCode::CONFLICT, "stale or unknown run ID").into_response();
            }
            if require_started && active.started_at.is_none() {
                return (StatusCode::CONFLICT, "test run has not acknowledged start")
                    .into_response();
            }
            if active
                .writes
                .keys()
                .any(|sequence| *sequence > expected_write_count)
            {
                return (
                    StatusCode::BAD_REQUEST,
                    "expectedWriteCount is lower than a received write sequence",
                )
                    .into_response();
            }

            let all_present =
                (1..=expected_write_count).all(|sequence| active.writes.contains_key(&sequence));
            if all_present {
                let response = make_response(ordered_output(active));
                (
                    finish_active(&mut inner, response, Some(request.clone())),
                    Duration::ZERO,
                )
            } else {
                let deadline = active
                    .started_at
                    .or(active.dispatched_at)
                    .expect("validated dispatched run")
                    .checked_add(Duration::from_secs(active.request.run_timeout_seconds));
                let deadline = deadline.and_then(|deadline| deadline.checked_add(DELIVERY_GRACE));
                let remaining = deadline
                    .and_then(|deadline| deadline.checked_duration_since(Instant::now()))
                    .unwrap_or(Duration::ZERO);
                (None, remaining)
            }
        };

        if let Some(completion) = completion {
            broadcast(completion);
            state.changed.notify_waiters();
            return (StatusCode::OK, ()).into_response();
        }

        if remaining.is_zero() {
            return (
                StatusCode::REQUEST_TIMEOUT,
                "timed out waiting for output writes",
            )
                .into_response();
        }
        if tokio::time::timeout(remaining, notified).await.is_err() {
            return (
                StatusCode::REQUEST_TIMEOUT,
                "timed out waiting for output writes",
            )
                .into_response();
        }
    }
}

async fn active_fs_context(
    state: &BrokerState,
    headers: &HeaderMap,
) -> Result<(Config, PathBuf), axum::response::Response> {
    let run_id = request_run_id(headers).map_err(IntoResponse::into_response)?;
    let inner = state.inner.lock().await;
    match inner.active.as_ref() {
        Some(active) if active.request.run_id == run_id && active.started_at.is_some() => Ok((
            active.request.config.clone(),
            active.request.project_root.clone(),
        )),
        _ => Err((StatusCode::CONFLICT, "stale or unknown run ID").into_response()),
    }
}

async fn fs_write(
    State(state): State<BrokerState>,
    headers: HeaderMap,
    AxumPath(virtual_path): AxumPath<String>,
    body: String,
) -> impl IntoResponse {
    let (config, root) = match active_fs_context(&state, &headers).await {
        Ok(context) => context,
        Err(error) => return error,
    };
    match resolve_path(&config, &virtual_path, &root) {
        Some(real_path) => {
            if let Some(parent) = real_path.parent()
                && let Err(error) = fs::create_dir_all(parent).await
            {
                return (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response();
            }
            match fs::write(&real_path, body).await {
                Ok(()) => (StatusCode::OK, ()).into_response(),
                Err(error) => {
                    (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response()
                }
            }
        }
        None => (StatusCode::NOT_FOUND, "Could not resolve path").into_response(),
    }
}

async fn fs_create_dir_all(
    State(state): State<BrokerState>,
    headers: HeaderMap,
    AxumPath(virtual_path): AxumPath<String>,
) -> impl IntoResponse {
    let (config, root) = match active_fs_context(&state, &headers).await {
        Ok(context) => context,
        Err(error) => return error,
    };
    match resolve_path(&config, &virtual_path, &root) {
        Some(real_path) => match fs::create_dir_all(&real_path).await {
            Ok(()) => (StatusCode::OK, ()).into_response(),
            Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response(),
        },
        None => (StatusCode::NOT_FOUND, "Could not resolve path").into_response(),
    }
}

async fn fs_exists(
    State(state): State<BrokerState>,
    headers: HeaderMap,
    AxumPath(virtual_path): AxumPath<String>,
) -> impl IntoResponse {
    let (config, root) = match active_fs_context(&state, &headers).await {
        Ok(context) => context,
        Err(error) => return error,
    };
    match resolve_path(&config, &virtual_path, &root) {
        Some(real_path) => match fs::metadata(&real_path).await {
            Ok(_) => (StatusCode::OK, ()).into_response(),
            Err(error) => (StatusCode::NOT_FOUND, error.to_string()).into_response(),
        },
        None => (StatusCode::NOT_FOUND, "Could not resolve path").into_response(),
    }
}

async fn fs_delete(
    State(state): State<BrokerState>,
    headers: HeaderMap,
    AxumPath(virtual_path): AxumPath<String>,
) -> impl IntoResponse {
    let (config, root) = match active_fs_context(&state, &headers).await {
        Ok(context) => context,
        Err(error) => return error,
    };
    match resolve_path(&config, &virtual_path, &root) {
        Some(real_path) => match fs::remove_file(&real_path).await {
            Ok(()) => (StatusCode::OK, ()).into_response(),
            Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response(),
        },
        None => (StatusCode::NOT_FOUND, "Could not resolve path").into_response(),
    }
}

#[cfg(test)]
pub async fn test_client() -> Arc<BrokerClient> {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let port = listener.local_addr().unwrap().port();
    let state = BrokerState::default();
    spawn_sweeper(state.clone());
    let serve_state = state.clone();
    tokio::spawn(async move {
        axum::serve(listener, router(serve_state)).await.unwrap();
    });
    let client = Arc::new(BrokerClient::for_url(format!("http://127.0.0.1:{port}")));
    for _ in 0..20 {
        if client.health().await {
            return client;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("test broker did not start")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{FreshnessConfig, FreshnessMarkerConfig};
    use serde_json::json;
    use sha2::{Digest, Sha256};
    use std::collections::HashMap;

    fn request(run_id: &str) -> BrokerRunRequest {
        let mut projects = HashMap::new();
        projects.insert("Game".to_string(), PathBuf::from("game"));
        BrokerRunRequest {
            run_id: run_id.to_string(),
            project_root: PathBuf::from("/tmp"),
            config: Config {
                projects,
                freshness: None,
            },
            projects: vec!["Game".to_string()],
            options: json!({}),
            freshness: Vec::new(),
            connect_timeout_seconds: 2,
            run_timeout_seconds: 2,
        }
    }

    async fn probe_and_dispatch(client: &BrokerClient, studio_id: &str) -> Value {
        let http = reqwest::Client::new();
        let probe: Value = loop {
            let response: Value = http
                .post(format!("{}/poll", client.test_url()))
                .json(&json!({
                    "protocolVersion": PROTOCOL_VERSION,
                    "rojoConnected": true,
                    "studioId": studio_id,
                    "placeId": 0,
                    "gameId": 0,
                    "rojoConnectionUrl": "http://localhost:34872",
                    "probe": null,
                }))
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            if !response["probe"].is_null() {
                break response;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        let run: Value = http
            .post(format!("{}/poll", client.test_url()))
            .json(&json!({
                "protocolVersion": PROTOCOL_VERSION,
                "rojoConnected": true,
                "studioId": studio_id,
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
        run
    }

    async fn acknowledge_start(client: &BrokerClient, run_id: &str, studio_id: &str) -> StatusCode {
        reqwest::Client::new()
            .post(format!("{}/started", client.test_url()))
            .json(&json!({
                "runId": run_id,
                "studioId": studio_id,
            }))
            .send()
            .await
            .unwrap()
            .status()
    }

    async fn dispatch(client: &BrokerClient) -> Value {
        let run = probe_and_dispatch(client, "test-studio").await;
        assert_eq!(
            acknowledge_start(client, run["runId"].as_str().unwrap(), "test-studio").await,
            StatusCode::OK
        );
        run
    }

    #[tokio::test]
    async fn results_wait_for_late_writes_and_restore_sequence_order() {
        let client = test_client().await;
        let submit = {
            let client = client.clone();
            tokio::spawn(async move { client.submit(request("ordered-run")).await.unwrap() })
        };

        let poll = dispatch(&client).await;
        assert_eq!(poll["runId"], "ordered-run");

        let http = reqwest::Client::new();
        let result_request = {
            let http = http.clone();
            let url = client.test_url().to_string();
            tokio::spawn(async move {
                http.post(format!("{url}/results"))
                    .json(&json!({
                        "runId": "ordered-run",
                        "success": true,
                        "expectedWriteCount": 2,
                    }))
                    .send()
                    .await
                    .unwrap()
            })
        };

        // Deliver the second chunk first, after /results is already waiting.
        http.post(format!("{}/write", client.test_url()))
            .header(RUN_ID_HEADER, "ordered-run")
            .header(WRITE_SEQUENCE_HEADER, "2")
            .body("second")
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        assert!(!result_request.is_finished());
        http.post(format!("{}/write", client.test_url()))
            .header(RUN_ID_HEADER, "ordered-run")
            .header(WRITE_SEQUENCE_HEADER, "1")
            .body("first")
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();

        assert!(result_request.await.unwrap().status().is_success());
        match submit.await.unwrap() {
            BrokerRunResponse::Finished { success, output } => {
                assert!(success);
                assert_eq!(output, "firstsecond");
            }
            other => panic!("unexpected outcome: {other:?}"),
        }
    }

    #[tokio::test]
    async fn stale_run_ids_cannot_write_or_complete_an_active_run() {
        let client = test_client().await;
        let submit = {
            let client = client.clone();
            tokio::spawn(async move { client.submit(request("current-run")).await.unwrap() })
        };
        dispatch(&client).await;
        let http = reqwest::Client::new();

        let stale_write = http
            .post(format!("{}/write", client.test_url()))
            .header(RUN_ID_HEADER, "previous-run")
            .header(WRITE_SEQUENCE_HEADER, "1")
            .body("stale")
            .send()
            .await
            .unwrap();
        assert_eq!(stale_write.status(), StatusCode::CONFLICT);

        let stale_result = http
            .post(format!("{}/results", client.test_url()))
            .json(&json!({
                "runId": "previous-run",
                "success": true,
                "expectedWriteCount": 0,
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(stale_result.status(), StatusCode::CONFLICT);

        http.post(format!("{}/results", client.test_url()))
            .json(&json!({
                "runId": "current-run",
                "success": true,
                "expectedWriteCount": 0,
            }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        assert!(matches!(
            submit.await.unwrap(),
            BrokerRunResponse::Finished { success: true, .. }
        ));
    }

    #[tokio::test]
    async fn completion_promotes_the_next_queued_run_without_an_extra_poll() {
        let client = test_client().await;
        let first = {
            let client = client.clone();
            tokio::spawn(async move { client.submit(request("first-run")).await.unwrap() })
        };
        tokio::time::sleep(Duration::from_millis(10)).await;
        let second = {
            let client = client.clone();
            tokio::spawn(async move { client.submit(request("second-run")).await.unwrap() })
        };

        let first_poll = dispatch(&client).await;
        assert_eq!(first_poll["runId"], "first-run");
        reqwest::Client::new()
            .post(format!("{}/results", client.test_url()))
            .json(&json!({
                "runId": "first-run",
                "success": true,
                "expectedWriteCount": 0,
            }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        assert!(matches!(
            first.await.unwrap(),
            BrokerRunResponse::Finished { .. }
        ));

        let second_poll = dispatch(&client).await;
        assert_eq!(second_poll["runId"], "second-run");
        reqwest::Client::new()
            .post(format!("{}/results", client.test_url()))
            .json(&json!({
                "runId": "second-run",
                "success": true,
                "expectedWriteCount": 0,
            }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        assert!(matches!(
            second.await.unwrap(),
            BrokerRunResponse::Finished { .. }
        ));
    }

    #[tokio::test]
    async fn abandoned_active_submitter_promotes_the_next_live_waiter() {
        let client = test_client().await;
        let abandoned = {
            let client = client.clone();
            tokio::spawn(async move { client.submit(request("abandoned-run")).await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        let next = {
            let client = client.clone();
            tokio::spawn(async move { client.submit(request("live-run")).await.unwrap() })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        abandoned.abort();
        tokio::time::sleep(Duration::from_millis(350)).await;

        let dispatched = dispatch(&client).await;
        assert_eq!(dispatched["runId"], "live-run");
        reqwest::Client::new()
            .post(format!("{}/results", client.test_url()))
            .json(&json!({
                "runId": "live-run",
                "success": true,
                "expectedWriteCount": 0,
            }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        assert!(matches!(
            next.await.unwrap(),
            BrokerRunResponse::Finished { .. }
        ));
    }

    #[tokio::test]
    async fn cancellation_after_start_waits_for_plugin_ack_then_promotes() {
        let client = test_client().await;
        let first = {
            let client = client.clone();
            tokio::spawn(async move { client.submit(request("started-cancel")).await.unwrap() })
        };
        tokio::time::sleep(Duration::from_millis(10)).await;
        let second = {
            let client = client.clone();
            tokio::spawn(async move { client.submit(request("after-cancel")).await.unwrap() })
        };
        dispatch(&client).await;
        let http = reqwest::Client::new();
        assert_eq!(
            http.post(format!("{}/cancel", client.test_url()))
                .json(&json!({ "runId": "started-cancel" }))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        let status: Value = http
            .post(format!("{}/run-status", client.test_url()))
            .json(&json!({
                "runId": "started-cancel",
                "studioId": "test-studio",
            }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(status["cancelled"], true);

        let before_ack: Value = http
            .post(format!("{}/poll", client.test_url()))
            .json(&json!({
                "protocolVersion": PROTOCOL_VERSION,
                "rojoConnected": true,
                "studioId": "test-studio",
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
        assert_eq!(before_ack["run"], false);
        assert!(before_ack["probe"].is_null());

        http.post(format!("{}/run-error", client.test_url()))
            .json(&json!({
                "runId": "started-cancel",
                "message": "Test run was cancelled by its MCP caller",
                "expectedWriteCount": 0,
                "outputComplete": false,
            }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        assert!(matches!(
            first.await.unwrap(),
            BrokerRunResponse::RunError { message, .. } if message.contains("cancelled")
        ));

        let next_dispatch = dispatch(&client).await;
        assert_eq!(next_dispatch["runId"], "after-cancel");
        http.post(format!("{}/results", client.test_url()))
            .json(&json!({
                "runId": "after-cancel",
                "success": true,
                "expectedWriteCount": 0,
            }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        assert!(matches!(
            second.await.unwrap(),
            BrokerRunResponse::Finished { .. }
        ));
    }

    #[tokio::test]
    async fn identical_write_and_completion_retries_are_idempotent_but_conflicts_are_rejected() {
        let client = test_client().await;
        let submit = {
            let client = client.clone();
            tokio::spawn(async move { client.submit(request("retry-run")).await.unwrap() })
        };
        dispatch(&client).await;
        let http = reqwest::Client::new();
        for _ in 0..2 {
            let response = http
                .post(format!("{}/write", client.test_url()))
                .header(RUN_ID_HEADER, "retry-run")
                .header(WRITE_SEQUENCE_HEADER, "1")
                .body("same bytes")
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
        }
        let conflicting_write = http
            .post(format!("{}/write", client.test_url()))
            .header(RUN_ID_HEADER, "retry-run")
            .header(WRITE_SEQUENCE_HEADER, "1")
            .body("different bytes")
            .send()
            .await
            .unwrap();
        assert_eq!(conflicting_write.status(), StatusCode::CONFLICT);

        let result = json!({
            "runId": "retry-run",
            "success": true,
            "expectedWriteCount": 1,
        });
        for _ in 0..2 {
            assert_eq!(
                http.post(format!("{}/results", client.test_url()))
                    .json(&result)
                    .send()
                    .await
                    .unwrap()
                    .status(),
                StatusCode::OK
            );
        }
        assert!(matches!(
            submit.await.unwrap(),
            BrokerRunResponse::Finished { success: true, .. }
        ));
        let conflicting_completion = http
            .post(format!("{}/results", client.test_url()))
            .json(&json!({
                "runId": "retry-run",
                "success": false,
                "expectedWriteCount": 1,
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(conflicting_completion.status(), StatusCode::CONFLICT);
        let late_error = http
            .post(format!("{}/run-error", client.test_url()))
            .json(&json!({
                "runId": "retry-run",
                "message": "late timeout",
                "expectedWriteCount": 1,
                "outputComplete": true,
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(late_error.status(), StatusCode::CONFLICT);
    }

    fn source_digest(relative: &str, contents: &str) -> String {
        let mut digest = Sha256::new();
        digest.update(format!("0:{}:{}\n", relative.len(), contents.len()));
        digest.update(relative.as_bytes());
        digest.update(contents.as_bytes());
        format!("{:x}", digest.finalize())
    }

    #[test]
    fn timeout_response_preserves_buffered_output_in_sequence_order() {
        let (waiter, _receiver) = oneshot::channel();
        let mut active = active_from_queued(QueuedRun {
            request: request("timeout-output"),
            waiters: vec![waiter],
        });
        active.writes.insert(2, "second".into());
        active.writes.insert(1, "first".into());
        assert!(matches!(
            timed_out_response(&active),
            BrokerRunResponse::TimedOut { output } if output == "firstsecond"
        ));
    }

    #[tokio::test]
    async fn compiler_error_before_start_is_never_acknowledged_as_a_started_retry() {
        let temp = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(temp.path().join("src")).unwrap();
        std::fs::create_dir_all(temp.path().join("out")).unwrap();
        std::fs::create_dir_all(temp.path().join("status")).unwrap();
        let initial_source = "export {}\n";
        std::fs::write(temp.path().join("src/test.ts"), initial_source).unwrap();
        std::thread::sleep(Duration::from_millis(10));
        std::fs::write(temp.path().join("out/generation.luau"), "return \"g1\"\n").unwrap();
        std::fs::write(
            temp.path().join("status/compiler.json"),
            json!({
                "status": "success",
                "generation": "g1",
                "sourceDigest": source_digest("test.ts", initial_source),
                "diagnostics": "",
            })
            .to_string(),
        )
        .unwrap();

        let mut run = request("pre-start-error");
        run.project_root = temp.path().to_path_buf();
        run.config.freshness = Some(FreshnessConfig {
            timeout_seconds: 2,
            markers: vec![FreshnessMarkerConfig {
                file: "out/generation.luau".into(),
                instance: "ReplicatedStorage/tests/generation".into(),
                status_file: Some("status/compiler.json".into()),
                source_roots: vec!["src".into()],
                source_extensions: vec!["ts".into()],
            }],
            rojo_sources: Vec::new(),
        });
        let client = test_client().await;
        let submit = {
            let client = client.clone();
            tokio::spawn(async move { client.submit(run).await.unwrap() })
        };
        let dispatched = probe_and_dispatch(&client, "error-studio").await;
        assert_eq!(dispatched["runId"], "pre-start-error");

        let changed_source = "export const broken = true\n";
        std::fs::write(temp.path().join("src/test.ts"), changed_source).unwrap();
        std::fs::write(
            temp.path().join("status/compiler.json"),
            json!({
                "status": "error",
                "generation": "g2",
                "sourceDigest": source_digest("test.ts", changed_source),
                "diagnostics": "exact compiler failure",
            })
            .to_string(),
        )
        .unwrap();

        assert_eq!(
            acknowledge_start(&client, "pre-start-error", "error-studio").await,
            StatusCode::CONFLICT
        );
        assert_eq!(
            acknowledge_start(&client, "pre-start-error", "error-studio").await,
            StatusCode::CONFLICT,
            "a retry must not turn the pre-start terminal completion into an ACK"
        );
        match submit.await.unwrap() {
            BrokerRunResponse::BuildNotReady { message } => {
                assert!(message.contains("exact compiler failure"));
            }
            other => panic!("unexpected outcome: {other:?}"),
        }
    }

    #[tokio::test]
    async fn only_the_studio_that_passed_its_own_probe_can_start_a_run() {
        let client = test_client().await;
        let submit = {
            let client = client.clone();
            tokio::spawn(async move { client.submit(request("routed-run")).await.unwrap() })
        };
        let http = reqwest::Client::new();
        let poll = |studio_id: &'static str, probe: Value| {
            http.post(format!("{}/poll", client.test_url()))
                .json(&json!({
                    "protocolVersion": PROTOCOL_VERSION,
                    "rojoConnected": true,
                    "studioId": studio_id,
                    "placeId": 0,
                    "gameId": 0,
                    "rojoConnectionUrl": "http://localhost:34872",
                    "probe": probe,
                }))
        };

        let probe_a: Value = loop {
            let response = poll("studio-a", Value::Null)
                .send()
                .await
                .unwrap()
                .json::<Value>()
                .await
                .unwrap();
            if !response["probe"].is_null() {
                break response;
            }
        };
        let probe_b: Value = poll("studio-b", Value::Null)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let stolen: Value = poll(
            "studio-b",
            json!({
                "runId": "routed-run",
                "token": probe_a["probe"]["token"],
                "matches": true,
                "reason": "",
            }),
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
        assert_eq!(stolen["run"], false);
        assert!(!stolen["probe"].is_null());

        let dispatched: Value = poll(
            "studio-a",
            json!({
                "runId": "routed-run",
                "token": probe_a["probe"]["token"],
                "matches": true,
                "reason": "",
            }),
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
        assert_eq!(dispatched["runId"], "routed-run");
        assert_eq!(
            acknowledge_start(&client, "routed-run", "studio-b").await,
            StatusCode::CONFLICT
        );
        assert_eq!(
            acknowledge_start(&client, "routed-run", "studio-a").await,
            StatusCode::OK
        );
        http.post(format!("{}/results", client.test_url()))
            .json(&json!({
                "runId": "routed-run",
                "success": true,
                "expectedWriteCount": 0,
            }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        assert!(matches!(
            submit.await.unwrap(),
            BrokerRunResponse::Finished { .. }
        ));

        // The second probe was genuinely distinct; this guards against accidental global-token
        // routing that would make two Studio windows interchangeable.
        assert_ne!(probe_a["probe"]["token"], probe_b["probe"]["token"]);
    }

    #[tokio::test]
    async fn source_change_after_dispatch_forces_a_new_probe_before_start() {
        let temp = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(temp.path().join("src")).unwrap();
        std::fs::create_dir_all(temp.path().join("out")).unwrap();
        std::fs::create_dir_all(temp.path().join("status")).unwrap();
        let write_generation = |generation: &str, source: &str| {
            std::fs::write(temp.path().join("src/test.ts"), source).unwrap();
            std::thread::sleep(Duration::from_millis(10));
            std::fs::write(
                temp.path().join("out/generation.luau"),
                format!("return {generation:?}\n"),
            )
            .unwrap();
            std::fs::write(
                temp.path().join("status/compiler.json"),
                json!({
                    "status": "success",
                    "generation": generation,
                    "sourceDigest": source_digest("test.ts", source),
                    "diagnostics": "",
                })
                .to_string(),
            )
            .unwrap();
        };
        write_generation("g1", "export const value = 1\n");

        let mut run = request("reprobe-run");
        run.project_root = temp.path().to_path_buf();
        run.config.freshness = Some(FreshnessConfig {
            timeout_seconds: 2,
            markers: vec![FreshnessMarkerConfig {
                file: "out/generation.luau".into(),
                instance: "ReplicatedStorage/tests/generation".into(),
                status_file: Some("status/compiler.json".into()),
                source_roots: vec!["src".into()],
                source_extensions: vec!["ts".into()],
            }],
            rojo_sources: Vec::new(),
        });
        let client = test_client().await;
        let submit = {
            let client = client.clone();
            tokio::spawn(async move { client.submit(run).await.unwrap() })
        };
        let first_dispatch = probe_and_dispatch(&client, "race-studio").await;
        assert_eq!(first_dispatch["runId"], "reprobe-run");

        write_generation("g2", "export const value = 2\n");
        assert_eq!(
            acknowledge_start(&client, "reprobe-run", "race-studio").await,
            StatusCode::TOO_EARLY
        );
        let second_dispatch = probe_and_dispatch(&client, "race-studio").await;
        assert_eq!(second_dispatch["freshness"][0]["source"], "return \"g2\"\n");
        assert_eq!(
            acknowledge_start(&client, "reprobe-run", "race-studio").await,
            StatusCode::OK
        );
        reqwest::Client::new()
            .post(format!("{}/results", client.test_url()))
            .json(&json!({
                "runId": "reprobe-run",
                "success": true,
                "expectedWriteCount": 0,
            }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        assert!(matches!(
            submit.await.unwrap(),
            BrokerRunResponse::Finished { .. }
        ));
    }

    #[tokio::test]
    async fn freshness_phase_gets_its_own_timeout_after_a_late_first_poll() {
        let temp = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(temp.path().join("src")).unwrap();
        std::fs::write(temp.path().join("src/test.ts"), "export {}\n").unwrap();
        let mut run = request("freshness-clock-run");
        run.project_root = temp.path().to_path_buf();
        run.connect_timeout_seconds = 1;
        run.config.freshness = Some(FreshnessConfig {
            timeout_seconds: 1,
            markers: vec![FreshnessMarkerConfig {
                file: "out/missing-generation.luau".into(),
                instance: "ReplicatedStorage/tests/generation".into(),
                status_file: Some("status/missing-compiler.json".into()),
                source_roots: vec!["src".into()],
                source_extensions: vec!["ts".into()],
            }],
            rojo_sources: Vec::new(),
        });
        let client = test_client().await;
        let submit = {
            let client = client.clone();
            tokio::spawn(async move { client.submit(run).await.unwrap() })
        };

        tokio::time::sleep(Duration::from_millis(800)).await;
        reqwest::Client::new()
            .post(format!("{}/poll", client.test_url()))
            .json(&json!({
                "protocolVersion": PROTOCOL_VERSION,
                "rojoConnected": true,
                "studioId": "freshness-studio",
                "placeId": 0,
                "gameId": 0,
                "rojoConnectionUrl": "http://localhost:34872",
                "probe": null,
            }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        tokio::time::sleep(Duration::from_millis(450)).await;
        assert!(
            !submit.is_finished(),
            "connect timeout must stop once the separate freshness phase begins"
        );
        match tokio::time::timeout(Duration::from_secs(2), submit)
            .await
            .unwrap()
            .unwrap()
        {
            BrokerRunResponse::BuildNotReady { message } => {
                assert!(message.contains("missing-compiler.json"));
            }
            other => panic!("unexpected outcome: {other:?}"),
        }
    }
}
