use crate::{broadcast, flag::Flag};
use agency_proxy_protocol::{ApprovalDecision, RunEvent, RunId, RunRequest, RunSnapshot, RunState};
use agent_abstraction::{
    Agent, AuthState, AuthStatus, Decision, EnvPolicy, Event, Permission, Probe, Request,
    VersionStatus, interrupt,
};
use futures::{
    channel::oneshot,
    future::{Either, select},
};
use nagoya::reactor::Handle;
use nagoya::sync::{Notify, RwLock};
use std::{
    collections::{BTreeMap, VecDeque},
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use thiserror::Error;

const MAX_REPLAY_EVENTS: usize = 2_048;

#[derive(Clone, Debug)]
pub struct SequencedEvent {
    pub run_id: RunId,
    pub sequence: u64,
    pub event: RunEvent,
}

#[derive(Debug)]
struct LiveRun {
    snapshot: RunSnapshot,
    journal: VecDeque<SequencedEvent>,
    replay_floor: u64,
    events: broadcast::Sender<SequencedEvent>,
    control: agent_abstraction::RunControl,
    cancel: Option<oneshot::Sender<()>>,
    completed: Arc<Flag>,
}

/// Owns provider runs across connection transports.
///
/// Under tokio the registry captured the daemon runtime's handle so that a
/// WebSocket shard or a disconnected client's runtime could not become the
/// accidental owner of provider tasks. Tasks now go to nagoya's shared pool,
/// which belongs to no connection. What the registry holds instead is the
/// reactor its provider processes are registered on, given to it by whoever
/// owns that reactor. There is no `Default`: a registry cannot conjure a
/// reactor without owning one.
#[derive(Clone)]
pub struct RuntimeRegistry {
    runs: Arc<RwLock<BTreeMap<RunId, LiveRun>>>,
    activity: RunActivity,
    reactor: Handle,
    provider_environment: Arc<BTreeMap<String, BTreeMap<String, String>>>,
}

impl std::fmt::Debug for RuntimeRegistry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let environment = self
            .provider_environment
            .iter()
            .map(|(provider, values)| {
                (
                    provider,
                    values
                        .keys()
                        .map(|variable| (variable, "[REDACTED]"))
                        .collect::<BTreeMap<_, _>>(),
                )
            })
            .collect::<BTreeMap<_, _>>();
        formatter
            .debug_struct("RuntimeRegistry")
            .field("runs", &self.runs)
            .field("activity", &self.activity)
            .field("reactor", &self.reactor)
            .field("provider_environment", &environment)
            .finish()
    }
}

/// How many accepted runs have not reached a terminal state.
///
/// This was a `tokio::sync::watch::Sender<usize>`. Only the count and a wake
/// on change were used, so it is an atomic and a `Notify`.
#[derive(Clone, Debug, Default)]
struct RunActivity {
    inner: Arc<ActivityState>,
}

#[derive(Debug, Default)]
struct ActivityState {
    active: AtomicUsize,
    changed: Notify,
}

impl RunActivity {
    fn started(&self) {
        self.inner.active.fetch_add(1, Ordering::SeqCst);
        self.inner.changed.notify_waiters();
    }

    fn finished(&self) {
        let (Ok(previous) | Err(previous)) =
            self.inner
                .active
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |active| {
                    Some(active.saturating_sub(1))
                });
        debug_assert!(previous > 0, "a run finished without being active");
        self.inner.changed.notify_waiters();
    }

    fn count(&self) -> usize {
        self.inner.active.load(Ordering::SeqCst)
    }

    async fn wait_until_idle(&self) {
        loop {
            // Created before the count is read: `Notify` snapshots its
            // broadcast generation here, so a run finishing between the read
            // and the await still wakes this waiter.
            let changed = self.inner.changed.notified();
            if self.count() == 0 {
                return;
            }
            changed.await;
        }
    }
}

pub struct Attachment {
    pub snapshot: RunSnapshot,
    pub replay: Vec<SequencedEvent>,
    pub events: broadcast::Receiver<SequencedEvent>,
}

#[derive(Debug, Error)]
pub enum RuntimeError {
    #[error("run already exists")]
    Conflict,
    #[error("run does not exist")]
    NotFound,
    #[error("requested replay sequence {requested} is older than retained sequence {earliest}")]
    ReplayExpired { requested: u64, earliest: u64 },
    #[error("unsupported provider: {0}")]
    Provider(String),
    #[error("unsupported permission: {0}")]
    Permission(String),
    #[error("agent run could not start: {0}")]
    Start(String),
    #[error("agent control failed: {0}")]
    Control(String),
}

impl RuntimeRegistry {
    /// An empty registry whose provider processes are registered on
    /// `reactor`. The caller owns the reactor and must keep it running for as
    /// long as any run it started may still be live.
    #[must_use]
    pub fn new(reactor: Handle) -> Self {
        Self::with_provider_environment(reactor, BTreeMap::new())
    }

    /// An empty registry with provider-specific environment variables applied
    /// to authentication probes, runs, and session interruption.
    #[must_use]
    pub fn with_provider_environment(
        reactor: Handle,
        provider_environment: BTreeMap<String, BTreeMap<String, String>>,
    ) -> Self {
        Self {
            runs: Arc::default(),
            activity: RunActivity::default(),
            reactor,
            provider_environment: Arc::new(provider_environment),
        }
    }

    /// Run `future` on the pool that owns this registry's provider tasks.
    ///
    /// For work started from a transport whose own executor is not the pool,
    /// such as an endpoint-libs WebSocket handler, which is polled in place on
    /// that server's reactor thread and has no spawner of its own.
    pub(crate) fn spawn<F>(&self, future: F) -> nagoya::JoinHandle<F::Output>
    where
        F: std::future::Future + Send + 'static,
        F::Output: Send + 'static,
    {
        nagoya::spawn(future)
    }

    pub async fn account_usage(&self) -> Vec<agency_proxy_protocol::ProviderAccountUsage> {
        let reactor = &self.reactor;
        futures::future::join_all(PROVIDER_IDS.map(|provider_id| async move {
            let provider = provider_id.to_string();
            let Ok(agent) = agent_for_provider(provider_id) else {
                unreachable!("PROVIDER_IDS lists only known providers");
            };
            if provider_id == "claude-api" {
                return claude_api_account_usage(
                    provider,
                    self.provider_environment.get("claude-api"),
                    reactor,
                )
                .await;
            }
            if agent == Agent::Gemini {
                let live = agent.account_usage(reactor).await;
                let swap = gemini_agy_core_usage();
                if let (Ok(usage), Some(swap_val)) = (&live, &swap) {
                    let mut val = serde_json::to_value(usage).unwrap_or_default();
                    if let Some(obj) = val.as_object_mut() {
                        if let Some(accounts) = swap_val.get("accounts") {
                            obj.insert("agySwapAccounts".to_string(), accounts.clone());
                        }
                        if let Some(email) = swap_val.get("active_email") {
                            obj.insert("email".to_string(), email.clone());
                        }
                        if let Some(plan) = swap_val.get("plan") {
                            obj.insert("plan".to_string(), plan.clone());
                        }
                    }
                    return agency_proxy_protocol::ProviderAccountUsage {
                        provider,
                        supported: true,
                        usage: Some(val),
                        error: None,
                    };
                }
                if let Some(swap_val) = swap {
                    return agency_proxy_protocol::ProviderAccountUsage {
                        provider,
                        supported: true,
                        usage: Some(swap_val),
                        error: None,
                    };
                }
            }
            if !agent.reports_account_usage() {
                return agency_proxy_protocol::ProviderAccountUsage {
                    provider,
                    supported: false,
                    usage: None,
                    error: None,
                };
            }
            match agent.account_usage(reactor).await {
                Ok(usage) => agency_proxy_protocol::ProviderAccountUsage {
                    provider,
                    supported: true,
                    usage: serde_json::to_value(usage).ok(),
                    error: None,
                },
                Err(error) => agency_proxy_protocol::ProviderAccountUsage {
                    provider,
                    supported: true,
                    usage: None,
                    error: Some(error.to_string()),
                },
            }
        }))
        .await
    }

    pub async fn probe_providers(&self) -> Vec<agency_proxy_protocol::ProviderStatus> {
        let reactor = &self.reactor;
        let provider_environment = &self.provider_environment;
        futures::future::join_all(PROVIDER_IDS.map(|provider_id| async move {
            let Ok(agent) = agent_for_provider(provider_id) else {
                unreachable!("PROVIDER_IDS lists only known providers");
            };
            {
                let probe = Probe::run(agent, reactor).await;
                let environment = effective_environment(provider_environment, provider_id);
                let claude_api_key_missing = provider_id == "claude-api"
                    && !environment
                        .as_ref()
                        .is_some_and(|values| values.contains_key("ANTHROPIC_API_KEY"));
                let environment_pairs = environment.iter().flat_map(|values| values.iter());
                let auth = if provider_id == "claude" {
                    // Ask the subscription login, never an inherited API key.
                    AuthStatus::check_bin_with_env_removed(
                        agent,
                        agent.bin(),
                        environment_pairs,
                        CLAUDE_CREDENTIAL_VARIABLES,
                        reactor,
                    )
                    .await
                } else {
                    AuthStatus::check_with_env(agent, environment_pairs, reactor).await
                };
                let installed =
                    !matches!(probe, Err(agent_abstraction::Error::NotInstalled { .. }));
                let probe = probe.ok();
                let version = probe
                    .as_ref()
                    .and_then(|value| value.version.as_ref().map(ToString::to_string));
                let outdated = probe
                    .as_ref()
                    .is_some_and(|value| matches!(value.status, VersionStatus::Older));
                let (auth_state, detail, auth_method, mut account, mut plan, login_hint) =
                    match auth {
                        Ok(status) => (
                            match status.state {
                                AuthState::LoggedIn => "logged_in",
                                AuthState::LoggedOut => "logged_out",
                                AuthState::Unknown => "unknown",
                                _ => "unknown",
                            }
                            .to_string(),
                            status.detail,
                            status.method,
                            status.account,
                            status.plan,
                            status.login_hint.to_string(),
                        ),
                        Err(error) => (
                            "unknown".into(),
                            error.to_string(),
                            None,
                            None,
                            None,
                            String::new(),
                        ),
                    };
                if agent == Agent::Gemini
                    && (account.is_none() || plan.is_none())
                    && let Some((swap_email, swap_plan)) = gemini_agy_core_active_identity()
                {
                    if account.is_none() {
                        account = Some(swap_email);
                    }
                    if plan.is_none() {
                        plan = swap_plan;
                    }
                }
                let mut auth_state = auth_state;
                let mut detail = detail;
                let mut auth_method = auth_method;
                let mut login_hint = login_hint;
                let models = claude_models(provider_id, agent);
                match provider_id {
                    "claude" => auth_method = Some("subscription".into()),
                    "claude-api" => {
                        auth_method = Some("api_key".into());
                        if claude_api_key_missing {
                            auth_state = "logged_out".into();
                            detail = "ANTHROPIC_API_KEY is not configured for claude-api".into();
                            login_hint = "set ANTHROPIC_API_KEY for claude-api".into();
                            account = None;
                            plan = None;
                        } else {
                            auth_state = "logged_in".into();
                        }
                    }
                    _ => {}
                }
                agency_proxy_protocol::ProviderStatus {
                    provider: provider_id.into(),
                    installed,
                    version,
                    outdated,
                    auth_state,
                    detail,
                    auth_method,
                    account,
                    plan,
                    login_hint,
                    models,
                }
            }
        }))
        .await
    }

    pub async fn start(&self, run_id: RunId, spec: RunRequest) -> Result<(), RuntimeError> {
        let registry = self.clone();
        // `None` is nagoya's JoinError: the pool went away before the task
        // could finish. A panic inside is rethrown here rather than returned,
        // where tokio returned it as an error, but provider starts do not
        // panic by design and a panic is a bug either way.
        self.spawn(async move { registry.start_owned(run_id, spec).await })
            .await
            .ok_or_else(|| RuntimeError::Start("proxy runtime stopped".into()))?
    }

    async fn start_owned(&self, run_id: RunId, spec: RunRequest) -> Result<(), RuntimeError> {
        if self.runs.read().await.contains_key(&run_id) {
            return Err(RuntimeError::Conflict);
        }
        let provider_environment =
            effective_environment(&self.provider_environment, &spec.provider);
        let mut request = build_request(spec.clone(), provider_environment.as_ref())?;
        let mut gemini_harvest: Option<String> = None;
        if spec.provider == "gemini"
            && let Ok(paths) = agy_core::Paths::detect()
        {
            let store = agy_core::Store::new(paths.clone());
            let vault = agy_core::Vault::new(paths.clone());
            if let Ok(accounts) = store.load()
                && !accounts.is_empty()
            {
                let requested = spec
                    .environment
                    .get("AGY_ACCOUNT")
                    .or_else(|| {
                        provider_environment
                            .as_ref()
                            .and_then(|e| e.get("AGY_ACCOUNT"))
                    })
                    .map(String::as_str);
                let selected_email = requested
                    .and_then(|email| accounts.resolve(email).map(ToString::to_string))
                    .or_else(|| {
                        let settings = store.load_settings().unwrap_or_default();
                        agy_core::policy::recommend(
                            &accounts,
                            accounts.order.first().map(String::as_str),
                            Some(agy_core::ModelFamily::Gemini),
                            settings.default_policy,
                            settings.min_remaining_pct,
                            None,
                            agy_core::wall_unix_secs(),
                        )
                        .selected_email
                    });
                if let Some(email) = selected_email
                    && let Ok(prep) =
                        agy_core::prepare_isolated_agy_env(&paths, &store, &vault, &email)
                {
                    if spec.binary.is_none() {
                        request = request.bin(prep.agy_bin);
                    }
                    request = request
                        .env("HOME", prep.overlay_home)
                        .env("WSL_INTEROP", "1")
                        .env("AGY_SWAP_SKIP_SYNC", "1")
                        .env("CARGO_HOME", prep.cargo_home)
                        .env("RUSTUP_HOME", prep.rustup_home)
                        .env("GIT_CONFIG_GLOBAL", prep.git_config_global);
                    gemini_harvest = Some(prep.email);
                }
            }
        }
        let mut run = agent_abstraction::stream(&request, &self.reactor)
            .map_err(|error| RuntimeError::Start(error.to_string()))?;
        let control = run.control();
        let (events, _) = broadcast::channel(256);
        let (cancel, mut cancelled) = oneshot::channel();
        let completed = Arc::new(Flag::default());
        let snapshot = RunSnapshot {
            run_id: run_id.clone(),
            state: RunState::Starting,
            provider: spec.provider,
            model: spec.model,
            provider_session_id: spec.resume_session_id,
            latest_sequence: 0,
            acknowledged_sequence: 0,
            workspace_roots: spec.workspace_roots,
            metadata: spec.metadata,
        };
        {
            let mut runs = self.runs.write().await;
            if runs.contains_key(&run_id) {
                return Err(RuntimeError::Conflict);
            }
            runs.insert(
                run_id.clone(),
                LiveRun {
                    snapshot,
                    journal: VecDeque::new(),
                    replay_floor: 0,
                    events,
                    control,
                    cancel: Some(cancel),
                    completed,
                },
            );
            self.activity.started();
        }

        let registry = self.clone();
        // Detached, as tokio's spawn was: the run outlives the request that
        // started it and ends on its own terminal event or on cancellation.
        drop(self.spawn(async move {
            loop {
                // `select` polls its first argument first, which is the
                // `biased;` ordering the tokio version asked for: a pending
                // cancellation wins over an event that is ready at the same
                // time. The cancellation receiver is borrowed, so losing to an
                // event leaves it armed for the next turn; the `recv` future is
                // dropped at the end of this statement either way, which frees
                // `run` for `cancel` below. A dropped sender resolves the
                // receiver too, exactly as `&mut cancelled` did under tokio.
                let event = match select(&mut cancelled, pin!(run.recv())).await {
                    Either::Left(_) => None,
                    Either::Right((event, _)) => Some(event),
                };
                let Some(event) = event else {
                    // Cooperative cancellation gives interactive providers
                    // their protocol-level interrupt before the abstraction's
                    // bounded process-group fallback. Dropping this handle
                    // skipped Codex `turn/interrupt`, leaving the server-owned
                    // turn alive after AgencyProxy reported it canceled.
                    let _ = run.cancel().await;
                    if let Some(email) = gemini_harvest.as_deref()
                        && let Ok(paths) = agy_core::Paths::detect()
                    {
                        let store = agy_core::Store::new(paths.clone());
                        let vault = agy_core::Vault::new(paths.clone());
                        let _ = agy_core::harvest_overlay_home(&paths, &store, &vault, email);
                    }
                    registry
                        .publish_error(&run_id, "the run was canceled".into(), RunState::Canceled)
                        .await;
                    return;
                };
                let Some(event) = event else { break };
                registry.publish_provider(&run_id, event).await;
            }
            let finish_res = run.finish().await;
            if let Some(email) = gemini_harvest.as_deref()
                && let Ok(paths) = agy_core::Paths::detect()
            {
                let store = agy_core::Store::new(paths.clone());
                let vault = agy_core::Vault::new(paths.clone());
                let _ = agy_core::harvest_overlay_home(&paths, &store, &vault, email);
            }
            match finish_res {
                Ok(outcome) => {
                    let state = if outcome.is_ok() {
                        RunState::Completed
                    } else {
                        RunState::Failed
                    };
                    registry.publish_finished(&run_id, outcome, state).await;
                }
                Err(error) => {
                    registry
                        .publish_error(&run_id, error.to_string(), RunState::Failed)
                        .await
                }
            }
        }));
        Ok(())
    }

    pub async fn list(&self) -> Vec<RunSnapshot> {
        self.runs
            .read()
            .await
            .values()
            .map(|run| run.snapshot.clone())
            .collect()
    }

    pub async fn active_count(&self) -> usize {
        self.activity.count()
    }

    /// Wait until every run accepted by this registry reaches a terminal state.
    pub async fn wait_until_idle(&self) {
        self.activity.wait_until_idle().await;
    }

    pub async fn attach(&self, run_id: &RunId, after: u64) -> Result<Attachment, RuntimeError> {
        let runs = self.runs.read().await;
        let run = runs.get(run_id).ok_or(RuntimeError::NotFound)?;
        if after < run.replay_floor {
            return Err(RuntimeError::ReplayExpired {
                requested: after,
                earliest: run.replay_floor,
            });
        }
        Ok(Attachment {
            snapshot: run.snapshot.clone(),
            replay: run
                .journal
                .iter()
                .filter(|event| event.sequence > after)
                .cloned()
                .collect(),
            events: run.events.subscribe(),
        })
    }

    pub async fn acknowledge(&self, run_id: &RunId, through: u64) -> Result<(), RuntimeError> {
        let mut runs = self.runs.write().await;
        let run = runs.get_mut(run_id).ok_or(RuntimeError::NotFound)?;
        let through = through.min(run.snapshot.latest_sequence);
        run.snapshot.acknowledged_sequence = run.snapshot.acknowledged_sequence.max(through);
        while run
            .journal
            .front()
            .is_some_and(|event| event.sequence <= run.snapshot.acknowledged_sequence)
        {
            run.journal.pop_front();
        }
        Ok(())
    }

    pub async fn inject(&self, run_id: &RunId, body: &str) -> Result<(), RuntimeError> {
        let control = self.control(run_id).await?;
        control
            .send(body)
            .await
            .map_err(|error| RuntimeError::Control(error.to_string()))
    }

    pub async fn decide(
        &self,
        run_id: &RunId,
        approval_id: &str,
        decision: ApprovalDecision,
    ) -> Result<(), RuntimeError> {
        let control = self.control(run_id).await?;
        let decision = match decision {
            ApprovalDecision::AllowOnce | ApprovalDecision::AllowSimilar => Decision::Allow,
            ApprovalDecision::Deny => Decision::deny(),
        };
        control
            .respond(approval_id, &decision)
            .await
            .map_err(|error| RuntimeError::Control(error.to_string()))
    }

    pub async fn cancel(&self, run_id: &RunId) -> Result<(), RuntimeError> {
        // Take the completion flag before delivering cancellation. A fast
        // provider can emit its terminal event in the same scheduling turn;
        // the flag stays set once set, so the acknowledgement is race-free.
        let (cancel, completed) = {
            let mut runs = self.runs.write().await;
            let run = runs.get_mut(run_id).ok_or(RuntimeError::NotFound)?;
            let cancel = run.cancel.take().ok_or(RuntimeError::Conflict)?;
            (cancel, Arc::clone(&run.completed))
        };
        let _ = cancel.send(());
        wait_until_completed(completed).await;
        Ok(())
    }

    /// Interrupt an orphaned provider turn without submitting a new prompt.
    pub async fn interrupt_session(
        &self,
        provider: &str,
        session_id: &str,
        binary: Option<String>,
    ) -> Result<bool, RuntimeError> {
        let agent = agent_for_provider(provider)?;
        let session_id = session_id.trim();
        if session_id.is_empty() {
            return Err(RuntimeError::Provider("the session id is empty".into()));
        }
        let mut request = Request::new(agent, "")
            .resume(session_id)
            .permission(Permission::ReadOnly);
        if let Some(environment) = effective_environment(&self.provider_environment, provider) {
            for (name, value) in environment {
                request = request.env(name, value);
            }
        }
        request = apply_claude_billing(request, provider);
        if let Some(binary) = binary.filter(|value| !value.is_empty()) {
            request = request.bin(binary);
        }
        interrupt(&request, &self.reactor)
            .await
            .map_err(|error| RuntimeError::Control(error.to_string()))
    }

    /// Cooperatively stop every provider run that has not reached a terminal
    /// state. Returns the number of runs signalled.
    pub async fn cancel_all(&self) -> usize {
        let mut runs = self.runs.write().await;
        runs.values_mut()
            .filter(|run| {
                matches!(
                    run.snapshot.state,
                    RunState::Starting
                        | RunState::Running
                        | RunState::WaitingApproval
                        | RunState::Finishing
                )
            })
            .filter_map(|run| run.cancel.take())
            .map(|cancel| {
                let _ = cancel.send(());
            })
            .count()
    }

    async fn control(&self, run_id: &RunId) -> Result<agent_abstraction::RunControl, RuntimeError> {
        self.runs
            .read()
            .await
            .get(run_id)
            .map(|run| run.control.clone())
            .ok_or(RuntimeError::NotFound)
    }

    async fn publish_provider(&self, run_id: &RunId, event: Event) {
        let (event, state, session) = match event {
            Event::Started { session, model } => (
                RunEvent::SessionOpened {
                    provider_session_id: session.clone(),
                    model,
                },
                RunState::Running,
                Some(session),
            ),
            Event::Thinking(text) => (RunEvent::Reasoning(text), RunState::Running, None),
            Event::Text(text) => (RunEvent::Text(text), RunState::Running, None),
            Event::MessageBoundary => (RunEvent::MessageBoundary, RunState::Running, None),
            Event::ToolCall { id, name, input } => (
                RunEvent::ToolCall { id, name, input },
                RunState::Running,
                None,
            ),
            Event::ToolResult { id, ok, output } => (
                RunEvent::ToolResult { id, ok, output },
                RunState::Running,
                None,
            ),
            Event::ApprovalRequest(approval) => (
                RunEvent::ApprovalRequested {
                    approval_id: approval.id,
                    title: approval.tool,
                    detail: approval.input,
                },
                RunState::WaitingApproval,
                None,
            ),
            Event::Usage(value) => match serde_json::to_value(value) {
                Ok(value) => (RunEvent::Usage(value), RunState::Running, None),
                Err(error) => {
                    self.publish_error(run_id, error.to_string(), RunState::Failed)
                        .await;
                    return;
                }
            },
            Event::RateLimit(value) => match serde_json::to_value(value) {
                Ok(value) => (RunEvent::RateLimit(value), RunState::Running, None),
                Err(error) => {
                    self.publish_error(run_id, error.to_string(), RunState::Failed)
                        .await;
                    return;
                }
            },
            Event::Compaction(value) => match serde_json::to_value(value) {
                Ok(value) => (RunEvent::Compaction(value), RunState::Running, None),
                Err(error) => {
                    self.publish_error(run_id, error.to_string(), RunState::Failed)
                        .await;
                    return;
                }
            },
            Event::Commands(value) => match serde_json::to_value(value) {
                Ok(value) => (RunEvent::Commands(value), RunState::Running, None),
                Err(error) => {
                    self.publish_error(run_id, error.to_string(), RunState::Failed)
                        .await;
                    return;
                }
            },
            _ => return,
        };
        self.publish(run_id, event, Some(state), session).await;
    }

    async fn publish_finished(
        &self,
        run_id: &RunId,
        outcome: agent_abstraction::Outcome,
        state: RunState,
    ) {
        match serde_json::to_value(outcome) {
            Ok(outcome) => {
                self.publish(run_id, RunEvent::Finished(outcome), Some(state), None)
                    .await
            }
            Err(error) => {
                self.publish_error(run_id, error.to_string(), RunState::Failed)
                    .await
            }
        }
    }

    async fn publish_error(&self, run_id: &RunId, error: String, state: RunState) {
        self.publish(run_id, RunEvent::Failed(error), Some(state), None)
            .await;
    }

    async fn publish(
        &self,
        run_id: &RunId,
        event: RunEvent,
        state: Option<RunState>,
        session: Option<String>,
    ) {
        let mut runs = self.runs.write().await;
        let Some(run) = runs.get_mut(run_id) else {
            return;
        };
        run.snapshot.latest_sequence += 1;
        let was_active = is_active_state(&run.snapshot.state);
        if let Some(state) = state {
            run.snapshot.state = state;
        }
        let finished = was_active && !is_active_state(&run.snapshot.state);
        if let Some(session) = session {
            run.snapshot.provider_session_id = Some(session);
        }
        let event = SequencedEvent {
            run_id: run_id.clone(),
            sequence: run.snapshot.latest_sequence,
            event,
        };
        push_journal(&mut run.journal, &mut run.replay_floor, event.clone());
        let _ = run.events.send(event);
        if finished {
            run.completed.set();
            self.activity.finished();
        }
    }
}

async fn wait_until_completed(completed: Arc<Flag>) {
    completed.wait().await;
}

fn is_active_state(state: &RunState) -> bool {
    matches!(
        state,
        RunState::Starting | RunState::Running | RunState::WaitingApproval | RunState::Finishing
    )
}

fn push_journal(
    journal: &mut VecDeque<SequencedEvent>,
    replay_floor: &mut u64,
    event: SequencedEvent,
) {
    journal.push_back(event);
    while journal.len() > MAX_REPLAY_EVENTS {
        if let Some(expired) = journal.pop_front() {
            *replay_floor = (*replay_floor).max(expired.sequence);
        }
    }
}

/// Every provider id the proxy reports, in listing order. `claude` and
/// `claude-api` are the same binary billed differently.
const PROVIDER_IDS: [&str; 6] = ["claude", "claude-api", "codex", "copilot", "grok", "gemini"];

/// Variables that decide whether the Claude CLI bills API credits.
const CLAUDE_CREDENTIAL_VARIABLES: &[&str] = &["ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN"];

/// The environment a provider actually receives from the daemon config.
///
/// `claude` never carries a credential variable. `claude-api` takes its own
/// entry, falling back to the deprecated `claude.ANTHROPIC_API_KEY`.
fn effective_environment(
    all: &BTreeMap<String, BTreeMap<String, String>>,
    provider: &str,
) -> Option<BTreeMap<String, String>> {
    match provider {
        "claude" => all.get("claude").map(|environment| {
            let mut environment = environment.clone();
            for name in CLAUDE_CREDENTIAL_VARIABLES {
                environment.remove(*name);
            }
            environment
        }),
        "claude-api" => {
            let mut environment = all.get("claude-api").cloned().unwrap_or_default();
            if !environment.contains_key("ANTHROPIC_API_KEY")
                && let Some(key) = all
                    .get("claude")
                    .and_then(|legacy| legacy.get("ANTHROPIC_API_KEY"))
            {
                static NOTE: std::sync::Once = std::sync::Once::new();
                NOTE.call_once(|| {
                    eprintln!(
                        "agency-proxy: providerEnvironment.claude.ANTHROPIC_API_KEY is deprecated; \
                         move it to providerEnvironment[\"claude-api\"]"
                    );
                });
                environment.insert("ANTHROPIC_API_KEY".into(), key.clone());
            }
            environment.remove(ADMIN_KEY_VARIABLE);
            (!environment.is_empty()).then_some(environment)
        }
        other => all.get(other).cloned(),
    }
}

/// Stop the Claude child from inheriting a credential from the daemon's own
/// environment. `claude-api` passes its key explicitly, so neither provider
/// needs the inherited one.
fn apply_claude_billing(request: Request, provider: &str) -> Request {
    if !matches!(provider, "claude" | "claude-api") {
        return request;
    }
    let inherited = Agent::Claude
        .essential_env()
        .into_iter()
        .filter(|name| !CLAUDE_CREDENTIAL_VARIABLES.contains(name) && *name != ADMIN_KEY_VARIABLE)
        .map(String::from)
        .collect();
    request.env_policy(EnvPolicy::Only(inherited))
}

/// The models a Claude provider offers, tagged with how that provider bills.
/// Uses the crate's compiled catalogue because the CLI cannot list models
/// headlessly. Other providers report none.
fn claude_models(provider: &str, agent: Agent) -> Vec<agency_proxy_protocol::ProviderModel> {
    let billing = match provider {
        "claude" => "subscription",
        "claude-api" => "api",
        _ => return Vec::new(),
    };
    agent
        .models()
        .into_iter()
        .filter(|model| !model.is_retired())
        .map(|model| agency_proxy_protocol::ProviderModel {
            id: model.id.to_string(),
            label: model.name.to_string(),
            billing: billing.into(),
        })
        .collect()
}

fn agent_for_provider(provider: &str) -> Result<Agent, RuntimeError> {
    match provider {
        "claude" => Ok(Agent::Claude),
        "claude-api" => Ok(Agent::ClaudeApi),
        "codex" => Ok(Agent::Codex),
        "copilot" => Ok(Agent::Copilot),
        "grok" => Ok(Agent::Grok),
        "gemini" => Ok(Agent::Gemini),
        other => Err(RuntimeError::Provider(other.into())),
    }
}

fn build_request(
    spec: RunRequest,
    provider_environment: Option<&BTreeMap<String, String>>,
) -> Result<Request, RuntimeError> {
    let agent = agent_for_provider(&spec.provider)?;
    let permission = match spec.permission.as_str() {
        "read_only" | "read-only" => Permission::ReadOnly,
        "plan" => Permission::Plan,
        "edit" => Permission::Edit,
        "auto" => Permission::Auto,
        "bypass" => Permission::Bypass,
        other => return Err(RuntimeError::Permission(other.into())),
    };
    let mut request = if spec.is_command {
        match spec.prompt.as_str() {
            "/compact" => Request::command(
                agent,
                &agent_abstraction::Command::Compact { instructions: None },
            ),
            other => return Err(RuntimeError::Start(format!("unsupported command: {other}"))),
        }
    } else {
        Request::new(agent, spec.prompt)
    }
    .permission(permission);
    if let Some(root) = spec.workspace_roots.first() {
        request = request.cwd(root);
        for extra in spec.workspace_roots.iter().skip(1) {
            request = request.add_dir(extra);
        }
    }
    if !spec.model.is_empty() {
        request = request.model(spec.model);
    }
    if let Some(system) = spec.system.filter(|value| !value.is_empty()) {
        request = request.system(system);
    }
    if let Some(effort) = spec.effort.filter(|value| !value.is_empty()) {
        request = request.effort(effort);
    }
    if let Some(thinking) = spec.extra_thinking {
        request = request.thinking(thinking);
    }
    if let Some(session) = spec.resume_session_id.filter(|value| !value.is_empty()) {
        request = request.resume(session);
    }
    if let Some(binary) = spec.binary.filter(|value| !value.is_empty()) {
        request = request.bin(binary);
    }
    if spec.approvals {
        request = request.approvals();
    }
    if spec.interactive {
        request = request.interactive();
    }
    let mut merged = merged_environment(provider_environment, spec.environment);
    if spec.provider == "claude" {
        // Subscription billing: no credential variable may reach the child.
        for name in CLAUDE_CREDENTIAL_VARIABLES {
            merged.remove(*name);
        }
    }
    if matches!(spec.provider.as_str(), "claude" | "claude-api") {
        merged.remove(ADMIN_KEY_VARIABLE);
    }
    if spec.provider == "claude-api" && !merged.contains_key("ANTHROPIC_API_KEY") {
        return Err(RuntimeError::Start(
            "claude-api requires ANTHROPIC_API_KEY in providerEnvironment[\"claude-api\"]".into(),
        ));
    }
    for (name, value) in merged {
        request = request.env(name, value);
    }
    request = apply_claude_billing(request, &spec.provider);
    if !spec.unchecked_args.is_empty() {
        request = request.unchecked_args(spec.unchecked_args);
    }
    Ok(request)
}

fn merged_environment(
    provider_environment: Option<&BTreeMap<String, String>>,
    request_environment: BTreeMap<String, String>,
) -> BTreeMap<String, String> {
    let mut environment = provider_environment.cloned().unwrap_or_default();
    environment.extend(request_environment);
    environment
}

fn gemini_agy_core_active_identity() -> Option<(String, Option<String>)> {
    let paths = agy_core::Paths::detect().ok()?;
    let store = agy_core::Store::new(paths);
    let accounts = store.load().ok()?;
    let active_email = accounts.order.first()?.clone();
    let plan = accounts
        .get(&active_email)
        .and_then(|acc| acc.quota.as_ref())
        .and_then(|q| q.plan_tier.clone());
    Some((active_email, plan))
}

fn gemini_agy_core_usage() -> Option<serde_json::Value> {
    let paths = agy_core::Paths::detect().ok()?;
    let store = agy_core::Store::new(paths);
    let accounts = store.load().ok()?;
    if accounts.by_email.is_empty() {
        return None;
    }
    let active_email = accounts.order.first().map(String::as_str);
    let active_acc = active_email.and_then(|email| accounts.get(email));
    let active_plan = active_acc
        .and_then(|acc| acc.quota.as_ref())
        .and_then(|q| q.plan_tier.as_deref());
    let entries: Vec<serde_json::Value> = accounts
        .by_email
        .values()
        .map(|acc| {
            let gemini_pool = acc.quota.as_ref().map(|q| &q.gemini);
            let plan_tier = acc.quota.as_ref().and_then(|q| q.plan_tier.as_deref());
            serde_json::json!({
                "email": acc.email,
                "active": active_email == Some(acc.email.as_str()),
                "tier": plan_tier,
                "gemini_5h_pct": gemini_pool.and_then(|p| p.five_hour.remaining_pct),
                "gemini_weekly_pct": gemini_pool.and_then(|p| p.weekly.remaining_pct),
            })
        })
        .collect();
    Some(serde_json::json!({
        "source": "agy-swap-rs",
        "active_email": active_email,
        "plan": active_plan,
        "accounts": entries,
    }))
}

/// Admin-only credential for organization cost reports. It must never reach a
/// child `claude` run, so it is stripped wherever a child environment is built.
const ADMIN_KEY_VARIABLE: &str = "ANTHROPIC_ADMIN_API_KEY";

const ANTHROPIC_DEFAULT_BASE_URL: &str = "https://api.anthropic.com";

fn provider_usage(
    provider: String,
    supported: bool,
    usage: Option<serde_json::Value>,
    error: Option<String>,
) -> agency_proxy_protocol::ProviderAccountUsage {
    agency_proxy_protocol::ProviderAccountUsage {
        provider,
        supported,
        usage,
        error,
    }
}

/// Organization cost report for `claude-api`, via Anthropic's Admin API.
async fn claude_api_account_usage(
    provider: String,
    environment: Option<&BTreeMap<String, String>>,
    reactor: &Handle,
) -> agency_proxy_protocol::ProviderAccountUsage {
    use futures::io::AsyncWriteExt;

    let lookup = |name: &str| {
        environment
            .and_then(|values| values.get(name))
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
    };
    let Some(key) = lookup(ADMIN_KEY_VARIABLE) else {
        return provider_usage(
            provider,
            false,
            None,
            Some(
                "Configure ANTHROPIC_ADMIN_API_KEY in providerEnvironment.claude-api for \
                 organization cost/usage reports"
                    .into(),
            ),
        );
    };
    let base = lookup("ANTHROPIC_BASE_URL")
        .unwrap_or(ANTHROPIC_DEFAULT_BASE_URL)
        .trim_end_matches('/');
    let starting_at = rfc3339_utc((unix_now() / 86_400).saturating_sub(30) * 86_400);
    let url = format!(
        "{base}/v1/organizations/cost_report?starting_at={starting_at}&bucket_width=1d&limit=31"
    );
    let failure = |message: String| provider_usage(provider.clone(), true, None, Some(message));
    // curl reads its config from stdin so the key never appears in argv.
    let config = match (curl_quote(&url), curl_quote(&format!("x-api-key: {key}"))) {
        (Some(url), Some(key_header)) => format!(
            "url = {url}\nheader = \"anthropic-version: 2023-06-01\"\nheader = {key_header}\n"
        ),
        _ => {
            return failure(
                "the Anthropic admin key or base URL contains a control character".into(),
            );
        }
    };
    let mut command = nagoya::process::Command::new("curl");
    command
        .args([
            "--silent",
            "--show-error",
            "--max-time",
            "10",
            "--config",
            "-",
        ])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let mut child = match command.spawn(reactor) {
        Ok(child) => child,
        Err(error) => return failure(format!("could not run curl: {error}")),
    };
    if let Some(mut stdin) = child.stdin.take() {
        if let Err(error) = stdin.write_all(config.as_bytes()).await {
            return failure(format!("could not pass the request to curl: {error}"));
        }
        let _ = stdin.close().await;
    }
    let output = match child.wait_with_output().await {
        Ok(output) => output,
        Err(error) => return failure(format!("curl failed: {error}")),
    };
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return failure(format!("curl failed: {}", stderr.trim()));
    }
    match parse_cost_report(&output.stdout, &starting_at) {
        Ok(usage) => provider_usage(provider, true, Some(usage), None),
        Err(message) => failure(message),
    }
}

/// Summarise an Anthropic `cost_report` body. Amounts are decimal strings in
/// the currency's lowest unit (cents for USD); only USD results are summed.
fn parse_cost_report(body: &[u8], starting_at: &str) -> Result<serde_json::Value, String> {
    let value: serde_json::Value = serde_json::from_slice(body)
        .map_err(|error| format!("the Anthropic cost report was not JSON: {error}"))?;
    if value.get("type").and_then(|kind| kind.as_str()) == Some("error") {
        let message = value
            .pointer("/error/message")
            .and_then(|message| message.as_str())
            .unwrap_or("the Anthropic Admin API returned an error");
        return Err(message.to_string());
    }
    let data = value
        .get("data")
        .cloned()
        .unwrap_or_else(|| serde_json::Value::Array(Vec::new()));
    let mut total_cents = 0.0_f64;
    let mut raw_amounts = Vec::new();
    let mut other_currencies = false;
    for result in data
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|bucket| bucket.get("results").and_then(|results| results.as_array()))
        .flatten()
    {
        let Some(amount) = result.get("amount") else {
            continue;
        };
        raw_amounts.push(amount.clone());
        let parsed = match amount {
            serde_json::Value::String(text) => text.trim().parse::<f64>().ok(),
            serde_json::Value::Number(number) => number.as_f64(),
            _ => None,
        };
        let currency = result
            .get("currency")
            .and_then(|currency| currency.as_str())
            .unwrap_or("USD");
        match parsed {
            Some(parsed) if currency.eq_ignore_ascii_case("USD") => total_cents += parsed,
            _ => other_currencies = true,
        }
    }
    let mut usage = serde_json::json!({
        "startingAt": starting_at,
        "totalCostUsd30d": total_cents / 100.0,
        "totalAmountRaw": raw_amounts,
        "data": data,
    });
    if other_currencies && let Some(object) = usage.as_object_mut() {
        object.insert("nonUsdOrUnparsedAmountsExcluded".into(), true.into());
    }
    Ok(usage)
}

/// A curl config-file quoted string, or `None` if the value holds a control
/// character that could break out of the line.
fn curl_quote(value: &str) -> Option<String> {
    if value.chars().any(char::is_control) {
        return None;
    }
    let mut quoted = String::with_capacity(value.len() + 2);
    quoted.push('"');
    for character in value.chars() {
        if matches!(character, '"' | '\\') {
            quoted.push('\\');
        }
        quoted.push(character);
    }
    quoted.push('"');
    Some(quoted)
}

fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs())
}

/// `YYYY-MM-DDTHH:MM:SSZ` for a Unix timestamp (civil-from-days algorithm).
fn rfc3339_utc(seconds: u64) -> String {
    let days = (seconds / 86_400) as i64;
    let rest = seconds % 86_400;
    let shifted = days + 719_468;
    let era = shifted.div_euclid(146_097);
    let day_of_era = shifted.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_index = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_index + 2) / 5 + 1;
    let month = if month_index < 10 {
        month_index + 3
    } else {
        month_index - 9
    };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        rest / 3_600,
        rest % 3_600 / 60,
        rest % 60
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_debug_redacts_provider_environment_values() {
        let reactor = nagoya::reactor::Reactor::start().expect("reactor should start");
        let registry = RuntimeRegistry::with_provider_environment(
            reactor.handle(),
            BTreeMap::from([(
                "claude".into(),
                BTreeMap::from([("ANTHROPIC_API_KEY".into(), "daemon-secret".into())]),
            )]),
        );

        let debug = format!("{registry:?}");
        assert!(!debug.contains("daemon-secret"));
        assert!(debug.contains("ANTHROPIC_API_KEY"));
        assert!(debug.contains("[REDACTED]"));
    }

    #[test]
    fn claude_strips_credentials_and_claude_api_reads_its_own_key() {
        let all = BTreeMap::from([
            (
                "claude".to_string(),
                BTreeMap::from([
                    ("ANTHROPIC_API_KEY".to_string(), "legacy".to_string()),
                    ("CLAUDE_CONFIG_DIR".to_string(), "/x".to_string()),
                ]),
            ),
            (
                "claude-api".to_string(),
                BTreeMap::from([("ANTHROPIC_API_KEY".to_string(), "own".to_string())]),
            ),
        ]);
        let subscription = effective_environment(&all, "claude").expect("claude env");
        assert!(!subscription.contains_key("ANTHROPIC_API_KEY"));
        assert!(subscription.contains_key("CLAUDE_CONFIG_DIR"));
        let api = effective_environment(&all, "claude-api").expect("claude-api env");
        assert_eq!(
            api.get("ANTHROPIC_API_KEY").map(String::as_str),
            Some("own")
        );

        let legacy_only = BTreeMap::from([("claude".to_string(), all["claude"].clone())]);
        let fallback = effective_environment(&legacy_only, "claude-api").expect("fallback");
        assert_eq!(
            fallback.get("ANTHROPIC_API_KEY").map(String::as_str),
            Some("legacy")
        );
    }

    #[test]
    fn claude_api_start_requires_a_key_and_claude_drops_per_run_keys() {
        let spec = |provider: &str, env: BTreeMap<String, String>| RunRequest {
            provider: provider.into(),
            model: String::new(),
            prompt: "hi".into(),
            is_command: false,
            system: None,
            permission: "read_only".into(),
            effort: None,
            extra_thinking: None,
            approvals: false,
            interactive: false,
            workspace_roots: Vec::new(),
            resume_session_id: None,
            binary: None,
            environment: env,
            unchecked_args: Vec::new(),
            metadata: BTreeMap::new(),
        };
        assert!(build_request(spec("claude-api", BTreeMap::new()), None).is_err());
        assert!(
            build_request(
                spec(
                    "claude-api",
                    BTreeMap::from([("ANTHROPIC_API_KEY".into(), "k".into())])
                ),
                None
            )
            .is_ok()
        );
        assert!(
            build_request(
                spec(
                    "claude",
                    BTreeMap::from([("ANTHROPIC_API_KEY".into(), "k".into())])
                ),
                None
            )
            .is_ok()
        );
    }

    #[test]
    fn daemon_environment_is_merged_with_per_run_overrides() {
        let daemon = BTreeMap::from([
            ("ANTHROPIC_API_KEY".into(), "daemon-secret".into()),
            ("ANTHROPIC_BASE_URL".into(), "https://daemon.test".into()),
        ]);
        let per_run = BTreeMap::from([
            ("ANTHROPIC_API_KEY".into(), "request-secret".into()),
            ("ENABLE_PROMPT_CACHING_1H".into(), "1".into()),
        ]);

        let merged = merged_environment(Some(&daemon), per_run);

        assert_eq!(
            merged.get("ANTHROPIC_API_KEY").map(String::as_str),
            Some("request-secret")
        );
        assert_eq!(
            merged.get("ANTHROPIC_BASE_URL").map(String::as_str),
            Some("https://daemon.test")
        );
        assert_eq!(
            merged.get("ENABLE_PROMPT_CACHING_1H").map(String::as_str),
            Some("1")
        );
    }

    #[test]
    fn replay_journal_is_bounded_and_tracks_expired_sequence() {
        let mut journal = VecDeque::new();
        let mut replay_floor = 0;
        let run_id = RunId("bounded-run".into());

        for sequence in 1..=(MAX_REPLAY_EVENTS as u64 + 3) {
            push_journal(
                &mut journal,
                &mut replay_floor,
                SequencedEvent {
                    run_id: run_id.clone(),
                    sequence,
                    event: RunEvent::Text(sequence.to_string()),
                },
            );
        }

        assert_eq!(journal.len(), MAX_REPLAY_EVENTS);
        assert_eq!(replay_floor, 3);
        assert_eq!(journal.front().map(|event| event.sequence), Some(4));
    }

    /// Long enough for the shared pool to have polled a freshly spawned task.
    ///
    /// The tokio tests ran on a current-thread runtime, where one `yield_now`
    /// guaranteed the spawned waiter had been polled. nagoya's pool runs it on
    /// another thread, so a yield on this one proves nothing about it; a short
    /// sleep gives it time to park. The assertions only ever check that the
    /// waiter has *not* finished, so a slow pool cannot make them flaky.
    const SETTLE: std::time::Duration = std::time::Duration::from_millis(20);

    #[test]
    fn activity_waits_for_the_last_run_without_polling() {
        nagoya::block_on(async {
            let activity = RunActivity::default();
            activity.started();
            activity.started();

            let waiter = nagoya::spawn({
                let activity = activity.clone();
                async move { activity.wait_until_idle().await }
            });
            nagoya::sleep(SETTLE).await;
            assert!(!waiter.is_finished());

            activity.finished();
            nagoya::sleep(SETTLE).await;
            assert!(!waiter.is_finished());

            activity.finished();
            waiter.await.expect("the waiter should run to completion");
            assert_eq!(activity.count(), 0);
        });
    }

    #[test]
    fn activity_wait_returns_immediately_when_idle() {
        nagoya::block_on(RunActivity::default().wait_until_idle());
    }

    #[test]
    fn completion_wait_observes_a_signal_without_polling() {
        nagoya::block_on(async {
            let completed = Arc::new(Flag::default());
            let waiter = nagoya::spawn(wait_until_completed(Arc::clone(&completed)));
            nagoya::sleep(SETTLE).await;
            assert!(!waiter.is_finished());

            completed.set();
            waiter.await.expect("the waiter should run to completion");
        });
    }

    #[test]
    fn completion_wait_returns_immediately_after_the_signal() {
        nagoya::block_on(async {
            let completed = Arc::new(Flag::default());
            completed.set();
            wait_until_completed(completed).await;
        });
    }
}
