//! The scheduler: jobs in memory, one prompt in ComfyUI at a time.
//!
//! Why an actor instead of a task per request: ComfyUI executes one prompt at
//! a time, so concurrency here would only push the queue into a place where
//! nobody can order it. The actor also owns the only copy of the job table,
//! which keeps "what is running" a single answer.
//!
//! Why nothing is persisted: a restart loses the `prompt_id` to job mapping,
//! and a prompt still running inside ComfyUI can no longer be named by us.
//! Saving the table would buy exactly one thing at boot -- marking old jobs
//! failed -- and it would be a second, stale authority while the process runs.
//! Images survive restarts because they live on disk under their content hash.
//!
//! Deadlines: queueing is free, execution is not. The execution clock starts at
//! `execution_start`, so a prompt that waited ten minutes in ComfyUI's queue
//! has spent none of `exec_timeout_s`.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::Value;
use tokio::sync::{mpsc, oneshot};
use tokio::time::MissedTickBehavior;

use crate::config::draw::DrawConfig;
use crate::draw::comfy::{Comfy, Event, SubmitError};
use crate::draw::images::{self, StoredImage};
use crate::draw::workflow::Registry;

/// How often the actor looks at its own deadlines.
const TICK: Duration = Duration::from_millis(100);
/// How many runs of one family may start in a row before another family is
/// picked. Without this a busy style starves the other family forever.
const FAMILY_STREAK: usize = 2;
/// The most runs one request may expand into.
pub const MAX_COUNT: u64 = 4;
/// How long an identical request keeps deduplicating onto the same job.
const DEDUPE_TTL: Duration = Duration::from_secs(30 * 60);

pub type JobId = String;

#[derive(Debug, Clone)]
pub enum JobState {
    Queued,
    Submitted {
        prompt_id: String,
    },
    Running {
        prompt_id: String,
        node: Option<String>,
    },
    Done {
        images: Vec<StoredImage>,
    },
    Failed {
        error: JobError,
    },
    Cancelled,
}

impl JobState {
    /// Whether the job will not change again.
    pub fn is_settled(&self) -> bool {
        matches!(
            self,
            JobState::Done { .. } | JobState::Failed { .. } | JobState::Cancelled
        )
    }

    /// The short word a tool reports to the model.
    pub fn name(&self) -> &'static str {
        match self {
            JobState::Queued => "queued",
            JobState::Submitted { .. } => "submitted",
            JobState::Running { .. } => "running",
            JobState::Done { .. } => "done",
            JobState::Failed { .. } => "failed",
            JobState::Cancelled => "cancelled",
        }
    }
}

#[derive(Debug, Clone)]
pub enum JobError {
    /// The arguments did not bind, or ComfyUI rejected the graph: the model
    /// can fix this by changing what it asks for.
    Args {
        message: String,
    },
    Timeout {
        seconds: u64,
    },
    /// ComfyUI knows nothing about the prompt any more.
    Lost,
    /// The bytes could not be fetched or saved.
    Fetch {
        message: String,
    },
    /// The run itself failed.
    Node {
        node: Option<String>,
        message: String,
    },
}

impl fmt::Display for JobError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            JobError::Args { message } => write!(formatter, "{message}"),
            JobError::Timeout { seconds } => {
                write!(formatter, "the run did not finish within {seconds}s")
            }
            JobError::Lost => write!(
                formatter,
                "ComfyUI lost the prompt: it is neither running nor in the history"
            ),
            JobError::Fetch { message } => write!(formatter, "{message}"),
            JobError::Node {
                node: Some(node),
                message,
            } => write!(formatter, "node {node} failed: {message}"),
            JobError::Node {
                node: None,
                message,
            } => write!(formatter, "{message}"),
        }
    }
}

impl JobError {
    /// Whether asking again with different arguments could work.
    pub fn is_the_models_fault(&self) -> bool {
        matches!(self, JobError::Args { .. })
    }
}

/// What a caller asks for. `params` is already the flat parameter map the
/// manifest understands (`prompt`, `size`, `seed`, `reference`, ...).
#[derive(Debug, Clone)]
pub struct DrawRequest {
    /// The session key: a job is only visible to the session that asked.
    pub owner: String,
    pub style: Option<String>,
    pub params: BTreeMap<String, Value>,
    /// Where the finished images land; always inside a workspace.
    pub dest: PathBuf,
}

#[derive(Debug, Clone)]
pub struct Ticket {
    pub id: JobId,
    /// Whether this answered with an existing job instead of a new one.
    pub dedup: bool,
}

#[derive(Debug)]
pub enum EnqueueError {
    Busy {
        limit: usize,
    },
    Rejected {
        message: String,
    },
    /// The scheduler task is gone; only happens while shutting down.
    Stopped,
}

impl fmt::Display for EnqueueError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            EnqueueError::Busy { limit } => write!(
                formatter,
                "the draw queue is full ({limit} waiting); ask again once some jobs finish"
            ),
            EnqueueError::Rejected { message } => write!(formatter, "{message}"),
            EnqueueError::Stopped => write!(formatter, "the draw scheduler is not running"),
        }
    }
}

impl std::error::Error for EnqueueError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelOutcome {
    Cancelled,
    /// It had already finished; nothing was interrupted.
    Settled,
    /// No such job, or it belongs to another session.
    Unknown,
}

#[derive(Debug, Clone)]
pub struct JobSnapshot {
    pub id: JobId,
    pub owner: String,
    pub style: String,
    pub state: JobState,
    /// One-based place in our own queue while waiting.
    pub position: Option<usize>,
    /// When the job was created: the reader computes elapsed time from this, so
    /// a snapshot does not go stale while it sits in the map.
    pub created: Instant,
    /// Set once the job settled.
    pub finished: Option<Instant>,
    pub dedup: bool,
    /// The seed the first image was drawn with; later images of a `count`
    /// request use the next seeds in turn.
    pub base_seed: i64,
    /// How many images the job draws, one run each.
    pub count: u64,
    pub images: Vec<StoredImage>,
}

impl JobSnapshot {
    /// Time from enqueue to settle (or to now, while it still runs).
    pub fn elapsed_ms(&self) -> u128 {
        self.finished
            .unwrap_or_else(Instant::now)
            .saturating_duration_since(self.created)
            .as_millis()
    }
}

enum Command {
    Enqueue {
        request: DrawRequest,
        reply: oneshot::Sender<Result<Ticket, EnqueueError>>,
    },
    Cancel {
        job: JobId,
        owner: String,
        reply: oneshot::Sender<CancelOutcome>,
    },
}

/// The handle the tools hold. Cheap to clone; dropping every clone stops the
/// scheduler after the job it is on finishes.
#[derive(Clone)]
pub struct DrawHandle {
    commands: mpsc::UnboundedSender<Command>,
    snapshots: Arc<Mutex<HashMap<JobId, JobSnapshot>>>,
}

impl DrawHandle {
    pub fn spawn(
        client: Arc<dyn Comfy>,
        registry: Arc<Registry>,
        config: DrawConfig,
        events: Option<mpsc::Receiver<Event>>,
    ) -> Self {
        let snapshots: Arc<Mutex<HashMap<JobId, JobSnapshot>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let (commands, mut inbox) = mpsc::unbounded_channel();
        let mut scheduler = Scheduler::new(client, registry, config, snapshots.clone());
        let mut events = events;
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(TICK);
            ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    command = inbox.recv() => match command {
                        Some(command) => scheduler.handle_command(command).await,
                        None => break,
                    },
                    event = next_event(&mut events) => {
                        if let Some(event) = event {
                            scheduler.handle_event(event).await;
                        }
                    }
                    _ = ticker.tick() => scheduler.poll().await,
                }
            }
        });
        Self {
            commands,
            snapshots,
        }
    }

    pub async fn enqueue(&self, request: DrawRequest) -> Result<Ticket, EnqueueError> {
        let (reply, answer) = oneshot::channel();
        self.commands
            .send(Command::Enqueue { request, reply })
            .map_err(|_| EnqueueError::Stopped)?;
        answer.await.map_err(|_| EnqueueError::Stopped)?
    }

    /// Waits up to `budget` for a settled snapshot. `None` means there is no
    /// such job for this session.
    pub async fn wait(&self, id: &str, owner: &str, budget: Duration) -> Option<JobSnapshot> {
        let deadline = Instant::now() + budget;
        loop {
            let snapshot = self.snapshot(id).filter(|snapshot| snapshot.owner == owner);
            match snapshot {
                Some(snapshot) if snapshot.state.is_settled() => return Some(snapshot),
                None => return None,
                Some(snapshot) => {
                    if Instant::now() >= deadline {
                        return Some(snapshot);
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    pub fn snapshot(&self, id: &str) -> Option<JobSnapshot> {
        self.snapshots.lock().ok()?.get(id).cloned()
    }

    pub async fn cancel(&self, id: &str, owner: &str) -> CancelOutcome {
        let (reply, answer) = oneshot::channel();
        let command = Command::Cancel {
            job: id.to_string(),
            owner: owner.to_string(),
            reply,
        };
        if self.commands.send(command).is_err() {
            return CancelOutcome::Unknown;
        }
        answer.await.unwrap_or(CancelOutcome::Unknown)
    }
}

/// Pending forever when there is no websocket: a scheduler without events still
/// works, it just reconciles through `/queue` and `/history` on its own clock.
async fn next_event(events: &mut Option<mpsc::Receiver<Event>>) -> Option<Event> {
    match events {
        Some(receiver) => receiver.recv().await,
        None => std::future::pending().await,
    }
}

struct Scheduler {
    client: Arc<dyn Comfy>,
    registry: Arc<Registry>,
    config: DrawConfig,
    snapshots: Arc<Mutex<HashMap<JobId, JobSnapshot>>>,
    jobs: HashMap<JobId, Job>,
    queue: VecDeque<JobId>,
    running: Option<Running>,
    recent: HashMap<String, (JobId, Instant)>,
    last_family: Option<String>,
    streak: usize,
    counter: u64,
}

struct Job {
    id: JobId,
    owner: String,
    style: String,
    family: String,
    output_node: Option<String>,
    dest: PathBuf,
    params: BTreeMap<String, Value>,
    /// Seeds still to run: one request with `count = 3` runs three times.
    seeds: VecDeque<i64>,
    base_seed: i64,
    count: u64,
    state: JobState,
    position: Option<usize>,
    created: Instant,
    finished: Option<Instant>,
    dedup: bool,
    images: Vec<StoredImage>,
}

impl Job {
    fn snapshot(&self) -> JobSnapshot {
        JobSnapshot {
            id: self.id.clone(),
            owner: self.owner.clone(),
            style: self.style.clone(),
            state: self.state.clone(),
            position: self.position,
            created: self.created,
            finished: self.finished,
            dedup: self.dedup,
            base_seed: self.base_seed,
            count: self.count,
            images: self.images.clone(),
        }
    }
}

#[derive(Debug, Clone)]
struct Running {
    job: JobId,
    prompt_id: String,
    submitted_at: Instant,
    /// Set by `execution_start`: the execution clock starts here, not at submit.
    started_at: Option<Instant>,
}

impl Scheduler {
    fn new(
        client: Arc<dyn Comfy>,
        registry: Arc<Registry>,
        config: DrawConfig,
        snapshots: Arc<Mutex<HashMap<JobId, JobSnapshot>>>,
    ) -> Self {
        Self {
            client,
            registry,
            config,
            snapshots,
            jobs: HashMap::new(),
            queue: VecDeque::new(),
            running: None,
            recent: HashMap::new(),
            last_family: None,
            streak: 0,
            counter: 0,
        }
    }

    async fn handle_command(&mut self, command: Command) {
        match command {
            Command::Enqueue { request, reply } => {
                let answer = self.enqueue(request).await;
                let _ = reply.send(answer);
            }
            Command::Cancel { job, owner, reply } => {
                let answer = self.cancel(&job, &owner).await;
                let _ = reply.send(answer);
            }
        }
    }

    async fn enqueue(&mut self, request: DrawRequest) -> Result<Ticket, EnqueueError> {
        let workflow = match self.registry.resolve(request.style.as_deref()) {
            Ok(workflow) => workflow,
            Err(message) => return Err(EnqueueError::Rejected { message }),
        };
        let style = workflow.style().to_string();
        let family = workflow.family().to_string();
        let output_node = workflow.output_node().map(str::to_string);

        let mut params = request.params.clone();
        let count = params
            .remove("count")
            .and_then(|value| value.as_u64())
            .unwrap_or(1)
            .clamp(1, MAX_COUNT);
        let Some(base_seed) = params.get("seed").and_then(Value::as_i64) else {
            return Err(EnqueueError::Rejected {
                message: "the request carries no seed; the tool samples one".to_string(),
            });
        };

        // Bind once now, so a request that cannot bind fails in the caller's
        // face instead of inside a job nobody is watching.
        let mut first = params.clone();
        first.insert("seed".to_string(), Value::from(base_seed));
        let patch = match workflow.build(&first) {
            Ok(patch) => patch,
            Err(error) => {
                return Err(EnqueueError::Rejected {
                    message: error.to_string(),
                });
            }
        };

        let key = dedupe_key(&patch.graph, count);
        self.forget_stale_dedupes();
        if let Some(existing) = self.recent.get(&key).map(|(id, _)| id.clone())
            && let Some(job) = self.jobs.get(&existing)
            && !matches!(job.state, JobState::Failed { .. } | JobState::Cancelled)
        {
            return Ok(Ticket {
                id: existing,
                dedup: true,
            });
        }

        if self.queue.len() >= self.config.queue_limit {
            return Err(EnqueueError::Busy {
                limit: self.config.queue_limit,
            });
        }

        self.counter += 1;
        let id = format!("draw_{:04x}", self.counter);
        let job = Job {
            id: id.clone(),
            owner: request.owner,
            style,
            family,
            output_node,
            dest: request.dest,
            params,
            seeds: (0..count).map(|offset| base_seed + offset as i64).collect(),
            base_seed,
            count,
            state: JobState::Queued,
            position: None,
            created: Instant::now(),
            finished: None,
            dedup: false,
            images: Vec::new(),
        };
        self.jobs.insert(id.clone(), job);
        self.queue.push_back(id.clone());
        self.recent.insert(key, (id.clone(), Instant::now()));
        self.publish(&id);
        self.start_next().await;
        Ok(Ticket { id, dedup: false })
    }

    async fn start_next(&mut self) {
        while self.running.is_none() {
            let Some(job_id) = self.pick() else {
                break;
            };
            if let Err(error) = self.submit_run(&job_id).await {
                self.settle(&job_id, JobState::Failed { error });
            }
        }
        self.publish_positions();
    }

    /// Submits the next run of a job. Sets `running` on success; on failure the
    /// caller decides whether the job dies.
    async fn submit_run(&mut self, id: &str) -> Result<(), JobError> {
        let (style, params, seed, family) = {
            let job = self.jobs.get(id).ok_or(JobError::Lost)?;
            let seed = job.seeds.front().copied().ok_or(JobError::Lost)?;
            (
                job.style.clone(),
                job.params.clone(),
                seed,
                job.family.clone(),
            )
        };
        let workflow = self
            .registry
            .get(&style)
            .cloned()
            .ok_or_else(|| JobError::Args {
                message: format!("there is no style `{style}` any more"),
            })?;
        let mut params = params;
        params.insert("seed".to_string(), Value::from(seed));
        let graph = workflow
            .build(&params)
            .map_err(|error| JobError::Args {
                message: error.to_string(),
            })?
            .graph;
        let submitted = self
            .client
            .submit(&graph)
            .await
            .map_err(|error| match error {
                SubmitError::Rejected { node_errors } => JobError::Args {
                    message: format!("ComfyUI rejected the workflow: {node_errors}"),
                },
                SubmitError::Refused { detail } => JobError::Fetch { message: detail },
            })?;
        if let Some(job) = self.jobs.get_mut(id) {
            job.seeds.pop_front();
            job.state = JobState::Submitted {
                prompt_id: submitted.prompt_id.clone(),
            };
            job.position = None;
        }
        self.running = Some(Running {
            job: id.to_string(),
            prompt_id: submitted.prompt_id,
            submitted_at: Instant::now(),
            started_at: None,
        });
        self.note_family(&family);
        self.publish(id);
        Ok(())
    }

    /// Takes the next job, honouring family affinity so one style cannot starve
    /// the other. After a full streak the first job of another family jumps the
    /// queue; if every waiting job is the same family, the streak simply grows.
    fn pick(&mut self) -> Option<JobId> {
        if self.queue.is_empty() {
            return None;
        }
        let mut index = 0;
        if self.streak >= FAMILY_STREAK {
            let last = self.last_family.clone();
            if let Some(found) = self
                .queue
                .iter()
                .position(|id| self.jobs.get(id).map(|job| job.family.clone()) != last)
            {
                index = found;
            }
        }
        self.queue.remove(index)
    }

    fn note_family(&mut self, family: &str) {
        if self.last_family.as_deref() == Some(family) {
            self.streak += 1;
        } else {
            self.last_family = Some(family.to_string());
            self.streak = 1;
        }
    }

    async fn handle_event(&mut self, event: Event) {
        let Some(running) = self.running.clone() else {
            return;
        };
        // The websocket is a broadcast: another client's prompt shows up here
        // too, and its events must not settle our job.
        if event.prompt_id() != Some(running.prompt_id.as_str()) {
            return;
        }
        match event {
            Event::Start { .. } => {
                if let Some(current) = self.running.as_mut() {
                    current.started_at = Some(Instant::now());
                }
                self.set_state(
                    &running.job,
                    JobState::Running {
                        prompt_id: running.prompt_id.clone(),
                        node: None,
                    },
                );
            }
            Event::Executing { node, .. } => {
                self.set_state(
                    &running.job,
                    JobState::Running {
                        prompt_id: running.prompt_id.clone(),
                        node,
                    },
                );
            }
            Event::Success { .. } => self.finish_run(running).await,
            Event::Failed { node, message, .. } => {
                self.settle(
                    &running.job,
                    JobState::Failed {
                        error: JobError::Node { node, message },
                    },
                );
                self.running = None;
                self.start_next().await;
            }
            Event::Interrupted { .. } => {
                self.settle(&running.job, JobState::Cancelled);
                self.running = None;
                self.start_next().await;
            }
            Event::Progress { .. } | Event::Cached { .. } | Event::Status { .. } => {}
        }
    }

    /// Collects the images of a finished run, then either starts the next run of
    /// the same job or settles the job.
    async fn finish_run(&mut self, running: Running) {
        let history = match self.client.history(&running.prompt_id).await {
            Ok(Some(history)) => history,
            Ok(None) => {
                self.fail_run(&running.job, JobError::Lost).await;
                return;
            }
            Err(error) => {
                self.fail_run(
                    &running.job,
                    JobError::Fetch {
                        message: format!("could not read the history: {error}"),
                    },
                )
                .await;
                return;
            }
        };
        let wanted = self
            .jobs
            .get(&running.job)
            .and_then(|job| job.output_node.clone());
        let picked = match wanted {
            Some(node) => history.nodes.get(&node).cloned().unwrap_or_default(),
            None => history.images.clone(),
        };
        if picked.is_empty() {
            let message = format!(
                "the run finished (status `{}`) without an image",
                history.status
            );
            self.fail_run(
                &running.job,
                JobError::Node {
                    node: None,
                    message,
                },
            )
            .await;
            return;
        }
        let dest = match self.jobs.get(&running.job) {
            Some(job) => job.dest.clone(),
            None => return,
        };
        let mut stored = Vec::new();
        for image in picked {
            let bytes = match self.client.view(&image).await {
                Ok(bytes) => bytes,
                Err(error) => {
                    self.fail_run(
                        &running.job,
                        JobError::Fetch {
                            message: format!("could not fetch `{}`: {error}", image.filename),
                        },
                    )
                    .await;
                    return;
                }
            };
            match images::save(&dest, &bytes) {
                Ok(image) => stored.push(image),
                Err(error) => {
                    self.fail_run(
                        &running.job,
                        JobError::Fetch {
                            message: format!("could not save the image: {error:#}"),
                        },
                    )
                    .await;
                    return;
                }
            }
        }
        if let Some(job) = self.jobs.get_mut(&running.job) {
            job.images.extend(stored);
        }
        self.running = None;
        let more = self
            .jobs
            .get(&running.job)
            .is_some_and(|job| !job.seeds.is_empty());
        if more {
            if let Err(error) = self.submit_run(&running.job).await {
                self.settle(&running.job, JobState::Failed { error });
            }
            self.prune_images(&dest);
            self.start_next().await;
        } else {
            let images = self
                .jobs
                .get(&running.job)
                .map(|job| job.images.clone())
                .unwrap_or_default();
            self.settle(&running.job, JobState::Done { images });
            self.prune_images(&dest);
            self.start_next().await;
        }
    }

    async fn fail_run(&mut self, id: &str, error: JobError) {
        self.settle(id, JobState::Failed { error });
        self.running = None;
        self.start_next().await;
    }

    async fn poll(&mut self) {
        let Some(running) = self.running.clone() else {
            self.publish_positions();
            return;
        };
        if let Some(started) = running.started_at {
            let budget = self.execution_budget(&running.job);
            if started.elapsed() > budget {
                self.stop_running(&running).await;
                self.settle(
                    &running.job,
                    JobState::Failed {
                        error: JobError::Timeout {
                            seconds: budget.as_secs(),
                        },
                    },
                );
                self.running = None;
                self.start_next().await;
            }
            return;
        }
        if running.submitted_at.elapsed() > self.config.stale_after() {
            self.reconcile(running).await;
        }
        self.publish_positions();
    }

    /// A submitted prompt that never sent `execution_start`: ask ComfyUI where
    /// it went before declaring it lost.
    async fn reconcile(&mut self, running: Running) {
        match self.client.queue().await {
            Ok(queue) if queue.is_running(&running.prompt_id) => {
                // It started while we were not listening: start the clock now
                // rather than counting the time we were blind.
                if let Some(current) = self.running.as_mut() {
                    current.started_at = Some(Instant::now());
                    current.submitted_at = Instant::now();
                }
                self.set_state(
                    &running.job,
                    JobState::Running {
                        prompt_id: running.prompt_id.clone(),
                        node: None,
                    },
                );
            }
            Ok(queue) if queue.position(&running.prompt_id).is_some() => {
                // Still waiting in ComfyUI's own queue: keep waiting.
                if let Some(current) = self.running.as_mut() {
                    current.submitted_at = Instant::now();
                }
            }
            Ok(_) => match self.client.history(&running.prompt_id).await {
                Ok(None) => {
                    self.settle(
                        &running.job,
                        JobState::Failed {
                            error: JobError::Lost,
                        },
                    );
                    self.running = None;
                    self.start_next().await;
                }
                Ok(Some(_)) => self.finish_run(running).await,
                Err(error) => {
                    self.settle(
                        &running.job,
                        JobState::Failed {
                            error: JobError::Fetch {
                                message: format!("could not read the history: {error}"),
                            },
                        },
                    );
                    self.running = None;
                    self.start_next().await;
                }
            },
            Err(_) => {
                // ComfyUI is unreachable right now; try again next stale window.
                if let Some(current) = self.running.as_mut() {
                    current.submitted_at = Instant::now();
                }
            }
        }
    }

    /// Stops whatever is running, preferring the queue over the global
    /// interrupt: `/interrupt` kills the current prompt, whoever asked for it.
    async fn stop_running(&mut self, running: &Running) {
        let deleted = self
            .client
            .delete_queued(&running.prompt_id)
            .await
            .unwrap_or(false);
        if !deleted && running.started_at.is_some() {
            let _ = self.client.interrupt().await;
        }
    }

    async fn cancel(&mut self, id: &str, owner: &str) -> CancelOutcome {
        let Some(job) = self.jobs.get(id) else {
            return CancelOutcome::Unknown;
        };
        if job.owner != owner {
            return CancelOutcome::Unknown;
        }
        match job.state.clone() {
            JobState::Queued => {
                self.queue.retain(|queued| queued != id);
                self.settle(id, JobState::Cancelled);
                self.publish_positions();
                CancelOutcome::Cancelled
            }
            JobState::Submitted { prompt_id } | JobState::Running { prompt_id, .. } => {
                let ours = self
                    .running
                    .as_ref()
                    .is_some_and(|running| running.prompt_id == prompt_id);
                if ours {
                    let deleted = self.client.delete_queued(&prompt_id).await.unwrap_or(false);
                    let started = self
                        .running
                        .as_ref()
                        .and_then(|running| running.started_at)
                        .is_some();
                    if !deleted && started {
                        let _ = self.client.interrupt().await;
                    }
                    self.running = None;
                }
                self.settle(id, JobState::Cancelled);
                self.start_next().await;
                CancelOutcome::Cancelled
            }
            JobState::Done { .. } | JobState::Failed { .. } | JobState::Cancelled => {
                CancelOutcome::Settled
            }
        }
    }

    fn settle(&mut self, id: &str, state: JobState) {
        if let Some(job) = self.jobs.get_mut(id) {
            job.state = state;
            job.finished = Some(Instant::now());
            job.position = None;
        }
        self.publish(id);
    }

    fn set_state(&mut self, id: &str, state: JobState) {
        if let Some(job) = self.jobs.get_mut(id) {
            job.state = state;
            job.position = None;
        }
        self.publish(id);
    }

    fn publish(&self, id: &str) {
        let Some(job) = self.jobs.get(id) else {
            return;
        };
        let snapshot = job.snapshot();
        if let Ok(mut snapshots) = self.snapshots.lock() {
            snapshots.insert(id.to_string(), snapshot);
        }
    }

    fn publish_positions(&mut self) {
        let mut changed = Vec::new();
        for (index, id) in self.queue.iter().enumerate() {
            if let Some(job) = self.jobs.get_mut(id)
                && job.position != Some(index + 1)
            {
                job.position = Some(index + 1);
                changed.push(id.clone());
            }
        }
        for id in changed {
            self.publish(&id);
        }
    }

    fn execution_budget(&self, id: &str) -> Duration {
        self.jobs
            .get(id)
            .and_then(|job| self.registry.get(&job.style))
            .and_then(|workflow| workflow.timeout_s())
            .map(Duration::from_secs)
            .unwrap_or_else(|| self.config.exec_timeout())
    }

    fn forget_stale_dedupes(&mut self) {
        let now = Instant::now();
        self.recent
            .retain(|_, (_, at)| now.duration_since(*at) < DEDUPE_TTL);
    }

    fn prune_images(&self, dest: &Path) {
        // A full disk is not a reason to fail a job that already produced its
        // image, so the error has nowhere useful to go.
        let _ = images::prune(dest, self.config.keep_images);
    }
}

/// Two requests are the same job when they produce the same graph. The seed is
/// already in it (and sampled by the caller, never `-1`), and `count` is not a
/// graph input, so it goes in the key by hand.
fn dedupe_key(graph: &Value, count: u64) -> String {
    let text = serde_json::to_string(graph).unwrap_or_default();
    images::id_of(format!("{count}|{text}").as_bytes())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use serde_json::{Value, json};

    use super::*;
    use crate::draw::comfy::{Fut, History, ImageRef, Queue, Queued, Submitted, Uploaded};

    const GRAPH: &str = r#"{
        "5": { "class_type": "EmptyLatentImage", "inputs": { "width": 1024, "height": 1024, "batch_size": 1 } },
        "6": { "class_type": "CLIPTextEncode", "inputs": { "text": "" } },
        "7": { "class_type": "KSampler", "inputs": { "seed": 0 } },
        "9": { "class_type": "SaveImage", "inputs": { "images": ["8", 0] } }
    }"#;

    /// A ComfyUI that answers instantly and can be told to lose a prompt.
    #[derive(Clone, Default)]
    struct Fake {
        inner: Arc<Inner>,
    }

    #[derive(Default)]
    struct Inner {
        graphs: Mutex<Vec<Value>>,
        ids: Mutex<Vec<String>>,
        history: Mutex<HashMap<String, History>>,
        images: Mutex<HashMap<String, Vec<u8>>>,
        running: Mutex<Vec<String>>,
        rejected: Mutex<Option<String>>,
        forgets: AtomicBool,
        interrupts: AtomicUsize,
        counter: AtomicUsize,
    }

    impl Fake {
        fn submitted(&self) -> usize {
            self.inner.graphs.lock().expect("the fake").len()
        }

        fn prompts(&self) -> Vec<String> {
            self.inner.ids.lock().expect("the fake").clone()
        }

        /// The `prompt` text of every graph that was submitted, in order.
        fn asked(&self) -> Vec<String> {
            self.inner
                .graphs
                .lock()
                .expect("the fake")
                .iter()
                .map(|graph| {
                    graph["6"]["inputs"]["text"]
                        .as_str()
                        .unwrap_or_default()
                        .to_string()
                })
                .collect()
        }

        fn interrupted(&self) -> usize {
            self.inner.interrupts.load(Ordering::SeqCst)
        }

        fn reject(&self, node_errors: &str) {
            *self.inner.rejected.lock().expect("the fake") = Some(node_errors.to_string());
        }

        fn forget(&self) {
            self.inner.forgets.store(true, Ordering::SeqCst);
        }
    }

    impl Comfy for Fake {
        fn submit<'a>(&'a self, graph: &'a Value) -> Fut<'a, Submitted, SubmitError> {
            Box::pin(async move {
                if let Some(node_errors) = self.inner.rejected.lock().expect("the fake").clone() {
                    return Err(SubmitError::Rejected {
                        node_errors: json!({ "7": node_errors }),
                    });
                }
                let number = self.inner.counter.fetch_add(1, Ordering::SeqCst) as u64 + 1;
                let prompt_id = format!("p{number}");
                let image = ImageRef {
                    filename: format!("{prompt_id}.png"),
                    subfolder: String::new(),
                    kind: "output".to_string(),
                };
                let history = History {
                    images: vec![image.clone()],
                    nodes: BTreeMap::from([("9".to_string(), vec![image.clone()])]),
                    status: "success".to_string(),
                };
                self.inner
                    .graphs
                    .lock()
                    .expect("the fake")
                    .push(graph.clone());
                self.inner
                    .ids
                    .lock()
                    .expect("the fake")
                    .push(prompt_id.clone());
                self.inner
                    .history
                    .lock()
                    .expect("the fake")
                    .insert(prompt_id.clone(), history);
                self.inner
                    .images
                    .lock()
                    .expect("the fake")
                    .insert(image.filename.clone(), vec![number as u8; 4]);
                Ok(Submitted { prompt_id, number })
            })
        }

        fn upload<'a>(&'a self, _name: &'a str, _bytes: &'a [u8]) -> Fut<'a, Uploaded> {
            Box::pin(async move { anyhow::bail!("the scheduler never uploads") })
        }

        fn history<'a>(&'a self, prompt_id: &'a str) -> Fut<'a, Option<History>> {
            Box::pin(async move {
                if self.inner.forgets.load(Ordering::SeqCst) {
                    return Ok(None);
                }
                Ok(self
                    .inner
                    .history
                    .lock()
                    .expect("the fake")
                    .get(prompt_id)
                    .cloned())
            })
        }

        fn view<'a>(&'a self, image: &'a ImageRef) -> Fut<'a, Vec<u8>> {
            Box::pin(async move {
                self.inner
                    .images
                    .lock()
                    .expect("the fake")
                    .get(&image.filename)
                    .cloned()
                    .ok_or_else(|| anyhow::anyhow!("no image `{}`", image.filename))
            })
        }

        fn queue<'a>(&'a self) -> Fut<'a, Queue> {
            Box::pin(async move {
                let running = self
                    .inner
                    .running
                    .lock()
                    .expect("the fake")
                    .iter()
                    .cloned()
                    .map(|prompt_id| Queued {
                        prompt_id,
                        number: 0,
                    })
                    .collect();
                Ok(Queue {
                    running,
                    pending: Vec::new(),
                })
            })
        }

        fn interrupt<'a>(&'a self) -> Fut<'a, ()> {
            Box::pin(async move {
                self.inner.interrupts.fetch_add(1, Ordering::SeqCst);
                self.inner.running.lock().expect("the fake").clear();
                Ok(())
            })
        }

        fn delete_queued<'a>(&'a self, _prompt_id: &'a str) -> Fut<'a, bool> {
            // The fake always says the prompt is already executing, which is the
            // case the interrupt path exists for.
            Box::pin(async move { Ok(false) })
        }
    }

    fn scratch(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("weftic-draw-sched-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("a scratch directory");
        dir
    }

    fn manifest(style: &str, family: &str) -> String {
        format!(
            r#"
id = "{style}"
style = "{style}"
kind = "image"
family = "{family}"

[graph]
file = "graph.api.json"

[params.prompt]
node = "6"
input = "text"
type = "string"
required = true

[params.seed]
node = "7"
input = "seed"
type = "int"

[outputs]
images = {{ node = "9", field = "images" }}
"#
        )
    }

    fn plant(root: &Path, style: &str, family: &str) {
        let dir = root.join(style);
        std::fs::create_dir_all(&dir).expect("a workflow directory");
        std::fs::write(dir.join("manifest.toml"), manifest(style, family)).expect("a manifest");
        std::fs::write(dir.join("graph.api.json"), GRAPH).expect("a graph");
    }

    fn registry(name: &str, styles: &[(&str, &str)]) -> Arc<Registry> {
        let root = scratch(&format!("{name}-workflows"));
        for (style, family) in styles {
            plant(&root, style, family);
        }
        Arc::new(Registry::load(&root, styles[0].0).expect("a loadable registry"))
    }

    fn config() -> DrawConfig {
        DrawConfig {
            enabled: true,
            base_url: "http://127.0.0.1:1".to_string(),
            workflows: PathBuf::from("."),
            default_style: "moss".to_string(),
            queue_limit: 8,
            submit_wait_ms: 100,
            exec_timeout_s: 300,
            stale_after_s: 120,
            image_dir: PathBuf::from("images"),
            keep_images: 200,
        }
    }

    struct Harness {
        handle: DrawHandle,
        fake: Fake,
        events: mpsc::Sender<Event>,
        dest: PathBuf,
    }

    fn harness(name: &str, styles: &[(&str, &str)], config: DrawConfig) -> Harness {
        let fake = Fake::default();
        let (events, receiver) = mpsc::channel(16);
        let handle = DrawHandle::spawn(
            Arc::new(fake.clone()),
            registry(name, styles),
            config,
            Some(receiver),
        );
        let dest = scratch(&format!("{name}-images"));
        Harness {
            handle,
            fake,
            events,
            dest,
        }
    }

    fn request(harness: &Harness, style: &str, prompt: &str, seed: i64) -> DrawRequest {
        DrawRequest {
            owner: "chat:1".to_string(),
            style: Some(style.to_string()),
            params: BTreeMap::from([
                ("prompt".to_string(), Value::from(prompt)),
                ("seed".to_string(), Value::from(seed)),
            ]),
            dest: harness.dest.clone(),
        }
    }

    async fn eventually(what: &str, mut check: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if check() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("timed out waiting for {what}");
    }

    async fn finish_current(harness: &Harness) {
        let prompt_id = harness
            .fake
            .prompts()
            .last()
            .cloned()
            .expect("a submitted prompt");
        harness
            .events
            .send(Event::Success { prompt_id })
            .await
            .expect("an event");
    }

    fn state_of(harness: &Harness, id: &str) -> String {
        harness
            .handle
            .snapshot(id)
            .map(|snapshot| snapshot.state.name().to_string())
            .unwrap_or_else(|| "missing".to_string())
    }

    fn error_of(harness: &Harness, id: &str) -> Option<String> {
        match harness.handle.snapshot(id).map(|snapshot| snapshot.state) {
            Some(JobState::Failed { error }) => Some(error.to_string()),
            _ => None,
        }
    }

    #[tokio::test]
    async fn runs_one_prompt_at_a_time() {
        let harness = harness("serial", &[("moss", "moss")], config());
        harness
            .handle
            .enqueue(request(&harness, "moss", "a cat", 1))
            .await
            .expect("a ticket");
        assert_eq!(harness.fake.submitted(), 1);
        harness
            .handle
            .enqueue(request(&harness, "moss", "a dog", 2))
            .await
            .expect("a ticket");
        assert_eq!(
            harness.fake.submitted(),
            1,
            "the second job must wait for the first"
        );
        finish_current(&harness).await;
        eventually("the second prompt", || harness.fake.submitted() == 2).await;
    }

    #[tokio::test]
    async fn two_runs_of_one_family_then_the_other_family_jumps_the_queue() {
        let harness = harness(
            "affinity",
            &[
                ("moss_a", "moss"),
                ("moss_b", "moss"),
                ("moss_c", "moss"),
                ("h3", "h3"),
            ],
            config(),
        );
        for (style, prompt) in [
            ("moss_a", "a"),
            ("moss_b", "b"),
            ("moss_c", "c"),
            ("h3", "h"),
        ] {
            harness
                .handle
                .enqueue(request(&harness, style, prompt, 1))
                .await
                .expect("a ticket");
        }
        for expected in 2..=4usize {
            finish_current(&harness).await;
            eventually("the next prompt", || harness.fake.submitted() == expected).await;
        }
        let asked = harness.fake.asked();
        let shown: Vec<&str> = asked.iter().map(String::as_str).collect();
        assert_eq!(
            shown,
            vec!["a", "b", "h", "c"],
            "after two runs of one family the other family goes first"
        );
    }

    #[tokio::test]
    async fn the_same_request_twice_is_the_same_job() {
        let harness = harness("dedupe", &[("moss", "moss")], config());
        let first = harness
            .handle
            .enqueue(request(&harness, "moss", "a cat", 7))
            .await
            .expect("a ticket");
        let second = harness
            .handle
            .enqueue(request(&harness, "moss", "a cat", 7))
            .await
            .expect("a ticket");
        assert_eq!(first.id, second.id);
        assert!(!first.dedup);
        assert!(
            second.dedup,
            "the second answer must admit it is the first job"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(harness.fake.submitted(), 1);
    }

    #[tokio::test]
    async fn a_different_seed_is_a_different_job() {
        let harness = harness("seeds", &[("moss", "moss")], config());
        let first = harness
            .handle
            .enqueue(request(&harness, "moss", "a cat", 7))
            .await
            .expect("a ticket");
        let second = harness
            .handle
            .enqueue(request(&harness, "moss", "a cat", 8))
            .await
            .expect("a ticket");
        assert_ne!(first.id, second.id);
        assert!(!second.dedup);
    }

    #[tokio::test]
    async fn a_count_runs_the_job_several_times_and_keeps_every_image() {
        let harness = harness("count", &[("moss", "moss")], config());
        let mut request = request(&harness, "moss", "a cat", 1);
        request.params.insert("count".to_string(), Value::from(2));
        let ticket = harness.handle.enqueue(request).await.expect("a ticket");
        finish_current(&harness).await;
        eventually("the second run", || harness.fake.submitted() == 2).await;
        finish_current(&harness).await;
        eventually("the job to settle", || {
            state_of(&harness, &ticket.id) == "done"
        })
        .await;
        let snapshot = harness.handle.snapshot(&ticket.id).expect("a finished job");
        assert_eq!(snapshot.images.len(), 2, "one image per run");
        for image in &snapshot.images {
            assert!(
                image.path.exists(),
                "{} should be on disk",
                image.path.display()
            );
        }
        assert_ne!(snapshot.images[0].id, snapshot.images[1].id);
    }

    #[tokio::test]
    async fn a_full_queue_is_busy_at_once() {
        let mut config = config();
        config.queue_limit = 1;
        let harness = harness("busy", &[("moss", "moss")], config);
        harness
            .handle
            .enqueue(request(&harness, "moss", "a cat", 1))
            .await
            .expect("a ticket");
        let waiting = harness
            .handle
            .enqueue(request(&harness, "moss", "a dog", 2))
            .await
            .expect("a ticket");
        assert_eq!(
            harness
                .handle
                .snapshot(&waiting.id)
                .expect("a waiting job")
                .position,
            Some(1),
            "a waiting job knows its place"
        );
        let refused = harness
            .handle
            .enqueue(request(&harness, "moss", "a bird", 3))
            .await;
        let message = match refused {
            Err(error) => error.to_string(),
            Ok(_) => panic!("the third job should have been refused"),
        };
        assert_eq!(
            message,
            "the draw queue is full (1 waiting); ask again once some jobs finish"
        );
    }

    #[tokio::test]
    async fn cancelling_a_queued_job_never_submits_it() {
        let harness = harness("cancel-queued", &[("moss", "moss")], config());
        harness
            .handle
            .enqueue(request(&harness, "moss", "a cat", 1))
            .await
            .expect("a ticket");
        let waiting = harness
            .handle
            .enqueue(request(&harness, "moss", "a dog", 2))
            .await
            .expect("a ticket");
        assert_eq!(
            harness.handle.cancel(&waiting.id, "chat:1").await,
            CancelOutcome::Cancelled
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(harness.fake.submitted(), 1);
        assert_eq!(state_of(&harness, &waiting.id), "cancelled");
    }

    #[tokio::test]
    async fn cancelling_the_running_job_interrupts_it() {
        let harness = harness("cancel-running", &[("moss", "moss")], config());
        let ticket = harness
            .handle
            .enqueue(request(&harness, "moss", "a cat", 1))
            .await
            .expect("a ticket");
        let prompt_id = harness.fake.prompts()[0].clone();
        harness
            .events
            .send(Event::Start {
                prompt_id: prompt_id.clone(),
            })
            .await
            .expect("an event");
        eventually("the run to start", || {
            state_of(&harness, &ticket.id) == "running"
        })
        .await;
        assert_eq!(
            harness.handle.cancel(&ticket.id, "chat:1").await,
            CancelOutcome::Cancelled
        );
        eventually("the interrupt", || harness.fake.interrupted() == 1).await;
        assert_eq!(state_of(&harness, &ticket.id), "cancelled");
    }

    #[tokio::test]
    async fn cancelling_a_finished_job_says_it_settled() {
        let harness = harness("cancel-done", &[("moss", "moss")], config());
        let ticket = harness
            .handle
            .enqueue(request(&harness, "moss", "a cat", 1))
            .await
            .expect("a ticket");
        finish_current(&harness).await;
        harness
            .handle
            .wait(&ticket.id, "chat:1", Duration::from_secs(2))
            .await
            .expect("a finished job");
        assert_eq!(
            harness.handle.cancel(&ticket.id, "chat:1").await,
            CancelOutcome::Settled
        );
        assert_eq!(harness.fake.interrupted(), 0);
    }

    #[tokio::test]
    async fn a_prompt_comfyui_forgot_is_lost() {
        let mut config = config();
        config.stale_after_s = 0;
        let harness = harness("lost", &[("moss", "moss")], config);
        harness.fake.forget();
        let ticket = harness
            .handle
            .enqueue(request(&harness, "moss", "a cat", 1))
            .await
            .expect("a ticket");
        eventually("the job to be declared lost", || {
            state_of(&harness, &ticket.id) == "failed"
        })
        .await;
        assert_eq!(
            error_of(&harness, &ticket.id).expect("an error"),
            "ComfyUI lost the prompt: it is neither running nor in the history"
        );
    }

    #[tokio::test]
    async fn a_run_that_outlives_its_deadline_is_stopped() {
        let mut config = config();
        config.exec_timeout_s = 0;
        let harness = harness("timeout", &[("moss", "moss")], config);
        let ticket = harness
            .handle
            .enqueue(request(&harness, "moss", "a cat", 1))
            .await
            .expect("a ticket");
        let prompt_id = harness.fake.prompts()[0].clone();
        harness
            .events
            .send(Event::Start { prompt_id })
            .await
            .expect("an event");
        eventually("the job to time out", || {
            state_of(&harness, &ticket.id) == "failed"
        })
        .await;
        assert_eq!(
            error_of(&harness, &ticket.id).expect("an error"),
            "the run did not finish within 0s"
        );
        assert_eq!(harness.fake.interrupted(), 1);
    }

    #[tokio::test]
    async fn a_rejected_graph_fails_the_job_with_the_node_errors() {
        let harness = harness("rejected", &[("moss", "moss")], config());
        harness.fake.reject("bad image input");
        let ticket = harness
            .handle
            .enqueue(request(&harness, "moss", "a cat", 1))
            .await
            .expect("a ticket: the arguments bound, ComfyUI refused the graph");
        eventually("the job to fail", || {
            state_of(&harness, &ticket.id) == "failed"
        })
        .await;
        assert_eq!(
            error_of(&harness, &ticket.id).expect("an error"),
            "ComfyUI rejected the workflow: {\"7\":\"bad image input\"}"
        );
    }

    #[tokio::test]
    async fn a_job_is_invisible_to_another_session() {
        let harness = harness("owner", &[("moss", "moss")], config());
        let ticket = harness
            .handle
            .enqueue(request(&harness, "moss", "a cat", 1))
            .await
            .expect("a ticket");
        assert!(
            harness
                .handle
                .wait(&ticket.id, "chat:2", Duration::from_millis(100))
                .await
                .is_none(),
            "another session must not see the job"
        );
        assert_eq!(
            harness.handle.cancel(&ticket.id, "chat:2").await,
            CancelOutcome::Unknown
        );
    }

    #[tokio::test]
    async fn a_finished_image_is_on_disk_under_its_hash() {
        let harness = harness("on-disk", &[("moss", "moss")], config());
        let ticket = harness
            .handle
            .enqueue(request(&harness, "moss", "a cat", 1))
            .await
            .expect("a ticket");
        finish_current(&harness).await;
        harness
            .handle
            .wait(&ticket.id, "chat:1", Duration::from_secs(2))
            .await
            .expect("a finished job");
        let snapshot = harness.handle.snapshot(&ticket.id).expect("a job");
        let image = snapshot.images.first().expect("one image");
        let bytes = std::fs::read(&image.path).expect("the image on disk");
        assert_eq!(bytes, vec![1u8; 4]);
        assert_eq!(image.path, harness.dest.join(format!("{}.png", image.id)));
        assert_eq!(image.id, images::id_of(&bytes));
    }
}
