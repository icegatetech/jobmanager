//! Read-only access to the job state workers keep in object storage.
//!
//! [`JobStateReader`] sits beside [`ObjectStorage`](super::object_storage::ObjectStorage) over the
//! same [`Backend`], and lists and reads what workers wrote. What it hands out are snapshots of the
//! stored representation, and every verdict on them is a rule `core` owns: a [`TaskRun`] is a task
//! rebuilt the way a worker rebuilds it.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use chrono::{DateTime, TimeDelta, Utc};
use tokio_util::sync::CancellationToken;
use tracing::debug;
use uuid::Uuid;

use crate::core::error::{Error, Result};
use crate::core::job::{JobCode, JobStatus};
use crate::core::task::{DependencyTolerance, SkipCause, Task, TaskAvailability, TaskCode, TaskRetry, TaskStatus};
use crate::infra::metrics::{MetricsSink, NoopMetrics};
use crate::infra::retrier::{Retrier, RetryStep};
#[cfg(feature = "storage-azure")]
use crate::storage::azure::{AzureBackend, AzureConfig};
use crate::storage::backend::{Backend, ListedObject, ListingRequest};
#[cfg(feature = "storage-gcs")]
use crate::storage::gcs::{GcsBackend, GcsConfig};
use crate::storage::paths::{StateObjectKey, StateObjectKeys};
#[cfg(feature = "storage-s3")]
use crate::storage::s3::{S3Backend, S3Config};
use crate::storage::state::StoredJob;
use crate::storage::state_codec::JobStateCodecKind;
use crate::storage::{StorageError, StorageResult};

/// Lists and reads the job state workers keep in one bucket or container, and changes none of it.
///
/// Built from the configuration a pool is built from, and reads the state objects under its state
/// prefix. What it guarantees:
///
/// - **It never writes.** Every call is a listing or a read: no write, no delete, and no start of a
///   task. It shares nothing with a pool either - no client, no cache - so a pool's passes cost what
///   they cost without it.
/// - **It never creates the container.** Building one checks that the container is reachable with
///   creation turned off, whatever the configuration says, and fails when it is not there.
/// - **It reads either codec.** Each object is decoded by the codec its key's extension names, so a
///   prefix holding state of both is read whole; the codec the configuration names is not used.
/// - **It repeats what a repetition can clear.** A request the store refused with a status that
///   clears on its own - a timeout, `429`, `5xx` - is repeated under the retry policy the
///   configuration names, the way a pool's are, so an error that reaches the caller is one no
///   repetition cleared. Nothing else is repeated: a call that meets no failure costs exactly the
///   requests its own documentation names.
///
/// That policy is the one the configuration names, and its default is sized for a worker in the
/// background: against a store that keeps refusing, one call lasts every attempt the policy allows,
/// each up to the request timeout, plus the backoff delays between them, each capped at the last of
/// them. A caller answering a person - a console page - gives the reader's configuration a short
/// [`RetrierConfig`](crate::RetrierConfig), or cancels the token it passed once a deadline of its
/// own passes.
///
/// Building a reader takes no token: its container check runs under the configuration's retry
/// policy alone, so against a store that never answers `JobStateReader::s3`, `::azure` and `::gcs`
/// last every attempt of that policy - a caller bounding the build gives the configuration a short
/// [`RetrierConfig`](crate::RetrierConfig).
///
/// What it reads is a snapshot: workers go on writing, and cleanup goes on deleting old iterations,
/// so an iteration a listing named may have moved on, or be gone, by the time it is read.
pub struct JobStateReader {
    store: Box<dyn Backend>,
    state_object_keys: StateObjectKeys,
    retrier: Retrier,
}

impl JobStateReader {
    /// Reader of the S3-compatible bucket `config` names, under its state prefix.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Other`] naming the bucket when it is not there or cannot be reached, once
    /// the retries `config` names are spent.
    #[cfg(feature = "storage-s3")]
    pub async fn s3(config: S3Config) -> Result<Self> {
        Self::from_s3_config(config, Arc::new(NoopMetrics)).await
    }

    /// [`JobStateReader::s3`], with every request reported to `metrics`.
    #[cfg(feature = "storage-s3")]
    pub(crate) async fn from_s3_config(config: S3Config, metrics: Arc<dyn MetricsSink>) -> Result<Self> {
        let config = config.with_container_creation(false);
        let (store, retrier) = S3Backend::connect(&config, metrics).await?;

        Ok(Self::new(Box::new(store), retrier, config.into_state_prefix()))
    }

    /// Reader of the Azure Blob Storage container `config` names, under its state prefix.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Other`] naming the container when it is not there or cannot be reached, once
    /// the retries `config` names are spent, and when the endpoint or the account key is unusable.
    #[cfg(feature = "storage-azure")]
    pub async fn azure(config: AzureConfig) -> Result<Self> {
        Self::from_azure_config(config, Arc::new(NoopMetrics)).await
    }

    /// [`JobStateReader::azure`], with every request reported to `metrics`.
    #[cfg(feature = "storage-azure")]
    pub(crate) async fn from_azure_config(config: AzureConfig, metrics: Arc<dyn MetricsSink>) -> Result<Self> {
        let config = config.with_container_creation(false);
        let (store, retrier) = AzureBackend::connect(&config, metrics).await?;

        Ok(Self::new(Box::new(store), retrier, config.into_state_prefix()))
    }

    /// Reader of the Google Cloud Storage bucket `config` names, under its state prefix. No project
    /// has to be named: a reader creates no bucket to name one for.
    ///
    /// The credentials need `storage.buckets.get` on the bucket as well as object read and list: the
    /// bucket's metadata is read to check that it is reachable, and a refusal of that read fails the
    /// build.
    ///
    /// A bucket removed after the build reads in [`Self::read_iteration`] as an iteration that is not
    /// stored any more: this provider answers a missing bucket and a missing object alike.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Other`] naming the bucket when it is not there or cannot be reached, once
    /// the retries `config` names are spent, and when the credentials cannot be built.
    #[cfg(feature = "storage-gcs")]
    pub async fn gcs(config: GcsConfig) -> Result<Self> {
        Self::from_gcs_config(config, Arc::new(NoopMetrics)).await
    }

    /// [`JobStateReader::gcs`], with every request reported to `metrics`.
    #[cfg(feature = "storage-gcs")]
    pub(crate) async fn from_gcs_config(config: GcsConfig, metrics: Arc<dyn MetricsSink>) -> Result<Self> {
        let config = config.with_container_creation(false);
        let (store, retrier) = GcsBackend::connect(&config, metrics).await?;

        Ok(Self::new(Box::new(store), retrier, config.into_state_prefix()))
    }

    fn new(store: Box<dyn Backend>, retrier: Retrier, state_prefix: String) -> Self {
        Self {
            store,
            state_object_keys: StateObjectKeys::new(state_prefix),
            retrier,
        }
    }

    /// Every job that has state under the prefix, each with every iteration the listing named.
    ///
    /// One listing of the prefix, a request per page of the size the configuration names, and no
    /// read; a page refused with a status that clears on its own is asked for again, alone. Jobs
    /// come in the order of their codes, the iterations of each newest first. An object
    /// that is not a state object - a stray file, a key nested below a job's prefix, a name whose
    /// number does not parse - is skipped. An iteration stored by both codecs is listed once for
    /// each. An empty result means no state is stored under the prefix.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Cancelled`] when `cancel_token` stopped the listing, and [`Error::Other`]
    /// when the store refused a page of it in a way no repetition cleared.
    pub async fn list_jobs(&self, cancel_token: &CancellationToken) -> Result<Vec<JobListing>> {
        let mut iterations_by_job: BTreeMap<String, Vec<IterationListing>> = BTreeMap::new();
        self.list_state_objects(
            &self.state_object_keys.build_state_prefix(),
            cancel_token,
            |state_object_key, object| {
                let iteration = IterationListing::from_listed_object(&state_object_key, object);
                match iterations_by_job.get_mut(state_object_key.job_code()) {
                    Some(iterations) => iterations.push(iteration),
                    None => {
                        iterations_by_job.insert(state_object_key.job_code().to_string(), vec![iteration]);
                    }
                }
            },
        )
        .await
        .map_err(|error| Self::translate_storage_error(&error))?;

        Ok(iterations_by_job
            .into_iter()
            .map(|(code, iterations)| JobListing {
                code: JobCode::new(code),
                iterations,
            })
            .collect())
    }

    /// Iterations of `code` the store holds, newest first.
    ///
    /// One listing of the job's prefix, paged and repeated as [`Self::list_jobs`]'s is, and no
    /// read. Objects that are not state objects of this job are skipped, as [`Self::list_jobs`]
    /// skips them. Empty when no state of the job is stored.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Cancelled`] when `cancel_token` stopped the listing, and [`Error::Other`]
    /// when the store refused a page of it in a way no repetition cleared.
    pub async fn list_iterations(
        &self,
        code: &JobCode,
        cancel_token: &CancellationToken,
    ) -> Result<Vec<IterationListing>> {
        let mut iterations = Vec::new();
        self.list_state_objects(
            &self.state_object_keys.build_job_prefix(code),
            cancel_token,
            |state_object_key, object| {
                if state_object_key.job_code() == code.as_str() {
                    iterations.push(IterationListing::from_listed_object(&state_object_key, object));
                }
            },
        )
        .await
        .map_err(|error| Self::translate_storage_error(&error))?;

        Ok(iterations)
    }

    /// The state of the iteration of `code` that `iteration` names, decoded by the codec it names.
    ///
    /// One read of whatever the store holds under that key when the request lands, which may be
    /// newer than what the listing saw: workers go on writing the iteration they run. A read refused
    /// with a status that clears on its own is repeated; one whose object does not decode is not,
    /// since no repetition changes what is stored. `None` when the object is not stored any more -
    /// cleanup deletes old iterations, and one a listing named can be gone by the time it is read.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Cancelled`] when `cancel_token` stopped the read, and [`Error::Other`] when
    /// the store refused it in a way no repetition cleared or the object does not decode as job
    /// state.
    pub async fn read_iteration(
        &self,
        code: &JobCode,
        iteration: &IterationListing,
        cancel_token: &CancellationToken,
    ) -> Result<Option<JobRun>> {
        let key = self
            .state_object_keys
            .build_iteration_key(code, iteration.iter_num, iteration.codec);

        let read = self
            .retrier
            .retry(
                || async {
                    match self.store.get_object(&key, None, cancel_token).await {
                        Ok(state_bytes) => Ok(RetryStep::Done(Some(state_bytes))),
                        Err(StorageError::NotFound(_)) => Ok(RetryStep::Done(None)),
                        Err(error) => error.into_retry_step(),
                    }
                },
                cancel_token,
            )
            .await
            .map_err(|error| Self::translate_storage_error(&error))?;
        let Some(state_bytes) = read else {
            return Ok(None);
        };
        let stored_job = iteration
            .codec
            .codec()
            .deserialize(&state_bytes)
            .map_err(|error| Self::translate_storage_error(&error))?;

        Ok(Some(JobRun::from_stored_job(stored_job)))
    }

    /// Walks every page of the listing of `prefix`, handing each state object it names to
    /// `visit_state_object` and skipping every other key. Each page is repeated on its own, so a
    /// refusal of the last one does not cost the ones before it again.
    async fn list_state_objects(
        &self,
        prefix: &str,
        cancel_token: &CancellationToken,
        mut visit_state_object: impl FnMut(StateObjectKey<'_>, &ListedObject) + Send,
    ) -> StorageResult<()> {
        let mut cursor: Option<String> = None;

        loop {
            if cancel_token.is_cancelled() {
                return Err(StorageError::Cancelled);
            }

            let listed_page = self
                .retrier
                .retry(
                    || {
                        let cursor = cursor.clone();
                        async move {
                            let request = ListingRequest {
                                prefix,
                                start_key: None,
                                page_size: self.store.list_page_size(),
                                cursor,
                            };
                            match self.store.list_objects(request, cancel_token).await {
                                Ok(listed_page) => Ok(RetryStep::Done(listed_page)),
                                Err(error) => error.into_retry_step(),
                            }
                        }
                    },
                    cancel_token,
                )
                .await?;

            for object in &listed_page.objects {
                match self.state_object_keys.parse_key(&object.key) {
                    Some(state_object_key) => visit_state_object(state_object_key, object),
                    None => debug!("Skipping object {} that is not a state object", object.key),
                }
            }

            cursor = listed_page.next_cursor;
            if cursor.is_none() {
                return Ok(());
            }
        }
    }

    /// The public error a failed storage call amounts to, once the retries are behind it: a
    /// cancellation stays one, and every other failure is reported with what the store said.
    fn translate_storage_error(error: &StorageError) -> Error {
        match error {
            StorageError::Cancelled => Error::Cancelled,
            #[cfg(any(feature = "storage-s3", feature = "storage-azure"))]
            StorageError::ContainerNotFound(_) => Error::Other(format!("Failed to read job state: {error}")),
            StorageError::NotFound(_)
            | StorageError::ConcurrentModification(_)
            | StorageError::Serialization(_)
            | StorageError::Backend(_)
            | StorageError::Timeout
            | StorageError::RateLimited
            | StorageError::ServiceUnavailable
            | StorageError::Auth(_)
            | StorageError::AttemptsSpent(_)
            | StorageError::Other(_) => Error::Other(format!("Failed to read job state: {error}")),
        }
    }
}

// Written by hand rather than derived: the backend holds the store's credentials.
impl std::fmt::Debug for JobStateReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JobStateReader")
            .field("state_object_keys", &self.state_object_keys)
            .finish_non_exhaustive()
    }
}

/// One job a listing found, with every iteration of it the listing named.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobListing {
    code: JobCode,
    /// Newest first, and never empty: a job is listed because a state object of it was.
    iterations: Vec<IterationListing>,
}

impl JobListing {
    /// Code of the job, as its state objects' keys name it.
    pub const fn code(&self) -> &JobCode {
        &self.code
    }

    /// Every iteration the listing named, newest first.
    pub const fn iterations(&self) -> &[IterationListing] {
        self.iterations.as_slice()
    }

    /// The newest iteration the listing named, which is the one workers run on.
    pub const fn newest(&self) -> &IterationListing {
        // Never out of bounds: a listing is built around the state object it was found by.
        &self.iterations.as_slice()[0]
    }
}

/// One iteration a listing named: what a read of it needs, and what the listing said about the
/// object without reading it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IterationListing {
    iter_num: u64,
    codec: JobStateCodecKind,
    last_modified: Option<DateTime<Utc>>,
    size: Option<u64>,
}

impl IterationListing {
    const fn from_listed_object(state_object_key: &StateObjectKey<'_>, object: &ListedObject) -> Self {
        Self {
            iter_num: state_object_key.iter_num(),
            codec: state_object_key.codec_kind(),
            last_modified: object.last_modified,
            size: object.size,
        }
    }

    /// Number of the iteration, as the object's key names it.
    pub const fn iter_num(&self) -> u64 {
        self.iter_num
    }

    /// Codec the object was written with, which its key names.
    pub const fn codec(&self) -> JobStateCodecKind {
        self.codec
    }

    /// When the store says the object was last written, `None` where the listing left it out or
    /// named one that does not read as an instant. Some providers answer in whole seconds, so two
    /// writes within one second can carry one instant.
    pub const fn last_modified(&self) -> Option<DateTime<Utc>> {
        self.last_modified
    }

    /// Length of the object in bytes, `None` where the listing left it out or named one that does
    /// not read as a length.
    pub const fn size(&self) -> Option<u64> {
        self.size
    }
}

/// One iteration of a job as its state object holds it.
#[derive(Debug, Clone)]
pub struct JobRun {
    id: Uuid,
    code: JobCode,
    iter_num: u64,
    status: JobStatus,
    started_at: DateTime<Utc>,
    running_at: Option<DateTime<Utc>>,
    completed_at: Option<DateTime<Utc>>,
    updated_by: Uuid,
    tasks_by_id: HashMap<Uuid, TaskRun>,
}

impl JobRun {
    fn from_stored_job(stored_job: StoredJob) -> Self {
        let id = stored_job.id();
        let iter_num = stored_job.iter_num();
        let status = stored_job.status().clone();
        let started_at = stored_job.started_at();
        let running_at = stored_job.running_at();
        let completed_at = stored_job.completed_at();
        let updated_by = stored_job.updated_by();
        let (code, tasks) = stored_job.into_code_and_tasks();

        Self {
            id,
            code,
            iter_num,
            status,
            started_at,
            running_at,
            completed_at,
            updated_by,
            tasks_by_id: tasks.into_iter().map(|task| (*task.id(), TaskRun { task })).collect(),
        }
    }

    /// Identifier of the job, which each iteration carries over from the one before it.
    pub const fn id(&self) -> Uuid {
        self.id
    }

    /// Code of the job, as the state object holds it.
    pub const fn code(&self) -> &JobCode {
        &self.code
    }

    /// Number of the iteration, as the state object holds it.
    pub const fn iter_num(&self) -> u64 {
        self.iter_num
    }

    /// Status of the iteration when its state object was written.
    pub const fn status(&self) -> &JobStatus {
        &self.status
    }

    /// When the iteration was created.
    pub const fn started_at(&self) -> DateTime<Utc> {
        self.started_at
    }

    /// When the iteration began running, `None` while it has not.
    pub const fn running_at(&self) -> Option<DateTime<Utc>> {
        self.running_at
    }

    /// When the iteration reached a verdict, `None` while it has none.
    pub const fn completed_at(&self) -> Option<DateTime<Utc>> {
        self.completed_at
    }

    /// Worker whose write the state object is.
    pub const fn updated_by(&self) -> Uuid {
        self.updated_by
    }

    /// Tasks of the iteration, in no order a caller can rely on.
    pub fn tasks(&self) -> impl Iterator<Item = &TaskRun> {
        self.tasks_by_id.values()
    }

    /// What the state of task `task_id` means at `now`, by the rules the workers act on, its
    /// dependencies read among the tasks of this run. The moment is the caller's: no clock is read,
    /// so the tasks of one run judged at one moment agree.
    ///
    /// `None` when this run holds no task `task_id`.
    pub fn condition(&self, task_id: Uuid, now: DateTime<Utc>) -> Option<TaskCondition> {
        let task_run = self.tasks_by_id.get(&task_id)?;
        Some(TaskCondition::from_task(
            &task_run.task,
            |dependency_id| self.tasks_by_id.get(dependency_id).map(|dependency_run| &dependency_run.task),
            now,
        ))
    }
}

/// One task of a [`JobRun`], as the state object holds it.
#[derive(Debug, Clone)]
pub struct TaskRun {
    task: Task,
}

impl TaskRun {
    /// Identifier of the task, unique within its iteration.
    pub const fn id(&self) -> Uuid {
        *self.task.id()
    }

    /// Code of the task, as its job's description names it.
    pub const fn code(&self) -> &TaskCode {
        self.task.code()
    }

    /// Status of the task when its state object was written. What it means at a given moment is
    /// [`JobRun::condition`].
    pub const fn status(&self) -> &TaskStatus {
        self.task.status()
    }

    /// Starts the attempt budget was charged, the current one included. A takeover is not charged.
    pub const fn attempt(&self) -> u32 {
        self.task.attempt()
    }

    /// Starts the attempt budget allows.
    pub const fn max_attempts(&self) -> u32 {
        self.task.max_attempts()
    }

    /// Whether the latest refusal may be retried.
    pub const fn retry(&self) -> TaskRetry {
        self.task.retry()
    }

    /// Which failures of its dependencies the task declared it survives.
    pub const fn tolerance(&self) -> DependencyTolerance {
        self.task.tolerance()
    }

    /// Identifiers of the tasks of the same iteration this one waits for.
    pub fn depends_on(&self) -> &[Uuid] {
        self.task.depends_on()
    }

    /// Worker that created the task.
    pub const fn created_by_worker(&self) -> Uuid {
        self.task.created_by_worker()
    }

    /// Worker holding the task, `None` while nobody does.
    pub const fn processing_by(&self) -> Option<Uuid> {
        self.task.processing_by_worker()
    }

    /// How long one execution may hold the task before another worker may take it over.
    pub const fn timeout(&self) -> TimeDelta {
        self.task.timeout()
    }

    /// How long the task may live from its first start, takeovers and retries included.
    pub const fn max_lifetime(&self) -> TimeDelta {
        self.task.max_lifetime()
    }

    /// When the current execution started, `None` before the first start.
    pub const fn started_at(&self) -> Option<DateTime<Utc>> {
        self.task.started_at()
    }

    /// When the current execution's hold on the task ends, `None` before the first start.
    pub const fn deadline_at(&self) -> Option<DateTime<Utc>> {
        self.task.deadline_at()
    }

    /// When the task's maximum lifetime ends, `None` before the first start.
    pub const fn lifetime_deadline_at(&self) -> Option<DateTime<Utc>> {
        self.task.lifetime_deadline_at()
    }

    /// When the task was last resolved - completed, refused or skipped - `None` while it never was.
    pub const fn completed_at(&self) -> Option<DateTime<Utc>> {
        self.task.completed_at()
    }

    /// Why the task was last refused or skipped, empty when it never was.
    pub fn resolution_reason(&self) -> &str {
        self.task.resolution_reason()
    }

    /// Bytes the task was created with.
    pub fn input(&self) -> &[u8] {
        self.task.input()
    }

    /// Bytes the task completed with, empty until it did.
    pub fn output(&self) -> &[u8] {
        self.task.output()
    }

    /// The task's baggage: what its execution set over what its definition carried, a key both
    /// hold reading as the execution's value.
    ///
    /// The crate stores the entries and never reads them. A plain map rather than a
    /// [`Baggage`](crate::Baggage), because it is a view for reading and not one a task could be
    /// given: together the two may pass the limits.
    pub fn baggage(&self) -> BTreeMap<String, String> {
        let mut entries = self.task.definition_baggage().entries().clone();
        entries.extend(
            self.task
                .execution_baggage()
                .entries()
                .iter()
                .map(|(key, value)| (key.clone(), value.clone())),
        );
        entries
    }
}

/// What the state of a task means at a given moment, judged by the rules the workers act on.
///
/// A judgment of one moment rather than a stored state: a deadline and a maximum lifetime pass with
/// time, so the same task reads differently at different moments. The moment is the caller's and
/// no clock is read, so tasks judged at one moment give one consistent picture.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskCondition {
    /// Not started yet: waiting for a worker, or for its dependencies to settle.
    ///
    /// Only the direct dependencies are judged, as the state holds them, so this also covers a task
    /// the next worker pass may skip: one whose dependency reads as [`Self::Unreachable`] or
    /// [`Self::PastLifetime`], or is itself `Waiting` behind such a dependency. A task whose
    /// dependency its iteration does not hold reads as `Waiting` too, although no worker will start
    /// it: the workers report such an iteration as a deadlock.
    Waiting,
    /// Blocked on a dependency that settled in a way the task does not accept: the next worker pass
    /// skips it for the cause named.
    Unreachable(SkipCause),
    /// Started, and its deadline has not passed: the worker holding it still owns it. A deadline
    /// still holds at the instant it names.
    Running,
    /// Started, and its deadline has passed: any worker may take it over, which spends no attempt.
    ///
    /// The executor holding it may still be running: the deadline cancels its token and nothing
    /// more.
    DeadlineExpired,
    /// Past its maximum lifetime while still started, or while refused with retries to spare: it is
    /// failed rather than started again, whatever its deadline says.
    PastLifetime,
    /// Refused by its executor, and to be started again: the refusal was not declared final, the
    /// attempt budget is not spent, and the maximum lifetime has not passed. The start comes no
    /// earlier than [`FAILED_TASK_RETRY_PAUSE`](crate::core::task::FAILED_TASK_RETRY_PAUSE) after
    /// the refusal.
    RetryPending {
        /// Starts the attempt budget still allows, the next one included.
        attempts_left: u32,
    },
    /// Refused for good: its executor declared the refusal final, or the attempt budget is spent.
    /// Such a task stays `FailedForGood` once its maximum lifetime passes as well.
    ///
    /// A [`TaskStatus::Failed`](crate::core::task::TaskStatus::Failed) task reads this way only
    /// when its refusal ended it; one with retries to spare reads as [`Self::RetryPending`], or as
    /// [`Self::PastLifetime`] once its lifetime has passed.
    FailedForGood,
    /// Ended without being run to a result, for the cause named.
    Skipped(SkipCause),
    /// Finished successfully.
    Completed,
}

impl TaskCondition {
    /// What `task`'s state means at `now`, its dependencies found by `find_task`.
    ///
    /// A started task reads as a worker's pick treats it, so [`Self::DeadlineExpired`] is exactly a
    /// task a worker may take over. A terminal refusal is reported before the lifetime: the refusal
    /// settled the task when it was recorded, while the lifetime runs out afterwards whatever ended
    /// the task, and answering it first would turn every refusal of a closed iteration into a
    /// lifetime overrun.
    pub(crate) fn from_task<'a>(
        task: &Task,
        find_task: impl Fn(&Uuid) -> Option<&'a Task>,
        now: DateTime<Utc>,
    ) -> Self {
        match task.status() {
            TaskStatus::Todo => Self::Waiting,
            TaskStatus::Blocked => task
                .find_unreachable_dependency(find_task, now)
                .map_or(Self::Waiting, |(_, cause)| Self::Unreachable(cause)),
            TaskStatus::Started => match task.check_availability_at(now) {
                TaskAvailability::ExpiredPastLifetime => Self::PastLifetime,
                TaskAvailability::Pickable => Self::DeadlineExpired,
                // Never the answer for a started task: a retry follows a refusal.
                TaskAvailability::Unavailable | TaskAvailability::AwaitingRetry { .. } => Self::Running,
            },
            TaskStatus::Failed if task.is_terminally_failed_at(now) => {
                if task.is_refusal_final() {
                    Self::FailedForGood
                } else {
                    Self::PastLifetime
                }
            }
            TaskStatus::Failed => Self::RetryPending {
                attempts_left: task.attempts_left(),
            },
            TaskStatus::Completed => Self::Completed,
            TaskStatus::Skipped(cause) => Self::Skipped(*cause),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::time::Duration;

    use parking_lot::Mutex;

    use super::*;
    use crate::core::baggage::Baggage;
    use crate::core::task::{DEFAULT_MAX_ATTEMPTS, RestoredTask};
    use crate::infra::retrier::RetrierConfig;
    use crate::storage::backend::{ListedPage, ListingStartBound, PutCondition};

    /// Keys of iterations 3 and 1 of `job` under the JSON codec, stated rather than built so a case
    /// does not read the layout back off the builder under test.
    const ITERATION_3_KEY: &str = "jobs/job/state-18446744073709551612.json";
    const ITERATION_1_KEY: &str = "jobs/job/state-18446744073709551614.json";

    /// Cursor the first scripted page hands the second request.
    const SECOND_PAGE_CURSOR: &str = "page-two";

    /// Attempts the reader under test is given, so a case can tell the policy's bound from a
    /// repetition that never ends.
    const MAX_ATTEMPTS: usize = 3;

    /// Iteration 1 of `job` as the JSON codec writes it, reduced to the fields a stored iteration
    /// requires.
    const STORED_ITERATION_JSON: &str = r#"{
        "id": "00000000-0000-0000-0000-000000000001",
        "code": "job",
        "iter_num": 1,
        "status": "completed",
        "tasks": [],
        "updated_by": "00000000-0000-0000-0000-000000000002",
        "started_at": "2026-12-01T00:00:00Z"
    }"#;

    /// Iteration 1 of `job` closed as completed, each field of the iteration holding a value no
    /// other field of its type holds, so a field read from its neighbour is told apart.
    const STORED_CLOSED_ITERATION_JSON: &str = r#"{
        "id": "00000000-0000-0000-0000-000000000001",
        "code": "job",
        "iter_num": 1,
        "status": "completed",
        "tasks": [],
        "updated_by": "00000000-0000-0000-0000-000000000002",
        "started_at": "2026-12-01T00:00:00Z",
        "running_at": "2026-12-01T00:00:05Z",
        "completed_at": "2026-12-01T00:00:09Z"
    }"#;

    /// What a case scripts and what the double records - shared with the case, because the reader
    /// owns the double once it is built.
    #[derive(Default)]
    struct Script {
        listing_answers: Mutex<VecDeque<StorageResult<ListedPage>>>,
        read_answers: Mutex<VecDeque<StorageResult<Vec<u8>>>>,
        requested_cursors: Mutex<Vec<Option<String>>>,
        reads: Mutex<usize>,
    }

    impl Script {
        fn with_listing_answers(listing_answers: Vec<StorageResult<ListedPage>>) -> Arc<Self> {
            Arc::new(Self {
                listing_answers: Mutex::new(listing_answers.into()),
                ..Self::default()
            })
        }

        fn with_read_answers(read_answers: Vec<StorageResult<Vec<u8>>>) -> Arc<Self> {
            Arc::new(Self {
                read_answers: Mutex::new(read_answers.into()),
                ..Self::default()
            })
        }
    }

    /// Backend double answering each listing and each read with the next answer its script holds,
    /// which is where a repetition is observable at all. An answer past the end of the script is a
    /// refusal no repetition clears, so a case cannot pass on a request it did not script.
    struct ScriptedBackend(Arc<Script>);

    impl ScriptedBackend {
        fn refuse_unscripted_call(operation: &str) -> StorageError {
            StorageError::Other(format!("this case did not script {operation}"))
        }
    }

    #[async_trait::async_trait]
    impl Backend for ScriptedBackend {
        fn listing_start_bound(&self) -> ListingStartBound {
            ListingStartBound::Exclusive
        }

        fn list_page_size(&self) -> i32 {
            1
        }

        async fn put_object(
            &self,
            _key: &str,
            _body: Vec<u8>,
            _condition: PutCondition<'_>,
            _cancel_token: &CancellationToken,
        ) -> StorageResult<String> {
            Err(Self::refuse_unscripted_call("put_object"))
        }

        async fn get_object(
            &self,
            _key: &str,
            _expected_version: Option<&str>,
            _cancel_token: &CancellationToken,
        ) -> StorageResult<Vec<u8>> {
            *self.0.reads.lock() += 1;
            self.0
                .read_answers
                .lock()
                .pop_front()
                .unwrap_or_else(|| Err(Self::refuse_unscripted_call("get_object")))
        }

        async fn get_changed_object(
            &self,
            _key: &str,
            _known_version: &str,
            _cancel_token: &CancellationToken,
        ) -> StorageResult<Option<(String, Vec<u8>)>> {
            Err(Self::refuse_unscripted_call("get_changed_object"))
        }

        async fn list_objects(
            &self,
            request: ListingRequest<'_>,
            _cancel_token: &CancellationToken,
        ) -> StorageResult<ListedPage> {
            self.0.requested_cursors.lock().push(request.cursor);
            self.0
                .listing_answers
                .lock()
                .pop_front()
                .unwrap_or_else(|| Err(Self::refuse_unscripted_call("list_objects")))
        }

        async fn delete_objects(&self, _keys: &[String], _cancel_token: &CancellationToken) -> StorageResult<()> {
            Err(Self::refuse_unscripted_call("delete_objects"))
        }
    }

    /// The reader over `script`, repeating without a pause so a case does not wait out the
    /// production delays.
    fn build_reader_over(script: &Arc<Script>) -> JobStateReader {
        JobStateReader::new(
            Box::new(ScriptedBackend(Arc::clone(script))),
            Retrier::new(RetrierConfig {
                max_attempts: MAX_ATTEMPTS,
                rand_delay: Duration::ZERO,
                delays: vec![Duration::ZERO],
            }),
            "jobs".to_string(),
        )
    }

    fn build_page(key: &str, next_cursor: Option<&str>) -> ListedPage {
        ListedPage {
            objects: vec![ListedObject {
                key: key.to_string(),
                version: None,
                last_modified: None,
                size: None,
            }],
            next_cursor: next_cursor.map(str::to_string),
        }
    }

    const fn build_iteration_1() -> IterationListing {
        IterationListing {
            iter_num: 1,
            codec: JobStateCodecKind::Json,
            last_modified: None,
            size: None,
        }
    }

    async fn read_iteration_1(reader: &JobStateReader) -> Result<Option<JobRun>> {
        reader
            .read_iteration(&JobCode::new("job"), &build_iteration_1(), &CancellationToken::new())
            .await
    }

    /// Only the state prefix is shown: the backend holds the store's credentials, so it is left out
    /// whole rather than trusted to hide them.
    #[test]
    fn debug_shows_the_state_prefix_and_leaves_the_store_out() {
        let reader = build_reader_over(&Arc::new(Script::default()));

        assert_eq!(
            format!("{reader:?}"),
            r#"JobStateReader { state_object_keys: StateObjectKeys { path_prefix: "jobs" }, .. }"#
        );
    }

    /// A listing whose token is already cancelled sends no request, and ends as a cancellation
    /// rather than as a refusal of the store.
    ///
    /// Checked by breaking it: reporting `StorageError::Cancelled` as `Error::Other` in
    /// `translate_storage_error` fails the variant.
    #[tokio::test]
    async fn a_listing_with_a_cancelled_token_ends_as_cancelled_without_a_request() {
        let script = Script::with_listing_answers(vec![Ok(build_page(ITERATION_1_KEY, None))]);
        let reader = build_reader_over(&script);
        let cancel_token = CancellationToken::new();
        cancel_token.cancel();

        let error = reader
            .list_jobs(&cancel_token)
            .await
            .expect_err("a cancelled listing must not list");

        assert!(matches!(error, Error::Cancelled), "got: {error:?}");
        assert!(!error.is_retryable());
        assert!(script.requested_cursors.lock().is_empty());
    }

    /// A read the backend abandoned because its token was cancelled ends as a cancellation, whether
    /// the backend or the repetition around it noticed first.
    ///
    /// Checked by the break the case above names.
    #[tokio::test]
    async fn a_read_whose_token_is_cancelled_ends_as_cancelled() {
        let script = Script::with_read_answers(vec![Err(StorageError::Cancelled)]);
        let reader = build_reader_over(&script);
        let cancel_token = CancellationToken::new();
        cancel_token.cancel();

        let error = reader
            .read_iteration(&JobCode::new("job"), &build_iteration_1(), &cancel_token)
            .await
            .expect_err("a cancelled read must not read");

        assert!(matches!(error, Error::Cancelled), "got: {error:?}");
        assert!(!error.is_retryable());
    }

    /// A page the store refused with a status it clears on its own is asked for again, and only
    /// that page: the cursor of the second page is what the repetition carries.
    ///
    /// Checked by breaking it: listing a page without the retrier lets the `503` out as the error
    /// of the whole listing.
    #[tokio::test]
    async fn a_listing_page_refused_with_a_status_that_clears_is_asked_for_again_alone() {
        let script = Script::with_listing_answers(vec![
            Ok(build_page(ITERATION_3_KEY, Some(SECOND_PAGE_CURSOR))),
            Err(StorageError::ServiceUnavailable),
            Ok(build_page(ITERATION_1_KEY, None)),
        ]);
        let reader = build_reader_over(&script);

        let iterations = reader
            .list_iterations(&JobCode::new("job"), &CancellationToken::new())
            .await
            .expect("a refusal the store clears must not end the listing");

        assert_eq!(
            iterations.iter().map(IterationListing::iter_num).collect::<Vec<_>>(),
            vec![3, 1]
        );
        assert_eq!(
            *script.requested_cursors.lock(),
            vec![
                None,
                Some(SECOND_PAGE_CURSOR.to_string()),
                Some(SECOND_PAGE_CURSOR.to_string())
            ]
        );
    }

    /// A read the store refused with a status it clears on its own is repeated.
    ///
    /// Checked by breaking it: reading without the retrier lets the timeout out as the error.
    #[tokio::test]
    async fn a_read_refused_with_a_status_that_clears_is_repeated() {
        let script = Script::with_read_answers(vec![
            Err(StorageError::Timeout),
            Ok(STORED_ITERATION_JSON.as_bytes().to_vec()),
        ]);
        let reader = build_reader_over(&script);

        let run = read_iteration_1(&reader)
            .await
            .expect("a refusal the store clears must not end the read")
            .expect("the scripted iteration is stored");

        assert_eq!(run.iter_num(), 1);
        assert_eq!(*script.reads.lock(), 2);
    }

    /// Each field of the run is the field of the stored iteration it names, not a neighbour of the
    /// same type.
    ///
    /// Checked by breaking it: swapping `running_at` with `completed_at`, or `id` with `updated_by`,
    /// in `JobRun::from_stored_job`.
    #[tokio::test]
    async fn a_read_iteration_reports_each_field_as_stored() {
        let reader = build_reader_over(&Script::with_read_answers(vec![Ok(STORED_CLOSED_ITERATION_JSON
            .as_bytes()
            .to_vec())]));

        let run = read_iteration_1(&reader)
            .await
            .expect("a stored iteration reads")
            .expect("the scripted iteration is stored");

        assert_eq!(run.id(), Uuid::from_u128(1));
        assert_eq!(run.updated_by(), Uuid::from_u128(2));
        assert_eq!(run.code(), &JobCode::new("job"));
        assert_eq!(run.iter_num(), 1);
        assert_eq!(run.status(), &JobStatus::Completed);
        let parse_moment = |moment: &str| moment.parse::<DateTime<Utc>>().expect("an RFC 3339 moment");
        assert_eq!(run.started_at(), parse_moment("2026-12-01T00:00:00Z"));
        assert_eq!(run.running_at(), Some(parse_moment("2026-12-01T00:00:05Z")));
        assert_eq!(run.completed_at(), Some(parse_moment("2026-12-01T00:00:09Z")));
        assert_eq!(run.tasks().count(), 0);
    }

    /// The repetition is bounded by the policy the reader was given, and what it ends with is not
    /// one a caller would repeat again.
    #[tokio::test]
    async fn a_read_the_store_keeps_refusing_ends_once_the_attempts_are_spent() {
        let script =
            Script::with_read_answers((0..=MAX_ATTEMPTS).map(|_| Err(StorageError::ServiceUnavailable)).collect());
        let reader = build_reader_over(&script);

        let error = read_iteration_1(&reader)
            .await
            .expect_err("a store that never clears its refusal must end the read");

        assert!(matches!(error, Error::Other(_)), "got: {error:?}");
        assert!(!error.is_retryable());
        assert_eq!(*script.reads.lock(), MAX_ATTEMPTS);
    }

    /// An object that does not decode is read once: no repetition changes what is stored, so the
    /// readable answer scripted after it is never asked for.
    ///
    /// Checked by breaking it: decoding inside the repeated read, with a decoding failure taken for
    /// one the store clears, reaches the second answer and reads the iteration.
    #[tokio::test]
    async fn a_read_whose_object_does_not_decode_is_not_repeated() {
        let script = Script::with_read_answers(vec![
            Ok(b"not job state".to_vec()),
            Ok(STORED_ITERATION_JSON.as_bytes().to_vec()),
        ]);
        let reader = build_reader_over(&script);

        let error = read_iteration_1(&reader)
            .await
            .expect_err("an object that does not decode must not read as an iteration");

        assert!(matches!(error, Error::Other(_)), "got: {error:?}");
        assert!(!error.is_retryable());
        assert_eq!(*script.reads.lock(), 1);
    }

    /// A refusal no repetition clears is not repeated either.
    ///
    /// Checked by breaking it: taking every refusal for one the store clears reaches the second
    /// answer and reads the iteration.
    #[tokio::test]
    async fn a_read_refused_in_a_way_no_repetition_clears_is_not_repeated() {
        let script = Script::with_read_answers(vec![
            Err(StorageError::Auth("denied".to_string())),
            Ok(STORED_ITERATION_JSON.as_bytes().to_vec()),
        ]);
        let reader = build_reader_over(&script);

        let error = read_iteration_1(&reader)
            .await
            .expect_err("a refusal no repetition clears must end the read");

        assert!(matches!(error, Error::Other(_)), "got: {error:?}");
        assert!(!error.is_retryable());
        assert_eq!(*script.reads.lock(), 1);
    }

    /// A page refused in a way no repetition clears fails the whole listing, whichever page it is:
    /// an empty answer would tell a console that no state is stored, and a partial one would hide
    /// the iterations past the refusal.
    ///
    /// Checked by breaking it: keeping a cancellation an error and answering any other refusal with
    /// what was collected so far returns an empty listing for the first page and `[3]` for the second.
    #[tokio::test]
    async fn a_listing_page_refused_in_a_way_no_repetition_clears_fails_the_listing() {
        fn refuse_first_page() -> Vec<StorageResult<ListedPage>> {
            vec![
                Err(StorageError::Auth("denied".to_string())),
                Ok(build_page(ITERATION_1_KEY, None)),
            ]
        }
        fn refuse_second_page() -> Vec<StorageResult<ListedPage>> {
            vec![
                Ok(build_page(ITERATION_3_KEY, Some(SECOND_PAGE_CURSOR))),
                Err(StorageError::Auth("denied".to_string())),
            ]
        }
        let cases: [(&str, fn() -> Vec<StorageResult<ListedPage>>, Vec<Option<String>>); 2] = [
            ("first page", refuse_first_page, vec![None]),
            (
                "second page",
                refuse_second_page,
                vec![None, Some(SECOND_PAGE_CURSOR.to_string())],
            ),
        ];

        for (refused_page, build_listing_answers, expected_cursors) in cases {
            let jobs_script = Script::with_listing_answers(build_listing_answers());
            let iterations_script = Script::with_listing_answers(build_listing_answers());

            let jobs_error = build_reader_over(&jobs_script)
                .list_jobs(&CancellationToken::new())
                .await
                .expect_err("a refused page must fail the listing of jobs");
            let iterations_error = build_reader_over(&iterations_script)
                .list_iterations(&JobCode::new("job"), &CancellationToken::new())
                .await
                .expect_err("a refused page must fail the listing of iterations");

            for (listing, error, script) in [
                ("list_jobs", jobs_error, &jobs_script),
                ("list_iterations", iterations_error, &iterations_script),
            ] {
                assert!(matches!(error, Error::Other(_)), "{listing}, {refused_page}: {error:?}");
                assert!(!error.is_retryable(), "{listing}, {refused_page}");
                assert_eq!(
                    *script.requested_cursors.lock(),
                    expected_cursors,
                    "{listing}, {refused_page}: the refusal must not be repeated"
                );
            }
        }
    }

    /// A container removed under the reader is a failure, not an iteration cleanup deleted.
    ///
    /// Checked by breaking it: reading `ContainerNotFound` as `NotFound` answers `None`.
    #[cfg(any(feature = "storage-s3", feature = "storage-azure"))]
    #[tokio::test]
    async fn a_read_of_a_removed_container_is_refused_rather_than_gone() {
        let script = Script::with_read_answers(vec![Err(StorageError::ContainerNotFound("removed".to_string()))]);
        let reader = build_reader_over(&script);

        let error = read_iteration_1(&reader)
            .await
            .expect_err("a removed container must not read as a deleted iteration");

        assert!(matches!(error, Error::Other(_)), "got: {error:?}");
        assert_eq!(*script.reads.lock(), 1);
    }

    /// The fields every restored fixture below starts from: a task nobody has run yet, whose
    /// bounds are the ones the tests place their moments against.
    fn build_restored_task_fields() -> RestoredTask {
        RestoredTask {
            id: Uuid::from_u128(2),
            code: TaskCode::new("t"),
            status: TaskStatus::Todo,
            processing_by_worker: None,
            created_by_worker: Uuid::from_u128(1),
            timeout: TimeDelta::seconds(5),
            max_lifetime: TimeDelta::seconds(25),
            started_at: None,
            completed_at: None,
            deadline_at: None,
            lifetime_deadline_at: None,
            attempt: 0,
            max_attempts: DEFAULT_MAX_ATTEMPTS,
            input: Vec::new(),
            output: Vec::new(),
            resolution_reason: String::new(),
            retry: TaskRetry::WhileBudgetLasts,
            tolerance: DependencyTolerance::default(),
            depends_on: Vec::new(),
            definition_baggage: Baggage::new(),
            execution_baggage: Baggage::new(),
        }
    }

    /// The moment the verdicts below are judged around. It lies before the test run, so a verdict
    /// reading the clock instead of the moment it is given finds every deadline below long passed.
    fn build_judged_moment() -> DateTime<Utc> {
        DateTime::from_timestamp(1_767_225_600, 0).expect("a moment within the range of dates")
    }

    /// A task started before `build_judged_moment`, holding the deadline and lifetime deadline given.
    fn build_started_task(deadline_at: DateTime<Utc>, lifetime_deadline_at: DateTime<Utc>) -> Task {
        Task::restore(RestoredTask {
            status: TaskStatus::Started,
            processing_by_worker: Some(Uuid::from_u128(1)),
            started_at: Some(build_judged_moment() - TimeDelta::seconds(30)),
            deadline_at: Some(deadline_at),
            lifetime_deadline_at: Some(lifetime_deadline_at),
            attempt: 1,
            ..build_restored_task_fields()
        })
    }

    /// Fields of a task refused at `refused_at`, having spent `attempt` of a budget of `max_attempts`, whose
    /// maximum lifetime ends at `lifetime_deadline_at`.
    fn build_refused_task_fields(
        attempt: u32,
        max_attempts: u32,
        retry: TaskRetry,
        refused_at: DateTime<Utc>,
        lifetime_deadline_at: DateTime<Utc>,
    ) -> RestoredTask {
        RestoredTask {
            status: TaskStatus::Failed,
            processing_by_worker: Some(Uuid::from_u128(1)),
            started_at: Some(refused_at - TimeDelta::seconds(1)),
            completed_at: Some(refused_at),
            deadline_at: Some(refused_at + TimeDelta::seconds(4)),
            lifetime_deadline_at: Some(lifetime_deadline_at),
            attempt,
            max_attempts,
            resolution_reason: "refused".to_string(),
            retry,
            ..build_restored_task_fields()
        }
    }

    /// The task `build_refused_task_fields` describes.
    fn build_refused_task(
        attempt: u32,
        max_attempts: u32,
        retry: TaskRetry,
        refused_at: DateTime<Utc>,
        lifetime_deadline_at: DateTime<Utc>,
    ) -> Task {
        Task::restore(build_refused_task_fields(
            attempt,
            max_attempts,
            retry,
            refused_at,
            lifetime_deadline_at,
        ))
    }

    /// `task` judged at `now` with no other task of its run in sight.
    fn judge_task_alone(task: &Task, now: DateTime<Utc>) -> TaskCondition {
        TaskCondition::from_task(task, |_| None, now)
    }

    /// A run of the iteration holding `tasks`, as `read_iteration` builds one.
    fn build_job_run(tasks: Vec<Task>) -> JobRun {
        JobRun {
            id: Uuid::from_u128(10),
            code: JobCode::new("job"),
            iter_num: 1,
            status: JobStatus::Running,
            started_at: build_judged_moment(),
            running_at: None,
            completed_at: None,
            updated_by: Uuid::from_u128(1),
            tasks_by_id: tasks.into_iter().map(|task| (*task.id(), TaskRun { task })).collect(),
        }
    }

    /// A task blocked on the tasks `depends_on` names, declaring no tolerance.
    fn build_blocked_task(id: Uuid, depends_on: Vec<Uuid>) -> Task {
        Task::restore(RestoredTask {
            id,
            status: TaskStatus::Blocked,
            depends_on,
            ..build_restored_task_fields()
        })
    }

    /// The task of `job_run` with `task_id`, judged within that run at `now`.
    fn judge_task_in_run(job_run: &JobRun, task_id: Uuid, now: DateTime<Utc>) -> TaskCondition {
        job_run.condition(task_id, now).expect("the run holds the task")
    }

    #[test]
    fn condition_of_a_started_task_before_its_deadline_is_running() {
        let deadline = build_judged_moment();
        let task = build_started_task(deadline, deadline + TimeDelta::seconds(20));

        assert_eq!(
            judge_task_alone(&task, deadline - TimeDelta::milliseconds(1)),
            TaskCondition::Running
        );
    }

    /// The deadline names the last instant the worker holding the task owns it, the same boundary
    /// a takeover is judged by.
    #[test]
    fn condition_at_exactly_the_deadline_is_running() {
        let deadline = build_judged_moment();
        let task = build_started_task(deadline, deadline + TimeDelta::seconds(20));

        assert_eq!(judge_task_alone(&task, deadline), TaskCondition::Running);
    }

    #[test]
    fn condition_after_the_deadline_is_deadline_expired() {
        let deadline = build_judged_moment();
        let task = build_started_task(deadline, deadline + TimeDelta::seconds(20));

        assert_eq!(
            judge_task_alone(&task, deadline + TimeDelta::milliseconds(1)),
            TaskCondition::DeadlineExpired
        );
    }

    /// Past the lifetime the deadline has passed as well, and the lifetime is what answers: it is
    /// the absolute bound, so the task is to be failed rather than taken over.
    #[test]
    fn condition_past_the_lifetime_deadline_is_past_lifetime() {
        let lifetime_deadline = build_judged_moment();
        let task = build_started_task(lifetime_deadline - TimeDelta::seconds(5), lifetime_deadline);
        let moment = lifetime_deadline + TimeDelta::milliseconds(1);
        assert!(
            task.deadline_at().is_some_and(|deadline| moment > deadline),
            "the fixture must be past its deadline too"
        );

        assert_eq!(judge_task_alone(&task, moment), TaskCondition::PastLifetime);
    }

    /// The lifetime deadline, like the deadline, still belongs to the task at the instant it names.
    #[test]
    fn condition_at_exactly_the_lifetime_deadline_is_deadline_expired() {
        let lifetime_deadline = build_judged_moment();
        let task = build_started_task(lifetime_deadline - TimeDelta::seconds(5), lifetime_deadline);

        assert_eq!(
            judge_task_alone(&task, lifetime_deadline),
            TaskCondition::DeadlineExpired
        );
    }

    #[test]
    fn failed_task_with_attempts_left_is_retry_pending() {
        let task = build_refused_task(
            2,
            5,
            TaskRetry::WhileBudgetLasts,
            build_judged_moment() - TimeDelta::seconds(10),
            build_judged_moment() + TimeDelta::seconds(20),
        );

        assert_eq!(
            judge_task_alone(&task, build_judged_moment()),
            TaskCondition::RetryPending { attempts_left: 3 }
        );
    }

    /// The pause holds the next start back, not whether there is one.
    #[test]
    fn failed_task_within_its_retry_pause_is_retry_pending() {
        let task = build_refused_task(
            2,
            5,
            TaskRetry::WhileBudgetLasts,
            build_judged_moment(),
            build_judged_moment() + TimeDelta::seconds(20),
        );
        assert!(
            matches!(
                task.check_availability_at(build_judged_moment()),
                TaskAvailability::AwaitingRetry { .. }
            ),
            "the fixture must be within its retry pause"
        );

        assert_eq!(
            judge_task_alone(&task, build_judged_moment()),
            TaskCondition::RetryPending { attempts_left: 3 }
        );
    }

    #[test]
    fn failed_task_one_attempt_below_its_budget_is_retry_pending_with_one_attempt_left() {
        let task = build_refused_task(
            4,
            5,
            TaskRetry::WhileBudgetLasts,
            build_judged_moment() - TimeDelta::seconds(10),
            build_judged_moment() + TimeDelta::seconds(20),
        );

        assert_eq!(
            judge_task_alone(&task, build_judged_moment()),
            TaskCondition::RetryPending { attempts_left: 1 }
        );
    }

    #[test]
    fn failed_task_at_its_budget_is_failed_for_good() {
        let task = build_refused_task(
            5,
            5,
            TaskRetry::WhileBudgetLasts,
            build_judged_moment() - TimeDelta::seconds(10),
            build_judged_moment() + TimeDelta::seconds(20),
        );

        assert_eq!(
            judge_task_alone(&task, build_judged_moment()),
            TaskCondition::FailedForGood
        );
    }

    /// A state no legal sequence reaches - a start never runs past the budget - but one a stored
    /// object can still hold; it must read as spent rather than wrap around.
    #[test]
    fn failed_task_beyond_its_budget_is_failed_for_good() {
        let task = build_refused_task(
            6,
            5,
            TaskRetry::WhileBudgetLasts,
            build_judged_moment() - TimeDelta::seconds(10),
            build_judged_moment() + TimeDelta::seconds(20),
        );

        assert_eq!(
            judge_task_alone(&task, build_judged_moment()),
            TaskCondition::FailedForGood
        );
    }

    #[test]
    fn failed_task_whose_retry_is_never_is_failed_for_good() {
        let task = build_refused_task(
            1,
            5,
            TaskRetry::Never,
            build_judged_moment() - TimeDelta::seconds(10),
            build_judged_moment() + TimeDelta::seconds(20),
        );

        assert_eq!(
            judge_task_alone(&task, build_judged_moment()),
            TaskCondition::FailedForGood
        );
    }

    /// A refusal with retries to spare that is judged just before its lifetime deadline is still
    /// coming back.
    #[test]
    fn failed_task_with_attempts_left_just_before_its_lifetime_deadline_is_retry_pending() {
        let lifetime_deadline = build_judged_moment();
        let task = build_refused_task(
            2,
            5,
            TaskRetry::WhileBudgetLasts,
            lifetime_deadline - TimeDelta::seconds(10),
            lifetime_deadline,
        );

        assert_eq!(
            judge_task_alone(&task, lifetime_deadline - TimeDelta::milliseconds(1)),
            TaskCondition::RetryPending { attempts_left: 3 }
        );
    }

    /// The lifetime deadline still belongs to a refused task at the instant it names, as it does to
    /// a started one: the task may be started again then.
    #[test]
    fn failed_task_with_attempts_left_at_exactly_its_lifetime_deadline_is_retry_pending() {
        let lifetime_deadline = build_judged_moment();
        let task = build_refused_task(
            2,
            5,
            TaskRetry::WhileBudgetLasts,
            lifetime_deadline - TimeDelta::seconds(10),
            lifetime_deadline,
        );

        assert_eq!(
            judge_task_alone(&task, lifetime_deadline),
            TaskCondition::RetryPending { attempts_left: 3 }
        );
    }

    /// A refusal with retries to spare is ended by the lifetime alone, so the lifetime is the
    /// reason reported.
    #[test]
    fn failed_task_with_attempts_left_just_past_its_lifetime_deadline_is_past_lifetime() {
        let lifetime_deadline = build_judged_moment();
        let task = build_refused_task(
            2,
            5,
            TaskRetry::WhileBudgetLasts,
            lifetime_deadline - TimeDelta::seconds(10),
            lifetime_deadline,
        );

        assert_eq!(
            judge_task_alone(&task, lifetime_deadline + TimeDelta::milliseconds(1)),
            TaskCondition::PastLifetime
        );
    }

    /// A refusal that ended the task is the reason it ended, and stays the reason once the lifetime
    /// runs out afterwards - otherwise every refusal of a closed iteration would read as a lifetime
    /// overrun to whoever looks at it later.
    #[test]
    fn a_final_refusal_stays_failed_for_good_past_the_lifetime() {
        for (attempt, retry) in [(5, TaskRetry::WhileBudgetLasts), (1, TaskRetry::Never)] {
            let task = build_refused_task(
                attempt,
                5,
                retry,
                build_judged_moment() - TimeDelta::seconds(10),
                build_judged_moment() + TimeDelta::seconds(20),
            );
            let moment = build_judged_moment() + TimeDelta::seconds(21);
            assert!(
                task.lifetime_deadline_at().is_some_and(|deadline| moment > deadline),
                "the fixture must be past its lifetime"
            );

            assert_eq!(
                judge_task_alone(&task, moment),
                TaskCondition::FailedForGood,
                "attempt {attempt}/5, retry {retry:?}"
            );
        }
    }

    #[test]
    fn skipped_task_reports_its_cause() {
        for cause in [
            SkipCause::ExecutorDecision,
            SkipCause::FailedDependency,
            SkipCause::SkippedDependency,
        ] {
            let task = Task::restore(RestoredTask {
                status: TaskStatus::Skipped(cause),
                ..build_restored_task_fields()
            });

            assert_eq!(
                judge_task_alone(&task, build_judged_moment()),
                TaskCondition::Skipped(cause)
            );
        }
    }

    #[test]
    fn a_task_not_started_yet_is_waiting() {
        for status in [TaskStatus::Todo, TaskStatus::Blocked] {
            let task = Task::restore(RestoredTask {
                status: status.clone(),
                ..build_restored_task_fields()
            });

            assert_eq!(
                judge_task_alone(&task, build_judged_moment()),
                TaskCondition::Waiting,
                "{status}"
            );
        }
    }

    #[test]
    fn completed_task_is_completed() {
        let task = Task::restore(RestoredTask {
            status: TaskStatus::Completed,
            completed_at: Some(build_judged_moment() - TimeDelta::seconds(1)),
            ..build_restored_task_fields()
        });

        assert_eq!(judge_task_alone(&task, build_judged_moment()), TaskCondition::Completed);
    }

    /// A dependency that ran out of its lifetime with attempts to spare will never complete, so the
    /// task blocked on it reads as the next worker pass skips it, not as waiting.
    ///
    /// Checked by breaking it: answering `Blocked` with `Waiting` fails the variant.
    #[test]
    fn a_task_blocked_on_a_dependency_past_its_lifetime_is_unreachable() {
        let lifetime_deadline = build_judged_moment();
        let dependency = Task::restore(RestoredTask {
            id: Uuid::from_u128(3),
            ..build_refused_task_fields(
                2,
                5,
                TaskRetry::WhileBudgetLasts,
                lifetime_deadline - TimeDelta::seconds(10),
                lifetime_deadline,
            )
        });
        let blocked = build_blocked_task(Uuid::from_u128(4), vec![Uuid::from_u128(3)]);
        let job_run = build_job_run(vec![dependency, blocked]);

        assert_eq!(
            judge_task_in_run(
                &job_run,
                Uuid::from_u128(4),
                lifetime_deadline + TimeDelta::milliseconds(1)
            ),
            TaskCondition::Unreachable(SkipCause::FailedDependency)
        );
    }

    /// A dependency its executor decided to skip puts the task out by a decision, so the cause
    /// handed down is a skipped dependency, not a failure.
    ///
    /// Checked by breaking it: answering every unreachable task with `FailedDependency`.
    #[test]
    fn a_task_blocked_on_a_dependency_its_executor_skipped_is_unreachable_through_the_skip() {
        let dependency = Task::restore(RestoredTask {
            id: Uuid::from_u128(3),
            status: TaskStatus::Skipped(SkipCause::ExecutorDecision),
            ..build_restored_task_fields()
        });
        let blocked = build_blocked_task(Uuid::from_u128(4), vec![Uuid::from_u128(3)]);
        let job_run = build_job_run(vec![dependency, blocked]);

        assert_eq!(
            judge_task_in_run(&job_run, Uuid::from_u128(4), build_judged_moment()),
            TaskCondition::Unreachable(SkipCause::SkippedDependency)
        );
    }

    /// Of a dependency skipped by its executor and one that failed for good, the failure is the
    /// cause, as it is the one the cascade hands down whatever the order of `depends_on`.
    ///
    /// Checked by breaking it: taking the first skipping dependency answers `SkippedDependency`.
    #[test]
    fn a_task_blocked_on_a_skip_and_a_failure_is_unreachable_through_the_failure() {
        let skipped = Task::restore(RestoredTask {
            id: Uuid::from_u128(3),
            status: TaskStatus::Skipped(SkipCause::ExecutorDecision),
            ..build_restored_task_fields()
        });
        let failed = Task::restore(RestoredTask {
            id: Uuid::from_u128(5),
            ..build_refused_task_fields(
                1,
                5,
                TaskRetry::Never,
                build_judged_moment() - TimeDelta::seconds(10),
                build_judged_moment() + TimeDelta::seconds(20),
            )
        });
        let blocked = build_blocked_task(Uuid::from_u128(4), vec![Uuid::from_u128(3), Uuid::from_u128(5)]);
        let job_run = build_job_run(vec![skipped, failed, blocked]);

        assert_eq!(
            judge_task_in_run(&job_run, Uuid::from_u128(4), build_judged_moment()),
            TaskCondition::Unreachable(SkipCause::FailedDependency)
        );
    }

    /// A dependency that is coming back holds the task back rather than putting it out.
    #[test]
    fn a_task_blocked_on_a_dependency_with_retries_to_spare_is_waiting() {
        let dependency = Task::restore(RestoredTask {
            id: Uuid::from_u128(3),
            ..build_refused_task_fields(
                2,
                5,
                TaskRetry::WhileBudgetLasts,
                build_judged_moment() - TimeDelta::seconds(10),
                build_judged_moment() + TimeDelta::seconds(20),
            )
        });
        let blocked = build_blocked_task(Uuid::from_u128(4), vec![Uuid::from_u128(3)]);
        let job_run = build_job_run(vec![dependency, blocked]);

        assert_eq!(
            judge_task_in_run(&job_run, Uuid::from_u128(4), build_judged_moment()),
            TaskCondition::Waiting
        );
    }

    /// A task of another run is not judged among the tasks of this one, where its dependencies are
    /// not found.
    ///
    /// Checked by breaking it: answering an id the run does not hold with `Waiting` answers `Some`.
    #[test]
    fn condition_of_a_task_the_run_does_not_hold_is_none() {
        let job_run = build_job_run(vec![build_blocked_task(Uuid::from_u128(4), vec![Uuid::from_u128(3)])]);

        assert_eq!(job_run.condition(Uuid::from_u128(9), build_judged_moment()), None);
    }

    /// A key both baggages hold reads as the execution's value; the others are kept from both.
    #[test]
    fn baggage_reads_the_execution_value_over_the_definition_value() {
        let mut definition_baggage = Baggage::new();
        definition_baggage.insert("stage", "defined").expect("fits");
        definition_baggage.insert("partition", "p").expect("fits");
        let mut execution_baggage = Baggage::new();
        execution_baggage.insert("stage", "loaded").expect("fits");
        let task_run = TaskRun {
            task: Task::restore(RestoredTask {
                definition_baggage,
                execution_baggage,
                ..build_restored_task_fields()
            }),
        };

        assert_eq!(
            task_run.baggage(),
            BTreeMap::from([
                ("partition".to_string(), "p".to_string()),
                ("stage".to_string(), "loaded".to_string()),
            ])
        );
    }

    /// A length no duration holds is refused as an object that does not decode, rather than
    /// panicking in the caller's process.
    ///
    /// Checked by breaking it: dropping the check panics in `into_task`.
    #[tokio::test]
    async fn a_read_of_a_task_whose_length_no_duration_holds_is_refused() {
        for field in ["timeout_ms", "max_lifetime_ms"] {
            let mut lengths = BTreeMap::from([("timeout_ms", "5000"), ("max_lifetime_ms", "25000")]);
            lengths.insert(field, "-9223372036854775808");
            let state_json = format!(
                r#"{{
                    "id": "00000000-0000-0000-0000-000000000001",
                    "code": "job",
                    "iter_num": 1,
                    "status": "running",
                    "tasks": [{{
                        "id": "00000000-0000-0000-0000-000000000002",
                        "code": "t",
                        "status": "todo",
                        "created_by_worker": "00000000-0000-0000-0000-000000000003",
                        "timeout_ms": {},
                        "max_lifetime_ms": {},
                        "attempt": 0,
                        "max_attempts": 5
                    }}],
                    "updated_by": "00000000-0000-0000-0000-000000000003",
                    "started_at": "2026-12-01T00:00:00Z"
                }}"#,
                lengths["timeout_ms"], lengths["max_lifetime_ms"]
            );
            let reader = build_reader_over(&Script::with_read_answers(vec![Ok(state_json.into_bytes())]));

            let error = read_iteration_1(&reader)
                .await
                .expect_err("a length no duration holds must not read as an iteration");

            assert!(matches!(error, Error::Other(_)), "{field}: {error:?}");
        }
    }
}
