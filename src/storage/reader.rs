//! Read-only access to the job state workers keep in object storage.
//!
//! [`JobStateReader`] sits beside [`ObjectStorage`](super::object_storage::ObjectStorage) over the
//! same [`Backend`], and lists and reads what workers wrote. What it hands out are snapshots of the
//! stored representation, and every verdict on them is a rule `core` owns: a [`TaskRun`] is a task
//! rebuilt the way a worker rebuilds it.

use std::collections::BTreeMap;
use std::sync::Arc;

use chrono::{DateTime, TimeDelta, Utc};
use tokio_util::sync::CancellationToken;
use tracing::debug;
use uuid::Uuid;

use crate::core::baggage::Baggage;
use crate::core::error::{Error, Result};
use crate::core::job::{JobCode, JobStatus};
use crate::core::task::{DependencyTolerance, Task, TaskCode, TaskCondition, TaskRetry, TaskStatus};
use crate::infra::metrics::{MetricsSink, NoopMetrics};
use crate::infra::retrier::{Retrier, RetryStep};
#[cfg(feature = "storage-azure")]
use crate::storage::azure::{AzureBackend, AzureConfig};
use crate::storage::backend::{Backend, ListedObject, ListingRequest};
#[cfg(feature = "storage-gcs")]
use crate::storage::gcs::{GcsBackend, GcsConfig};
use crate::storage::paths::{StateObjectKeys, StateObjectName};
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
/// - **It never writes.** Every call is a listing or a read: no write, no delete, and no lease on a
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
            |name, object| {
                let iteration = IterationListing::from_listed_object(&name, object);
                match iterations_by_job.get_mut(name.job_code()) {
                    Some(iterations) => iterations.push(iteration),
                    None => {
                        iterations_by_job.insert(name.job_code().to_string(), vec![iteration]);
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
            |name, object| {
                if name.job_code() == code.as_str() {
                    iterations.push(IterationListing::from_listed_object(&name, object));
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
        mut visit_state_object: impl FnMut(StateObjectName<'_>, &ListedObject) + Send,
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
                    Some(name) => visit_state_object(name, object),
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
    const fn from_listed_object(name: &StateObjectName<'_>, object: &ListedObject) -> Self {
        Self {
            iter_num: name.iter_num(),
            codec: name.codec(),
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
    tasks: Vec<TaskRun>,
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
            tasks: tasks.into_iter().map(|task| TaskRun { task }).collect(),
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

    /// Tasks of the iteration, in the order the state object holds them - which is no order a
    /// caller can rely on.
    pub const fn tasks(&self) -> &[TaskRun] {
        self.tasks.as_slice()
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
    /// [`TaskRun::condition`].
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

    /// Trace id of the task's latest execution: the W3C trace id the worker that started it
    /// recorded, returned as the state object holds it. It is stored by the same write that marked
    /// the task started, so a task whose worker died while its executor ran still names the trace
    /// that execution ran in.
    ///
    /// A worker records one only when it is built with the `trace-otel` feature and the INFO-level
    /// `execute_task` span of the `jobmanager` target, which the execution runs in, reaches an
    /// OpenTelemetry layer. `None` before the first start, and wherever nothing was recorded or
    /// kept - none of which anything reports:
    ///
    /// - no `tracing-opentelemetry` layer is installed, or the subscriber's filter disables that
    ///   span;
    /// - the layer comes from a `tracing-opentelemetry` release line other than the one this crate's
    ///   `Cargo.toml` depends on, which also fixes the `opentelemetry` line the tracer comes from:
    ///   the trace is read through that release's own types, and a layer of another release does
    ///   not carry them;
    /// - a worker that predates the trace id has written the state since.
    ///
    /// The id is recorded whatever the sampler decided, so it may name a trace that was never
    /// exported.
    pub fn execution_trace_id(&self) -> Option<&str> {
        self.task.execution_trace_id()
    }

    /// The task's baggage: what its execution set over what its definition carried, a key both
    /// hold reading as the execution's value.
    ///
    /// The crate stores the entries and never reads them. The returned map is a view for reading,
    /// not one a definition could have been given: together the two may pass the total limit.
    pub fn baggage(&self) -> Baggage {
        let mut baggage = self.task.definition_baggage().clone();
        baggage.overlay(self.task.execution_baggage());
        baggage
    }

    /// What the task's state means at `now`, by the rules the workers act on. The moment is the
    /// caller's: no clock is read, so the tasks of one run judged at one moment agree.
    pub fn condition(&self, now: DateTime<Utc>) -> TaskCondition {
        self.task.condition(now)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::time::Duration;

    use parking_lot::Mutex;

    use super::*;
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

    fn refuse_unscripted_call(operation: &str) -> StorageError {
        StorageError::Other(format!("this case did not script {operation}"))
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
            Err(refuse_unscripted_call("put_object"))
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
                .unwrap_or_else(|| Err(refuse_unscripted_call("get_object")))
        }

        async fn get_changed_object(
            &self,
            _key: &str,
            _known_version: &str,
            _cancel_token: &CancellationToken,
        ) -> StorageResult<Option<(String, Vec<u8>)>> {
            Err(refuse_unscripted_call("get_changed_object"))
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
                .unwrap_or_else(|| Err(refuse_unscripted_call("list_objects")))
        }

        async fn delete_objects(&self, _keys: &[String], _cancel_token: &CancellationToken) -> StorageResult<()> {
            Err(refuse_unscripted_call("delete_objects"))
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
}
