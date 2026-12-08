#[cfg(feature = "storage-azure")]
pub(crate) mod azure;
#[cfg(feature = "storage-azure")]
pub(crate) mod azure_error;
#[cfg(feature = "storage-azure")]
pub(crate) mod azure_signing;
pub(crate) mod backend;
pub(crate) mod cached;
#[cfg(feature = "storage-gcs")]
pub(crate) mod gcs;
#[cfg(feature = "storage-gcs")]
pub(crate) mod gcs_client;
#[cfg(feature = "storage-gcs")]
pub(crate) mod gcs_error;
pub(crate) mod http_error;
pub(crate) mod in_memory;
pub(crate) mod object_storage;
pub(crate) mod paths;
pub(crate) mod reader;
#[cfg(feature = "storage-s3")]
pub(crate) mod s3;
#[cfg(feature = "storage-s3")]
pub(crate) mod s3_error;
pub(crate) mod state;
pub(crate) mod state_codec;

use async_trait::async_trait;
use thiserror::Error as ThisError;
use tokio_util::sync::CancellationToken;

use crate::core::error::Error;
use crate::core::job::{Job, JobCode, JobDefinition};
use crate::infra::retrier::{RetryError, RetryStep};

// StorageError - storage-specific errors
#[derive(ThisError, Debug, Clone)]
pub(crate) enum StorageError {
    #[error("job not found: {0}")]
    NotFound(String),

    /// The bucket or container itself is missing, where the provider tells it from a missing
    /// object: the state is not gone, the store holding it is.
    ///
    /// Google Cloud Storage answers a missing bucket and a missing object alike, so `GcsBackend`
    /// never returns it.
    #[cfg(any(feature = "storage-s3", feature = "storage-azure"))]
    #[error("container not found: {0}")]
    ContainerNotFound(String),

    #[error("concurrent modification detected: {0}")]
    ConcurrentModification(String),

    #[error("serialization error: {0}")]
    Serialization(String),

    #[error("storage backend error: {0}")]
    Backend(String),

    #[error("timeout")]
    Timeout,

    #[error("operation cancelled")]
    Cancelled,

    #[error("rate limited")]
    RateLimited,

    #[error("service unavailable")]
    ServiceUnavailable,

    #[error("auth error: {0}")]
    Auth(String),

    #[error("retry attempts spent: {0}")]
    AttemptsSpent(#[source] Box<Self>),

    #[error("{0}")]
    Other(String),
}

impl StorageError {
    pub const fn is_retryable(&self) -> bool {
        matches!(self, Self::Timeout | Self::RateLimited | Self::ServiceUnavailable)
    }

    pub const fn is_conflict(&self) -> bool {
        matches!(self, Self::ConcurrentModification(_))
    }

    /// This failure as a retry loop reads it: another attempt while repeating can clear it, and the
    /// caller's own error when it cannot.
    pub(crate) const fn into_retry_step<T>(self) -> StorageResult<RetryStep<T, Self>> {
        if self.is_retryable() {
            Ok(RetryStep::Retry(self))
        } else {
            Err(self)
        }
    }
}

impl RetryError for StorageError {
    fn from_cancellation() -> Self {
        Self::Cancelled
    }

    fn from_spent_attempts(last_cause: Self) -> Self {
        Self::AttemptsSpent(Box::new(last_cause))
    }
}

pub(crate) type StorageResult<T> = Result<T, StorageError>;

// JobMeta - lightweight job metadata without full job state
#[derive(Debug, Clone)]
pub(crate) struct JobMeta {
    pub code: JobCode,
    pub iter_num: u64,
    pub version: String,
}

/// Storage backend trait for persisting job state.
///
/// What a save keeps and how a load rebuilds it belongs to [`state`] and is the same for every
/// implementation; a backend owns its codec and its object keys, not the set of persisted fields.
// TODO(low): opening this trait to consumers means opening `Job` with it - think about how.
// TODO(med): deal with the retries. Some methods are retriable, others are not - it's not obvious.
#[async_trait]
pub(crate) trait Storage: Send + Sync {
    /// Get latest job by code
    ///
    /// Does retry internally.
    async fn get_job(&self, job_code: &JobCode, cancel_token: &CancellationToken) -> StorageResult<Job>;

    /// Get job by specific metadata
    ///
    /// /// Does **not** retry internally: the caller owns the retry policy.
    async fn get_job_by_meta(&self, job_meta: &JobMeta, cancel_token: &CancellationToken) -> StorageResult<Job>;

    /// Find job metadata without loading full job
    ///
    /// Does **not** retry internally: the caller owns the retry policy.
    async fn find_job_meta(&self, job_code: &JobCode, cancel_token: &CancellationToken) -> StorageResult<JobMeta>;

    /// Reads the iteration `job_meta` names, but only if it moved past the version `job_meta`
    /// carries. `None` means the stored object still carries that version.
    ///
    /// Answers about that one iteration and no other: a backend never returns a later iteration
    /// here, because the caller uses this to check a state it already holds, not to discover a new
    /// one - that is [`Storage::find_job_meta`]'s job.
    ///
    /// Does **not** retry internally.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::NotFound`] if the named iteration is not stored - it was never
    /// written, or cleanup has since deleted it. A backend keeping only a job's current iteration
    /// answers so for every earlier one as well, so the caller must not read `NotFound` as "the job
    /// has moved to a later iteration": a backend keeping its history answers about the named
    /// iteration itself, whatever the job has moved on to.
    async fn get_changed_job(&self, job_meta: &JobMeta, cancel_token: &CancellationToken)
    -> StorageResult<Option<Job>>;

    /// Save job with optimistic locking. Updates job.version on success. Returns `ConcurrentModification` if version mismatch.
    ///
    /// Does retry internally.
    async fn save_job(&self, job: &mut Job, cancel_token: &CancellationToken) -> StorageResult<()>;

    /// List the persisted iteration numbers of `job_code` that are not newer than
    /// `retention_boundary`.
    ///
    /// An empty result means there is nothing to delete. Persisted objects the backend cannot
    /// attribute to an iteration - an unparsable name, or the extension of a different state
    /// codec - are skipped rather than reported, so iterations written under another codec are
    /// never listed and therefore never cleaned up.
    ///
    /// Does **not** retry internally.
    ///
    /// Unlike [`Storage::get_job`] and [`Storage::save_job`], this does **not** retry internally:
    /// the caller owns the retry policy, because cleanup must stay strictly bounded and must not
    /// hold up the work that triggered it.
    ///
    /// The caller guarantees `retention_boundary` is strictly below the job's current iteration
    /// number; the backend does not re-derive it.
    async fn list_job_outdated_iterations(
        &self,
        job_code: &JobCode,
        retention_boundary: u64,
        cancel_token: &CancellationToken,
    ) -> StorageResult<Vec<u64>>;

    /// Delete the given iterations of `job_code`.
    ///
    /// Does **not** retry internally.
    ///
    /// Idempotent: an iteration that is already gone is not an error, and an empty `iter_nums` is
    /// a no-op. Does **not** retry internally, for the same reason as
    /// [`Storage::list_job_outdated_iterations`].
    async fn delete_job_iterations(
        &self,
        job_code: &JobCode,
        iter_nums: &[u64],
        cancel_token: &CancellationToken,
    ) -> StorageResult<()>;
}

/// Provides job definitions for storage enrichment.
pub trait JobDefinitionRegistry: Send + Sync {
    /// Looks up the definition registered for `code`.
    ///
    /// Storage backends call this while deserializing persisted state, to recover the
    /// iteration/task limits that are not themselves stored in the job object. Returns an error
    /// if no definition was registered for `code`.
    fn get_job(&self, code: &JobCode) -> Result<JobDefinition, Error>;
}
