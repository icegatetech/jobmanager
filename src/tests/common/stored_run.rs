//! What a case builds to run a job on a pool and read what the pool stored back through the reader
//! of the stored state.

use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use super::manager_env::ManagerEnv;
use super::provider_harness::{ProviderHarness, ProviderStorageRequest};
use super::{UnusedJobRegistry, build_poll_schedule_config};
use crate::core::error::Error;
use crate::core::job::{JobCode, JobDefinition, JobDefinitionId, TaskLimits};
use crate::core::registry::JobRegistry;
use crate::core::task::TaskDefinition;
use crate::execution::executor::TaskExecutor;
use crate::execution::jobs_manager::JobsManagerConfig;
use crate::infra::metrics::{MetricsSink, NoopMetrics};
use crate::storage::JobDefinitionRegistry;
use crate::storage::reader::{JobRun, JobStateReader};
use crate::storage::state_codec::JobStateCodecKind;

/// Both codecs a state object can be written with.
pub const CODECS: [JobStateCodecKind; 2] = [JobStateCodecKind::Json, JobStateCodecKind::Cbor];

/// Prefix the state of one codec is kept under, so the two runs of a case never meet.
pub fn build_state_prefix(scenario: &str, codec: JobStateCodecKind) -> String {
    format!("{scenario}-{}", format!("{codec:?}").to_lowercase())
}

/// The reader under test over `state_prefix`, its requests reported to `metrics`.
///
/// Configured with JSON whatever the state was written with: the reader decodes each object by the
/// codec its key names, so a case run under CBOR is also the case where the configuration's codec
/// would be the wrong one. Its registry refuses every lookup, because a reader has no job
/// definitions to look up.
pub async fn build_reader(
    harness: &dyn ProviderHarness,
    state_prefix: &str,
    metrics: Arc<dyn MetricsSink>,
) -> Result<JobStateReader, Box<dyn std::error::Error>> {
    harness
        .build_reader(&ProviderStorageRequest::new(
            state_prefix,
            JobStateCodecKind::Json,
            Arc::new(UnusedJobRegistry),
            metrics,
        ))
        .await
}

/// One iteration of a job whose tasks are `task_defs`, each run by `executor`.
pub fn build_job_definition(
    job_code: &JobCode,
    task_defs: Vec<TaskDefinition>,
    executor: &Arc<dyn TaskExecutor>,
) -> Result<JobDefinition, Error> {
    JobDefinition::new(
        JobDefinitionId::new(),
        job_code.clone(),
        task_defs.into_iter().map(|task_def| (task_def, Arc::clone(executor))).collect(),
        Vec::new(),
        Vec::new(),
        TaskLimits::default(),
    )?
    .with_max_iterations(1)
}

/// One worker running `job_def` over the store under `state_prefix`, reporting to `metrics`.
///
/// One worker is what makes a state a case stops at the one its own executor left: a second would
/// take over a task held past its deadline, or start a retry the case stops short of.
pub async fn start_pool(
    harness: &dyn ProviderHarness,
    state_prefix: &str,
    codec: JobStateCodecKind,
    job_def: JobDefinition,
    metrics: Arc<dyn MetricsSink>,
) -> Result<ManagerEnv, Box<dyn std::error::Error>> {
    let job_registry = Arc::new(JobRegistry::new(vec![job_def.clone()])?);
    let storage = harness
        .build_storage(&ProviderStorageRequest::new(
            state_prefix,
            codec,
            Arc::clone(&job_registry) as Arc<dyn JobDefinitionRegistry>,
            Arc::new(NoopMetrics),
        ))
        .await?;

    ManagerEnv::with_metrics(
        storage,
        JobsManagerConfig {
            worker_count: 1,
            scheduler_config: build_poll_schedule_config(Duration::from_millis(20), Duration::ZERO),
            ..Default::default()
        },
        job_registry,
        vec![job_def],
        metrics,
    )
}

/// The newest iteration of `job_code`, read whole: the one listing and the one read a console makes
/// for a run page.
pub async fn read_newest_iteration(
    reader: &JobStateReader,
    job_code: &JobCode,
) -> Result<JobRun, Box<dyn std::error::Error>> {
    let cancel_token = CancellationToken::new();
    let iterations = reader.list_iterations(job_code, &cancel_token).await?;
    let newest = iterations
        .first()
        .ok_or_else(|| format!("no iteration of {job_code} is listed"))?;

    Ok(reader
        .read_iteration(job_code, newest, &cancel_token)
        .await?
        .ok_or_else(|| format!("the listed iteration {} of {job_code} is not stored", newest.iter_num()))?)
}
