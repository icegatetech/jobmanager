use std::{
    sync::{
        Arc,
        atomic::{AtomicI64, AtomicU64, Ordering},
    },
    time::Duration,
};

use chrono::{Duration as ChronoDuration, Utc};
use tokio_util::sync::CancellationToken;

use super::common::manager_env::ManagerEnv;
use super::common::provider_harness::{ProviderHarness, ProviderStorageRequest};
use crate::core::job::{JobCode, JobDefinition, JobDefinitionId, JobStatus, TaskLimits};
use crate::core::registry::JobRegistry;
use crate::core::task::{TaskCode, TaskDefinition};
use crate::execution::executor::{TaskOutcome, task_fn};
use crate::execution::jobs_manager::JobsManagerConfig;
use crate::infra::metrics::NoopMetrics;
use crate::storage::JobDefinitionRegistry;
use crate::storage::in_memory::InMemoryStorage;
use crate::storage::state_codec::JobStateCodecKind;

/// A job completes an iteration and starts the next one until its budget is spent, and the stored
/// state ends at the last iteration rather than at a job created anew.
async fn run_job_iterations(harness: &dyn ProviderHarness) -> Result<(), Box<dyn std::error::Error>> {
    let expected_iterations = 3u64;
    let iteration_count = Arc::new(AtomicU64::new(0));

    let iteration_count_clone = Arc::clone(&iteration_count);

    let executor = task_fn(move |_ctx| {
        let count = Arc::clone(&iteration_count_clone);

        async move {
            let current = count.fetch_add(1, Ordering::SeqCst) + 1;
            tracing::info!("Executing iteration {}", current);

            // Complete the task - job will automatically restart for next iteration
            Ok(TaskOutcome::Completed(b"done".to_vec()))
        }
    });

    let task_def = TaskDefinition::new(TaskCode::new("iteration_task"), Duration::from_secs(5));

    let job_def = JobDefinition::new(
        JobDefinitionId::new(),
        JobCode::new("test_iterations_job"),
        vec![(task_def, executor)],
        Vec::new(),
        Vec::new(),
        TaskLimits::default(),
    )?
    .with_max_iterations(expected_iterations)?;

    let job_registry = Arc::new(JobRegistry::new(vec![job_def.clone()])?);

    let storage = harness
        .build_storage(&ProviderStorageRequest::new(
            "job-iterations",
            JobStateCodecKind::Json,
            Arc::clone(&job_registry) as Arc<dyn JobDefinitionRegistry>,
            Arc::new(NoopMetrics),
        ))
        .await?;

    let config = JobsManagerConfig {
        worker_count: 1,
        scheduler_config: super::common::build_poll_schedule_config(
            Duration::from_millis(100),
            Duration::from_millis(10),
        ),
        ..Default::default()
    };

    let mut manager_env = ManagerEnv::new(storage, config, Arc::clone(&job_registry), vec![job_def])?;

    manager_env.wait_for_all_jobs_completion(Duration::from_secs(15)).await?;
    manager_env.stop().await;

    assert_eq!(
        iteration_count.load(Ordering::SeqCst),
        expected_iterations,
        "should have completed all iterations"
    );

    let cancel_token = CancellationToken::new();
    let job = manager_env
        .storage()
        .get_job(&JobCode::new("test_iterations_job"), &cancel_token)
        .await?;
    assert_eq!(*job.status(), JobStatus::Completed);
    assert_eq!(job.iter_num(), expected_iterations, "job should be at final iteration");

    Ok(())
}

#[tokio::test]
async fn test_job_iterations_honors_next_start_at() -> Result<(), Box<dyn std::error::Error>> {
    super::common::init_tracing();

    let expected_iterations = 2u64;
    let delay_ms = 600i64;
    let iteration_count = Arc::new(AtomicU64::new(0));
    let first_iteration_completed_at_ms = Arc::new(AtomicI64::new(0));
    let second_iteration_started_at_ms = Arc::new(AtomicI64::new(0));

    let iteration_count_clone = Arc::clone(&iteration_count);
    let first_at_clone = Arc::clone(&first_iteration_completed_at_ms);
    let second_at_clone = Arc::clone(&second_iteration_started_at_ms);
    let executor = task_fn(move |ctx| {
        let count = Arc::clone(&iteration_count_clone);
        let first_at = Arc::clone(&first_at_clone);
        let second_at = Arc::clone(&second_at_clone);

        async move {
            let current = count.fetch_add(1, Ordering::SeqCst) + 1;

            if current == 1 {
                first_at.store(Utc::now().timestamp_millis(), Ordering::SeqCst);
                ctx.job()
                    .set_next_start_at(Utc::now() + ChronoDuration::milliseconds(delay_ms))?;
            }
            if current == 2 {
                second_at.store(Utc::now().timestamp_millis(), Ordering::SeqCst);
            }

            Ok(TaskOutcome::Completed(b"done".to_vec()))
        }
    });

    let task_def = TaskDefinition::new(TaskCode::new("iteration_task"), Duration::from_secs(5));

    let job_def = JobDefinition::new(
        JobDefinitionId::new(),
        JobCode::new("test_next_start_at_job"),
        vec![(task_def, executor)],
        Vec::new(),
        Vec::new(),
        TaskLimits::default(),
    )?
    .with_max_iterations(expected_iterations)?;
    let job_registry = Arc::new(JobRegistry::new(vec![job_def.clone()])?);

    let storage = Arc::new(InMemoryStorage::new());
    let config = JobsManagerConfig {
        worker_count: 1,
        scheduler_config: super::common::build_poll_schedule_config(Duration::from_millis(20), Duration::ZERO),
        ..Default::default()
    };
    let mut manager_env = ManagerEnv::new(
        storage.clone() as Arc<dyn crate::storage::Storage>,
        config,
        Arc::clone(&job_registry),
        vec![job_def],
    )?;

    tokio::time::timeout(Duration::from_secs(5), async {
        while iteration_count.load(Ordering::SeqCst) < 1 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;

    tokio::time::sleep(Duration::from_millis(
        u64::try_from(delay_ms / 2).expect("delay_ms should be non-negative"),
    ))
    .await;
    assert_eq!(
        iteration_count.load(Ordering::SeqCst),
        1,
        "second iteration should not start before next_start_at"
    );

    manager_env.wait_for_all_jobs_completion(Duration::from_secs(10)).await?;
    manager_env.stop().await;

    assert_eq!(
        iteration_count.load(Ordering::SeqCst),
        expected_iterations,
        "job should complete exactly two iterations"
    );

    let first_at = first_iteration_completed_at_ms.load(Ordering::SeqCst);
    let second_at = second_iteration_started_at_ms.load(Ordering::SeqCst);
    assert!(first_at > 0, "first iteration timestamp should be captured");
    assert!(second_at > 0, "second iteration timestamp should be captured");
    assert!(
        second_at - first_at >= delay_ms,
        "second iteration should start no earlier than configured delay"
    );

    let cancel_token = CancellationToken::new();
    let job = manager_env
        .storage()
        .get_job(&JobCode::new("test_next_start_at_job"), &cancel_token)
        .await?;
    assert_eq!(*job.status(), JobStatus::Completed);
    assert_eq!(job.iter_num(), expected_iterations);

    Ok(())
}

#[cfg(feature = "storage-s3")]
mod on_s3 {
    use super::run_job_iterations;
    use crate::tests::common::provider_harness::S3ProviderHarness;

    #[tokio::test]
    async fn a_job_runs_every_iteration_of_its_budget_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_job_iterations(&S3ProviderHarness::shared().await?).await
    }
}

#[cfg(feature = "storage-azure")]
mod on_azure {
    use super::run_job_iterations;
    use crate::tests::common::provider_harness::AzureProviderHarness;

    #[tokio::test]
    async fn a_job_runs_every_iteration_of_its_budget_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_job_iterations(&AzureProviderHarness::shared().await?).await
    }
}

#[cfg(feature = "storage-gcs")]
mod on_gcs {
    use super::run_job_iterations;
    use crate::tests::common::provider_harness::GcsProviderHarness;

    #[tokio::test]
    async fn a_job_runs_every_iteration_of_its_budget_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_job_iterations(&GcsProviderHarness::shared().await?).await
    }
}
