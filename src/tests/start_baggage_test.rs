//! The baggage a pool's start hook gives each execution, read back through the reader of the
//! stored state, once per codec.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::Notify;

use super::common::provider_harness::ProviderHarness;
use super::common::stored_run::{
    CODECS, StartNamingHook, build_job_definition, build_reader, build_state_prefix, read_newest_iteration, start_pool,
    start_pool_with_start_baggage,
};
use super::common::waiting::wait_until;
use crate::core::baggage::Baggage;
use crate::core::error::Error;
use crate::core::job::JobCode;
use crate::core::task::{TaskCode, TaskDefinition, TaskStatus};
use crate::execution::executor::{TaskOutcome, task_fn};
use crate::execution::start_baggage::{StartingTask, TaskStartBaggage};
use crate::infra::metrics::NoopMetrics;

/// Deadline of the tasks below: far longer than any case waits, so no takeover starts an execution
/// the case did not count.
const TASK_TIMEOUT: Duration = Duration::from_secs(30);

/// Bound on waiting for a pool to finish its one iteration.
const COMPLETION_TIMEOUT: Duration = Duration::from_secs(15);

/// Start hook returning `attempt` = how many times it was called, and `first_only` on its first call
/// alone.
#[derive(Default)]
struct AttemptCountingHook {
    calls: AtomicU32,
}

impl TaskStartBaggage for AttemptCountingHook {
    fn collect_start_baggage(&self, _task: &StartingTask<'_>) -> Baggage {
        let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        let mut baggage = Baggage::new();
        baggage
            .insert("attempt", call.to_string())
            .expect("a call count is far below the value limit");
        if call == 1 {
            baggage.insert("first_only", "x").expect("a one-byte value fits");
        }
        baggage
    }
}

/// Start hook keeping, for each call, the name of the execution span it was given and whether that
/// span was the current one while it ran. It returns no entry.
#[derive(Default)]
struct SpanRecordingHook {
    seen_spans: Mutex<Vec<(Option<&'static str>, bool)>>,
}

impl TaskStartBaggage for SpanRecordingHook {
    fn collect_start_baggage(&self, task: &StartingTask<'_>) -> Baggage {
        let execution_span = task.execution_span();
        let is_current = execution_span.id().is_some() && tracing::Span::current().id() == execution_span.id();
        self.seen_spans
            .lock()
            .push((execution_span.metadata().map(tracing::Metadata::name), is_current));
        Baggage::new()
    }
}

/// The start baggage is stored by the save that marks its task started, so a worker that dies while
/// the executor runs still leaves it behind: the read is made while the executor holds the task,
/// before any save of a result.
async fn run_start_baggage_is_stored_with_the_save_that_starts_the_task(
    harness: &dyn ProviderHarness,
) -> Result<(), Box<dyn std::error::Error>> {
    let job_code = JobCode::new("start_baggage_job");
    for codec in CODECS {
        let state_prefix = build_state_prefix("start-baggage", codec);
        let hook = Arc::new(StartNamingHook::default());
        let is_executing = Arc::new(AtomicBool::new(false));
        let release = Arc::new(Notify::new());
        let is_executing_for_executor = Arc::clone(&is_executing);
        let release_for_executor = Arc::clone(&release);
        let executor = task_fn(move |_ctx| {
            let is_executing = Arc::clone(&is_executing_for_executor);
            let release = Arc::clone(&release_for_executor);
            async move {
                is_executing.store(true, Ordering::SeqCst);
                release.notified().await;
                Ok(TaskOutcome::Completed(Vec::new()))
            }
        });
        let job_def = build_job_definition(
            &job_code,
            vec![TaskDefinition::new(TaskCode::new("held"), TASK_TIMEOUT)],
            &executor,
        )?;
        let mut manager_env = start_pool_with_start_baggage(
            harness,
            &state_prefix,
            codec,
            job_def,
            Arc::clone(&hook) as Arc<dyn TaskStartBaggage>,
        )
        .await?;
        wait_until(|| is_executing.load(Ordering::SeqCst), "the executor runs the task").await?;
        let reader = build_reader(harness, &state_prefix, Arc::new(NoopMetrics)).await?;

        // Released before the result is looked at, so a failed read still lets the pool stop.
        let read_result = read_newest_iteration(&reader, &job_code)
            .await
            .map_err(|error| error.to_string());
        release.notify_one();
        manager_env.stop().await;
        let run = read_result?;

        let [task] = run.tasks() else {
            return Err(format!("one task was planned, read {}", run.tasks().len()).into());
        };
        assert_eq!(
            task.status(),
            &TaskStatus::Started,
            "{} {codec:?}: the read must find the state the start stored",
            harness.provider_name()
        );
        let mut expected_baggage = Baggage::new();
        expected_baggage.insert("started", "held/1")?;
        assert_eq!(
            task.baggage(),
            expected_baggage,
            "{} {codec:?}",
            harness.provider_name()
        );
        assert_eq!(
            hook.seen_starts(),
            vec![(job_code.clone(), task.id())],
            "{} {codec:?}: the hook must be asked once, about this task of this job",
            harness.provider_name()
        );
    }

    Ok(())
}

/// Each start begins the execution baggage anew: a task its executor refused once and completed on
/// the retry holds what the retry's start returned, and nothing the first start returned alone.
async fn run_a_retried_task_holds_only_the_start_baggage_of_its_latest_execution(
    harness: &dyn ProviderHarness,
) -> Result<(), Box<dyn std::error::Error>> {
    let job_code = JobCode::new("start_baggage_retry_job");
    for codec in CODECS {
        let state_prefix = build_state_prefix("start-baggage-retry", codec);
        let hook = Arc::new(AttemptCountingHook::default());
        let executions = Arc::new(AtomicU32::new(0));
        let executions_for_executor = Arc::clone(&executions);
        let executor = task_fn(move |_ctx| {
            let executions = Arc::clone(&executions_for_executor);
            async move {
                if executions.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Err(Error::Other("refused on purpose".to_string()).into());
                }
                Ok(TaskOutcome::Completed(Vec::new()))
            }
        });
        let job_def = build_job_definition(
            &job_code,
            vec![TaskDefinition::new(TaskCode::new("flaky"), TASK_TIMEOUT).with_max_attempts(3)],
            &executor,
        )?;
        let mut manager_env = start_pool_with_start_baggage(
            harness,
            &state_prefix,
            codec,
            job_def,
            Arc::clone(&hook) as Arc<dyn TaskStartBaggage>,
        )
        .await?;
        manager_env.wait_for_all_jobs_completion(COMPLETION_TIMEOUT).await?;
        manager_env.stop().await;
        let reader = build_reader(harness, &state_prefix, Arc::new(NoopMetrics)).await?;

        let run = read_newest_iteration(&reader, &job_code).await?;

        assert_eq!(
            hook.calls.load(Ordering::SeqCst),
            2,
            "{} {codec:?}: the hook must be asked by both starts",
            harness.provider_name()
        );
        let [task] = run.tasks() else {
            return Err(format!("one task was planned, read {}", run.tasks().len()).into());
        };
        assert_eq!(
            (task.status(), task.attempt()),
            (&TaskStatus::Completed, 2),
            "{} {codec:?}: the retry must have completed the task",
            harness.provider_name()
        );
        let mut expected_baggage = Baggage::new();
        expected_baggage.insert("attempt", "2")?;
        assert_eq!(
            task.baggage(),
            expected_baggage,
            "{} {codec:?}",
            harness.provider_name()
        );
    }

    Ok(())
}

/// Without a hook a start has nothing to save, and nothing is saved in its place.
async fn run_a_pool_without_a_hook_stores_no_start_baggage(
    harness: &dyn ProviderHarness,
) -> Result<(), Box<dyn std::error::Error>> {
    let job_code = JobCode::new("no_start_baggage_job");
    let executor = task_fn(|_ctx| async { Ok(TaskOutcome::Completed(Vec::new())) });
    for codec in CODECS {
        let state_prefix = build_state_prefix("no-start-baggage", codec);
        let job_def = build_job_definition(
            &job_code,
            vec![TaskDefinition::new(TaskCode::new("plain"), TASK_TIMEOUT)],
            &executor,
        )?;
        let mut manager_env = start_pool(harness, &state_prefix, codec, job_def, Arc::new(NoopMetrics)).await?;
        manager_env.wait_for_all_jobs_completion(COMPLETION_TIMEOUT).await?;
        manager_env.stop().await;
        let reader = build_reader(harness, &state_prefix, Arc::new(NoopMetrics)).await?;

        let run = read_newest_iteration(&reader, &job_code).await?;

        let [task] = run.tasks() else {
            return Err(format!("one task was planned, read {}", run.tasks().len()).into());
        };
        assert_eq!(
            task.status(),
            &TaskStatus::Completed,
            "{} {codec:?}: the task must have been executed",
            harness.provider_name()
        );
        assert_eq!(task.baggage(), Baggage::new(), "{} {codec:?}", harness.provider_name());
    }

    Ok(())
}

/// The hook is given the span the execution runs in, and runs inside it, so a hook reading the
/// current span reads the same one.
///
/// A plain registry is installed as the default of the calling thread, so the span is enabled
/// whatever filter the shared subscriber was set up with - which is why a case calling this runs on
/// a current-thread runtime, the one flavor whose tasks, the pool's included, all run on the thread
/// that installed it.
async fn run_the_hook_sees_the_execution_span(harness: &dyn ProviderHarness) -> Result<(), Box<dyn std::error::Error>> {
    let _subscriber = tracing::subscriber::set_default(tracing_subscriber::registry());
    let job_code = JobCode::new("start_span_job");
    let executor = task_fn(|_ctx| async { Ok(TaskOutcome::Completed(Vec::new())) });
    for codec in CODECS {
        let state_prefix = build_state_prefix("start-span", codec);
        let hook = Arc::new(SpanRecordingHook::default());
        let job_def = build_job_definition(
            &job_code,
            vec![TaskDefinition::new(TaskCode::new("spanned"), TASK_TIMEOUT)],
            &executor,
        )?;
        let mut manager_env = start_pool_with_start_baggage(
            harness,
            &state_prefix,
            codec,
            job_def,
            Arc::clone(&hook) as Arc<dyn TaskStartBaggage>,
        )
        .await?;
        manager_env.wait_for_all_jobs_completion(COMPLETION_TIMEOUT).await?;
        manager_env.stop().await;

        assert_eq!(
            *hook.seen_spans.lock(),
            vec![(Some("execute_task"), true)],
            "{} {codec:?}: the one start must be given the execution span, and run inside it",
            harness.provider_name()
        );
    }

    Ok(())
}

#[cfg(feature = "storage-s3")]
mod on_s3 {
    use super::{
        run_a_pool_without_a_hook_stores_no_start_baggage,
        run_a_retried_task_holds_only_the_start_baggage_of_its_latest_execution,
        run_start_baggage_is_stored_with_the_save_that_starts_the_task, run_the_hook_sees_the_execution_span,
    };
    use crate::tests::common::provider_harness::S3ProviderHarness;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn start_baggage_is_stored_with_the_save_that_starts_the_task_on_s3() -> Result<(), Box<dyn std::error::Error>>
    {
        crate::tests::common::init_tracing();
        run_start_baggage_is_stored_with_the_save_that_starts_the_task(&S3ProviderHarness::start().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_retried_task_holds_only_the_start_baggage_of_its_latest_execution_on_s3()
    -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_a_retried_task_holds_only_the_start_baggage_of_its_latest_execution(&S3ProviderHarness::start().await?)
            .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pool_without_a_hook_stores_no_start_baggage_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_a_pool_without_a_hook_stores_no_start_baggage(&S3ProviderHarness::start().await?).await
    }

    #[tokio::test]
    async fn the_hook_sees_the_execution_span_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_the_hook_sees_the_execution_span(&S3ProviderHarness::start().await?).await
    }
}

#[cfg(feature = "storage-azure")]
mod on_azure {
    use super::{
        run_a_pool_without_a_hook_stores_no_start_baggage,
        run_a_retried_task_holds_only_the_start_baggage_of_its_latest_execution,
        run_start_baggage_is_stored_with_the_save_that_starts_the_task, run_the_hook_sees_the_execution_span,
    };
    use crate::tests::common::provider_harness::AzureProviderHarness;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn start_baggage_is_stored_with_the_save_that_starts_the_task_on_azure()
    -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_start_baggage_is_stored_with_the_save_that_starts_the_task(&AzureProviderHarness::start().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_retried_task_holds_only_the_start_baggage_of_its_latest_execution_on_azure()
    -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_a_retried_task_holds_only_the_start_baggage_of_its_latest_execution(&AzureProviderHarness::start().await?)
            .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pool_without_a_hook_stores_no_start_baggage_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_a_pool_without_a_hook_stores_no_start_baggage(&AzureProviderHarness::start().await?).await
    }

    #[tokio::test]
    async fn the_hook_sees_the_execution_span_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_the_hook_sees_the_execution_span(&AzureProviderHarness::start().await?).await
    }
}

#[cfg(feature = "storage-gcs")]
mod on_gcs {
    use super::{
        run_a_pool_without_a_hook_stores_no_start_baggage,
        run_a_retried_task_holds_only_the_start_baggage_of_its_latest_execution,
        run_start_baggage_is_stored_with_the_save_that_starts_the_task, run_the_hook_sees_the_execution_span,
    };
    use crate::tests::common::provider_harness::GcsProviderHarness;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn start_baggage_is_stored_with_the_save_that_starts_the_task_on_gcs()
    -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_start_baggage_is_stored_with_the_save_that_starts_the_task(&GcsProviderHarness::start().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_retried_task_holds_only_the_start_baggage_of_its_latest_execution_on_gcs()
    -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_a_retried_task_holds_only_the_start_baggage_of_its_latest_execution(&GcsProviderHarness::start().await?)
            .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pool_without_a_hook_stores_no_start_baggage_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_a_pool_without_a_hook_stores_no_start_baggage(&GcsProviderHarness::start().await?).await
    }

    #[tokio::test]
    async fn the_hook_sees_the_execution_span_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_the_hook_sees_the_execution_span(&GcsProviderHarness::start().await?).await
    }
}
