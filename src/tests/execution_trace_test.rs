//! The trace id each execution records on its task, read back through the reader of the stored
//! state, once per codec.
//!
//! A case that installs an OpenTelemetry layer installs it as the default of its own thread and runs
//! on a current-thread runtime, the one flavor whose tasks - the pool's included - all run on that
//! thread: the global subscriber is shared by every case and can be set only once.

use std::sync::Arc;
use std::time::Duration;

#[cfg(feature = "trace-otel")]
use parking_lot::Mutex;
#[cfg(feature = "trace-otel")]
use tokio::sync::Notify;

use super::common::provider_harness::ProviderHarness;
use super::common::stored_run::{
    CODECS, build_job_definition, build_reader, build_state_prefix, read_newest_iteration, start_pool,
};
#[cfg(feature = "trace-otel")]
use super::common::waiting::wait_until;
#[cfg(feature = "trace-otel")]
use crate::core::error::Error;
use crate::core::job::JobCode;
use crate::core::task::{TaskCode, TaskDefinition, TaskStatus};
use crate::execution::executor::{TaskOutcome, task_fn};
use crate::infra::metrics::NoopMetrics;

/// Deadline of the tasks below: far longer than any case waits, so no takeover starts an execution
/// the case did not count.
const TASK_TIMEOUT: Duration = Duration::from_secs(30);

/// Bound on waiting for a pool to finish its one iteration.
const COMPLETION_TIMEOUT: Duration = Duration::from_secs(15);

/// The trace id W3C reserves for no trace at all, which is what a span reads as when no
/// OpenTelemetry layer saw it.
#[cfg(feature = "trace-otel")]
const INVALID_TRACE_ID: &str = "00000000000000000000000000000000";

/// Installs a `tracing-opentelemetry` layer over an SDK tracer as the default of the calling thread,
/// for as long as the guard lives. The tracer exports nothing: the trace ids it hands out are all a
/// case reads.
#[cfg(feature = "trace-otel")]
fn install_opentelemetry_layer() -> tracing::subscriber::DefaultGuard {
    use opentelemetry::trace::TracerProvider as _;
    use tracing_subscriber::layer::SubscriberExt as _;

    let tracer = opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .build()
        .tracer("execution_trace_test");
    tracing::subscriber::set_default(
        tracing_subscriber::registry().with(tracing_opentelemetry::layer().with_tracer(tracer)),
    )
}

/// Trace id of the span the caller runs in, as the OpenTelemetry layer names it - read by an
/// executor, which runs in the span of its own execution.
#[cfg(feature = "trace-otel")]
fn read_current_trace_id() -> String {
    use opentelemetry::trace::TraceContextExt as _;
    use tracing_opentelemetry::OpenTelemetrySpanExt as _;

    tracing::Span::current().context().span().span_context().trace_id().to_string()
}

/// Whether `trace_id` is written as a W3C trace id is: 32 lowercase hexadecimal digits.
#[cfg(feature = "trace-otel")]
fn is_w3c_trace_id(trace_id: &str) -> bool {
    trace_id.len() == 32 && trace_id.chars().all(|digit| matches!(digit, '0'..='9' | 'a'..='f'))
}

/// The trace of an execution is stored by the save that marks its task started, so a worker that
/// dies while the executor runs still leaves it behind: the read is made while the executor holds
/// the task, before any save of a result.
#[cfg(feature = "trace-otel")]
async fn run_trace_id_is_stored_with_the_save_that_starts_the_task(
    harness: &dyn ProviderHarness,
) -> Result<(), Box<dyn std::error::Error>> {
    let _opentelemetry_layer = install_opentelemetry_layer();
    let job_code = JobCode::new("traced_start_job");
    for codec in CODECS {
        let state_prefix = build_state_prefix("traced-start", codec);
        let executed_trace_id = Arc::new(Mutex::new(None::<String>));
        let release = Arc::new(Notify::new());
        let executed_trace_id_for_executor = Arc::clone(&executed_trace_id);
        let release_for_executor = Arc::clone(&release);
        let executor = task_fn(move |_ctx| {
            let executed_trace_id = Arc::clone(&executed_trace_id_for_executor);
            let release = Arc::clone(&release_for_executor);
            async move {
                *executed_trace_id.lock() = Some(read_current_trace_id());
                release.notified().await;
                Ok(TaskOutcome::Completed(Vec::new()))
            }
        });
        let job_def = build_job_definition(
            &job_code,
            vec![TaskDefinition::new(TaskCode::new("held"), TASK_TIMEOUT)],
            &executor,
        )?;
        let mut manager_env = start_pool(harness, &state_prefix, codec, job_def, Arc::new(NoopMetrics)).await?;
        wait_until(|| executed_trace_id.lock().is_some(), "the executor runs the task").await?;
        let reader = build_reader(harness, &state_prefix, Arc::new(NoopMetrics)).await?;

        // Released before the result is looked at, so a failed read still lets the pool stop.
        let read_result = read_newest_iteration(&reader, &job_code)
            .await
            .map_err(|error| error.to_string());
        release.notify_one();
        manager_env.stop().await;
        let run = read_result?;

        let executed_trace_id = executed_trace_id
            .lock()
            .clone()
            .ok_or("the executor recorded the trace it ran in")?;
        assert_ne!(
            executed_trace_id,
            INVALID_TRACE_ID,
            "{} {codec:?}: the layer must have given the execution a trace",
            harness.provider_name()
        );
        let [task] = run.tasks() else {
            return Err(format!("one task was planned, read {}", run.tasks().len()).into());
        };
        assert_eq!(
            task.status(),
            &TaskStatus::Started,
            "{} {codec:?}: the read must find the state the start stored",
            harness.provider_name()
        );
        assert_eq!(
            task.execution_trace_id(),
            Some(executed_trace_id.as_str()),
            "{} {codec:?}",
            harness.provider_name()
        );
        assert!(
            is_w3c_trace_id(&executed_trace_id),
            "{} {codec:?}: got {executed_trace_id}",
            harness.provider_name()
        );
    }

    Ok(())
}

/// A start replaces the trace of the execution before it: a task its executor refused once and
/// completed on the retry carries the trace of the retry.
#[cfg(feature = "trace-otel")]
async fn run_a_retry_records_the_new_executions_trace(
    harness: &dyn ProviderHarness,
) -> Result<(), Box<dyn std::error::Error>> {
    let _opentelemetry_layer = install_opentelemetry_layer();
    let job_code = JobCode::new("traced_retry_job");
    for codec in CODECS {
        let state_prefix = build_state_prefix("traced-retry", codec);
        let executed_trace_ids = Arc::new(Mutex::new(Vec::<String>::new()));
        let executed_trace_ids_for_executor = Arc::clone(&executed_trace_ids);
        let executor = task_fn(move |_ctx| {
            let executed_trace_ids = Arc::clone(&executed_trace_ids_for_executor);
            async move {
                let is_first_execution = {
                    let mut executed_trace_ids = executed_trace_ids.lock();
                    executed_trace_ids.push(read_current_trace_id());
                    executed_trace_ids.len() == 1
                };
                if is_first_execution {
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
        let mut manager_env = start_pool(harness, &state_prefix, codec, job_def, Arc::new(NoopMetrics)).await?;
        manager_env.wait_for_all_jobs_completion(COMPLETION_TIMEOUT).await?;
        manager_env.stop().await;
        let reader = build_reader(harness, &state_prefix, Arc::new(NoopMetrics)).await?;

        let run = read_newest_iteration(&reader, &job_code).await?;

        let executed_trace_ids = executed_trace_ids.lock().clone();
        let [refused_trace_id, retried_trace_id] = executed_trace_ids.as_slice() else {
            return Err(format!("the task was executed twice, executed {executed_trace_ids:?}").into());
        };
        assert_ne!(
            refused_trace_id,
            retried_trace_id,
            "{} {codec:?}: each execution must run in a trace of its own",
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
        assert_eq!(
            task.execution_trace_id(),
            Some(retried_trace_id.as_str()),
            "{} {codec:?}",
            harness.provider_name()
        );
    }

    Ok(())
}

/// Without an OpenTelemetry layer a span has no trace, and nothing is recorded in its place.
async fn run_no_tracer_records_no_trace_id(harness: &dyn ProviderHarness) -> Result<(), Box<dyn std::error::Error>> {
    let job_code = JobCode::new("untraced_job");
    let executor = task_fn(|_ctx| async { Ok(TaskOutcome::Completed(Vec::new())) });
    for codec in CODECS {
        let state_prefix = build_state_prefix("untraced", codec);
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
        assert_eq!(task.execution_trace_id(), None, "{} {codec:?}", harness.provider_name());
    }

    Ok(())
}

#[cfg(feature = "storage-s3")]
mod on_s3 {
    use super::run_no_tracer_records_no_trace_id;
    #[cfg(feature = "trace-otel")]
    use super::{
        run_a_retry_records_the_new_executions_trace, run_trace_id_is_stored_with_the_save_that_starts_the_task,
    };
    use crate::tests::common::provider_harness::S3ProviderHarness;

    #[cfg(feature = "trace-otel")]
    #[tokio::test]
    async fn trace_id_is_stored_with_the_save_that_starts_the_task_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_trace_id_is_stored_with_the_save_that_starts_the_task(&S3ProviderHarness::start().await?).await
    }

    #[cfg(feature = "trace-otel")]
    #[tokio::test]
    async fn a_retry_records_the_new_executions_trace_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_a_retry_records_the_new_executions_trace(&S3ProviderHarness::start().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn no_tracer_records_no_trace_id_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_no_tracer_records_no_trace_id(&S3ProviderHarness::start().await?).await
    }
}

#[cfg(feature = "storage-azure")]
mod on_azure {
    use super::run_no_tracer_records_no_trace_id;
    #[cfg(feature = "trace-otel")]
    use super::{
        run_a_retry_records_the_new_executions_trace, run_trace_id_is_stored_with_the_save_that_starts_the_task,
    };
    use crate::tests::common::provider_harness::AzureProviderHarness;

    #[cfg(feature = "trace-otel")]
    #[tokio::test]
    async fn trace_id_is_stored_with_the_save_that_starts_the_task_on_azure() -> Result<(), Box<dyn std::error::Error>>
    {
        crate::tests::common::init_tracing();
        run_trace_id_is_stored_with_the_save_that_starts_the_task(&AzureProviderHarness::start().await?).await
    }

    #[cfg(feature = "trace-otel")]
    #[tokio::test]
    async fn a_retry_records_the_new_executions_trace_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_a_retry_records_the_new_executions_trace(&AzureProviderHarness::start().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn no_tracer_records_no_trace_id_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_no_tracer_records_no_trace_id(&AzureProviderHarness::start().await?).await
    }
}

#[cfg(feature = "storage-gcs")]
mod on_gcs {
    use super::run_no_tracer_records_no_trace_id;
    #[cfg(feature = "trace-otel")]
    use super::{
        run_a_retry_records_the_new_executions_trace, run_trace_id_is_stored_with_the_save_that_starts_the_task,
    };
    use crate::tests::common::provider_harness::GcsProviderHarness;

    #[cfg(feature = "trace-otel")]
    #[tokio::test]
    async fn trace_id_is_stored_with_the_save_that_starts_the_task_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_trace_id_is_stored_with_the_save_that_starts_the_task(&GcsProviderHarness::start().await?).await
    }

    #[cfg(feature = "trace-otel")]
    #[tokio::test]
    async fn a_retry_records_the_new_executions_trace_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_a_retry_records_the_new_executions_trace(&GcsProviderHarness::start().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn no_tracer_records_no_trace_id_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_no_tracer_records_no_trace_id(&GcsProviderHarness::start().await?).await
    }
}
