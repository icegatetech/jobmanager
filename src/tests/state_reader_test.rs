//! What the reader of the stored state lists and reads, against the state workers really wrote.
//!
//! Every case that reads state runs once per codec, under a state prefix of its own: the reader
//! decodes each object by the codec its key names, and it is built from a configuration naming JSON
//! whatever the state was written with, so the CBOR run is also the case where the configuration's
//! codec would be the wrong one.

use std::collections::BTreeMap;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU32, Ordering},
};
use std::time::Duration;

use chrono::{TimeDelta, Utc};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use super::common::counting_metrics::CountingMetrics;
use super::common::provider_harness::{ProviderHarness, ProviderStorageRequest};
use super::common::stored_run::{
    CODECS, StartNamingHook, build_job_definition, build_reader, build_state_prefix, read_newest_iteration, start_pool,
    start_pool_with_task_hook,
};
use super::common::waiting::wait_until;
use super::common::{UnusedJobRegistry, persist_completed_iterations};
use crate::core::baggage::Baggage;
use crate::core::error::Error;
use crate::core::job::{JobCode, JobDefinition, JobDefinitionId, JobStatus, TaskLimits};
use crate::core::task::{DependencyTolerance, TaskCode, TaskDefinition, TaskRef, TaskRetry, TaskStatus};
use crate::execution::executor::{TaskOutcome, task_fn};
use crate::infra::metrics::{MetricsSink, NoopMetrics};
use crate::storage::Storage;
use crate::storage::reader::TaskCondition;
use crate::storage::reader::{IterationListing, JobListing};
use crate::storage::state_codec::JobStateCodecKind;

/// Deadline of the tasks a pool runs below: far longer than any case waits, so no deadline passes
/// while a case reads, and the moment a verdict is judged at is the one the case names.
const TASK_TIMEOUT: Duration = Duration::from_secs(30);

/// What the executors below complete their tasks with.
const TASK_OUTPUT: &[u8] = b"done";

/// Container neither the harness nor the case creates.
const ABSENT_CONTAINER_NAME: &str = "state-reader-absent";

/// Store the case writes state through, recording nothing: what the reader is asked is all a case
/// counts.
async fn build_state_writer(
    harness: &dyn ProviderHarness,
    state_prefix: &str,
    codec: JobStateCodecKind,
) -> Result<Arc<dyn Storage>, Box<dyn std::error::Error>> {
    harness
        .build_storage(&ProviderStorageRequest::new(
            state_prefix,
            codec,
            Arc::new(UnusedJobRegistry),
            Arc::new(NoopMetrics),
        ))
        .await
}

fn collect_iter_nums(iterations: &[IterationListing]) -> Vec<u64> {
    iterations.iter().map(IterationListing::iter_num).collect()
}

/// Every job under the prefix is listed once, with every iteration the listing named, newest first.
async fn run_reader_lists_every_job_with_its_iterations(
    harness: &dyn ProviderHarness,
) -> Result<(), Box<dyn std::error::Error>> {
    for codec in CODECS {
        let state_prefix = build_state_prefix("listed-jobs", codec);
        let writer = build_state_writer(harness, &state_prefix, codec).await?;
        persist_completed_iterations(writer.as_ref(), &JobCode::new("job_a"), 1..=3).await?;
        persist_completed_iterations(writer.as_ref(), &JobCode::new("job_b"), [1]).await?;
        let reader = build_reader(harness, &state_prefix, Arc::new(NoopMetrics)).await?;

        let job_listings = reader.list_jobs(&CancellationToken::new()).await?;

        let listed = job_listings
            .iter()
            .map(|job_listing| {
                (
                    job_listing.code().as_str(),
                    collect_iter_nums(job_listing.iterations()),
                    job_listing.newest().iter_num(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            listed,
            vec![("job_a", vec![3, 2, 1], 3), ("job_b", vec![1], 1)],
            "{} {codec:?}",
            harness.provider_name()
        );
        assert!(
            job_listings
                .iter()
                .flat_map(JobListing::iterations)
                .all(|iteration| iteration.codec() == codec),
            "{} {codec:?}: every iteration names the codec that wrote it",
            harness.provider_name()
        );
    }

    Ok(())
}

/// A job's iterations come newest first, each with the size the store holds and the moment it was
/// last written - what a console judges a job's cadence by without reading a single object.
async fn run_reader_lists_a_jobs_iterations_newest_first(
    harness: &dyn ProviderHarness,
) -> Result<(), Box<dyn std::error::Error>> {
    let job_code = JobCode::new("listed_iterations_job");
    for codec in CODECS {
        let state_prefix = build_state_prefix("listed-iterations", codec);
        let writer = build_state_writer(harness, &state_prefix, codec).await?;
        persist_completed_iterations(writer.as_ref(), &job_code, 1..=3).await?;
        let reader = build_reader(harness, &state_prefix, Arc::new(NoopMetrics)).await?;

        let iterations = reader.list_iterations(&job_code, &CancellationToken::new()).await?;

        assert_eq!(
            collect_iter_nums(&iterations),
            vec![3, 2, 1],
            "{} {codec:?}",
            harness.provider_name()
        );
        // Ascending key order is descending iteration order, so the probe's keys line up with the
        // listing one to one.
        let keys = harness.read_state_keys(&format!("{state_prefix}/{job_code}/")).await?;
        let mut stored_sizes = Vec::with_capacity(keys.len());
        for key in &keys {
            stored_sizes.push(Some(harness.read_state_object(key).await?.len() as u64));
        }
        assert_eq!(
            iterations.iter().map(IterationListing::size).collect::<Vec<_>>(),
            stored_sizes,
            "{} {codec:?}: sizes",
            harness.provider_name()
        );
        assert!(
            iterations.iter().all(|iteration| iteration.last_modified().is_some()),
            "{} {codec:?}: every iteration names when it was last written",
            harness.provider_name()
        );
        assert!(
            iterations.iter().all(|iteration| iteration.codec() == codec),
            "{} {codec:?}",
            harness.provider_name()
        );
    }

    Ok(())
}

/// A run whose two tasks a pool completed reads back as completed, each task with its code, its
/// output and the verdict `core` gives a completed task.
async fn run_reader_reads_a_completed_run_with_its_tasks(
    harness: &dyn ProviderHarness,
) -> Result<(), Box<dyn std::error::Error>> {
    let job_code = JobCode::new("completed_run_job");
    let executor = task_fn(|_ctx| async { Ok(TaskOutcome::Completed(TASK_OUTPUT.to_vec())) });
    for codec in CODECS {
        let state_prefix = build_state_prefix("completed-run", codec);
        let job_def = build_job_definition(
            &job_code,
            vec![
                TaskDefinition::new(TaskCode::new("first"), TASK_TIMEOUT),
                TaskDefinition::new(TaskCode::new("second"), TASK_TIMEOUT),
            ],
            &executor,
        )?;
        let mut manager_env = start_pool(harness, &state_prefix, codec, job_def, Arc::new(NoopMetrics)).await?;
        manager_env.wait_for_all_jobs_completion(Duration::from_secs(15)).await?;
        manager_env.stop().await;
        let reader = build_reader(harness, &state_prefix, Arc::new(NoopMetrics)).await?;

        let run = read_newest_iteration(&reader, &job_code).await?;

        assert_eq!(run.code(), &job_code, "{} {codec:?}", harness.provider_name());
        assert_eq!(run.iter_num(), 1, "{} {codec:?}", harness.provider_name());
        assert_eq!(
            run.status(),
            &JobStatus::Completed,
            "{} {codec:?}",
            harness.provider_name()
        );
        assert!(run.completed_at().is_some(), "{} {codec:?}", harness.provider_name());
        let now = Utc::now();
        let mut tasks = run
            .tasks()
            .map(|task| {
                (
                    task.code().as_str(),
                    task.status().clone(),
                    run.condition(task.id(), now),
                    task.output(),
                )
            })
            .collect::<Vec<_>>();
        tasks.sort_by_key(|(task_code, ..)| *task_code);
        assert_eq!(
            tasks,
            vec![
                (
                    "first",
                    TaskStatus::Completed,
                    Some(TaskCondition::Completed),
                    TASK_OUTPUT
                ),
                (
                    "second",
                    TaskStatus::Completed,
                    Some(TaskCondition::Completed),
                    TASK_OUTPUT
                ),
            ],
            "{} {codec:?}",
            harness.provider_name()
        );
    }

    Ok(())
}

/// A task's definition baggage and what its executor added are stored with it, and the reader
/// reads them back as one map under every codec, a key both hold reading as the execution's value.
async fn run_reader_returns_definition_baggage_merged_under_execution_baggage(
    harness: &dyn ProviderHarness,
) -> Result<(), Box<dyn std::error::Error>> {
    let job_code = JobCode::new("baggage_job");
    let executor = task_fn(|ctx| async move {
        let mut execution_baggage = Baggage::new();
        execution_baggage.insert("k", "execution")?;
        ctx.extend_task_baggage(execution_baggage)?;
        Ok(TaskOutcome::Completed(TASK_OUTPUT.to_vec()))
    });
    let mut definition_baggage = Baggage::new();
    definition_baggage.insert("k", "definition")?;
    definition_baggage.insert("only", "d")?;
    let expected_baggage = BTreeMap::from([
        ("k".to_string(), "execution".to_string()),
        ("only".to_string(), "d".to_string()),
    ]);
    for codec in CODECS {
        let state_prefix = build_state_prefix("baggage", codec);
        let job_def = build_job_definition(
            &job_code,
            vec![TaskDefinition::new(TaskCode::new("carrier"), TASK_TIMEOUT).with_baggage(definition_baggage.clone())],
            &executor,
        )?;
        let mut manager_env = start_pool(harness, &state_prefix, codec, job_def, Arc::new(NoopMetrics)).await?;
        manager_env.wait_for_all_jobs_completion(Duration::from_secs(15)).await?;
        manager_env.stop().await;
        let reader = build_reader(harness, &state_prefix, Arc::new(NoopMetrics)).await?;

        let run = read_newest_iteration(&reader, &job_code).await?;

        let tasks = run.tasks().collect::<Vec<_>>();
        let [task] = tasks.as_slice() else {
            return Err(format!(
                "{} {codec:?}: one task is stored, read {:?}",
                harness.provider_name(),
                tasks
            )
            .into());
        };
        assert_eq!(
            task.baggage(),
            expected_baggage,
            "{} {codec:?}",
            harness.provider_name()
        );
    }

    Ok(())
}

/// Reason the dependent task of the case below refuses itself for good with.
const FINAL_REFUSAL_REASON: &str = "refused for good on purpose";

/// Every getter of a task reads back the value its definition and its run gave it. Each setting
/// differs from its default and from every other value of its type - two timeouts, two maximum
/// lifetimes, two budgets, two inputs, a tolerance that allows one thing and not the other - so a
/// getter answering with the wrong field, a timeout for a maximum lifetime, reads a value the case
/// never set there.
///
/// Checked by breaking it: `TaskRun::timeout` answering with the maximum lifetime fails the case.
async fn run_reader_reads_back_every_setting_a_task_was_defined_with(
    harness: &dyn ProviderHarness,
) -> Result<(), Box<dyn std::error::Error>> {
    let job_code = JobCode::new("every_setting_job");
    let tolerance = DependencyTolerance {
        allows_failed: true,
        allows_skipped: false,
    };
    for codec in CODECS {
        let state_prefix = build_state_prefix("every-setting", codec);
        let definition_id = JobDefinitionId::new();
        let job_def = JobDefinition::new(
            definition_id,
            job_code.clone(),
            vec![
                (
                    TaskDefinition::new(TaskCode::new("upstream"), Duration::from_secs(31))
                        .with_max_lifetime(Duration::from_secs(97))
                        .with_max_attempts(4)
                        .with_input(b"upstream input".to_vec()),
                    task_fn(|_ctx| async { Ok(TaskOutcome::Completed(b"upstream output".to_vec())) }),
                ),
                (
                    TaskDefinition::new(TaskCode::new("downstream"), Duration::from_secs(43))
                        .with_max_lifetime(Duration::from_secs(149))
                        .with_max_attempts(6)
                        .with_input(b"downstream input".to_vec())
                        .with_dependencies(vec![TaskRef::initial(definition_id, 0)])
                        .with_dependency_tolerance(tolerance),
                    task_fn(|ctx| async move {
                        ctx.job().fail_task(ctx.task().id(), FINAL_REFUSAL_REASON, TaskRetry::Never)?;
                        Ok(TaskOutcome::Deferred)
                    }),
                ),
            ],
            Vec::new(),
            Vec::new(),
            TaskLimits::default(),
        )?
        .with_max_iterations(1)?;
        let mut manager_env = start_pool_with_task_hook(
            harness,
            &state_prefix,
            codec,
            job_def,
            Arc::new(StartNamingHook::default()),
        )
        .await?;
        manager_env.wait_for_all_jobs_completion(Duration::from_secs(15)).await?;
        manager_env.stop().await;
        let reader = build_reader(harness, &state_prefix, Arc::new(NoopMetrics)).await?;

        let run = read_newest_iteration(&reader, &job_code).await?;

        let context = format!("{} {codec:?}", harness.provider_name());
        assert_eq!(
            (run.code(), run.iter_num(), run.status()),
            (&job_code, 1, &JobStatus::Failed),
            "{context}: a refusal for good nobody survives fails the iteration"
        );
        assert!(run.running_at().is_some(), "{context}");
        assert!(run.completed_at().is_some(), "{context}");
        let tasks = run.tasks().collect::<Vec<_>>();
        let (Some(upstream), Some(downstream)) = (
            tasks.iter().find(|task| task.code().as_str() == "upstream"),
            tasks.iter().find(|task| task.code().as_str() == "downstream"),
        ) else {
            return Err(format!("{context}: both planned tasks are stored, read {tasks:?}").into());
        };
        let worker_id = run.updated_by();
        let now = Utc::now();

        assert_eq!(upstream.status(), &TaskStatus::Completed, "{context}");
        let upstream_condition = run.condition(upstream.id(), now);
        assert_eq!(upstream_condition, Some(TaskCondition::Completed), "{context}");
        assert_eq!(upstream.attempt(), 1, "{context}");
        assert_eq!(upstream.max_attempts(), 4, "{context}");
        assert_eq!(upstream.retry(), TaskRetry::WhileBudgetLasts, "{context}");
        assert_eq!(upstream.tolerance(), DependencyTolerance::default(), "{context}");
        assert!(upstream.depends_on().is_empty(), "{context}");
        assert_eq!(upstream.created_by_worker(), worker_id, "{context}");
        assert_eq!(upstream.processing_by(), Some(worker_id), "{context}");
        assert_eq!(upstream.timeout(), TimeDelta::seconds(31), "{context}");
        assert_eq!(upstream.max_lifetime(), TimeDelta::seconds(97), "{context}");
        let upstream_started_at = upstream.started_at().ok_or_else(|| format!("{context}: upstream started"))?;
        assert_eq!(
            upstream.deadline_at(),
            Some(upstream_started_at + TimeDelta::seconds(31)),
            "{context}"
        );
        assert_eq!(
            upstream.lifetime_deadline_at(),
            Some(upstream_started_at + TimeDelta::seconds(97)),
            "{context}"
        );
        assert!(
            upstream
                .completed_at()
                .is_some_and(|completed_at| completed_at >= upstream_started_at),
            "{context}"
        );
        assert_eq!(upstream.resolution_reason(), "", "{context}");
        assert_eq!(upstream.input(), b"upstream input", "{context}");
        assert_eq!(upstream.output(), b"upstream output", "{context}");
        assert_eq!(
            upstream.baggage(),
            BTreeMap::from([("started".to_string(), "upstream/1".to_string())]),
            "{context}"
        );

        assert_ne!(downstream.id(), upstream.id(), "{context}");
        assert_eq!(downstream.status(), &TaskStatus::Failed, "{context}");
        assert_eq!(
            run.condition(downstream.id(), now),
            Some(TaskCondition::FailedForGood),
            "{context}"
        );
        assert_eq!(downstream.attempt(), 1, "{context}");
        assert_eq!(downstream.max_attempts(), 6, "{context}");
        assert_eq!(downstream.retry(), TaskRetry::Never, "{context}");
        assert_eq!(downstream.tolerance(), tolerance, "{context}");
        assert_eq!(downstream.depends_on(), [upstream.id()], "{context}");
        assert_eq!(downstream.created_by_worker(), worker_id, "{context}");
        assert_eq!(downstream.processing_by(), Some(worker_id), "{context}");
        assert_eq!(downstream.timeout(), TimeDelta::seconds(43), "{context}");
        assert_eq!(downstream.max_lifetime(), TimeDelta::seconds(149), "{context}");
        let downstream_started_at = downstream
            .started_at()
            .ok_or_else(|| format!("{context}: downstream started"))?;
        assert_eq!(
            downstream.deadline_at(),
            Some(downstream_started_at + TimeDelta::seconds(43)),
            "{context}"
        );
        assert_eq!(
            downstream.lifetime_deadline_at(),
            Some(downstream_started_at + TimeDelta::seconds(149)),
            "{context}"
        );
        assert!(
            downstream
                .completed_at()
                .is_some_and(|completed_at| completed_at >= downstream_started_at),
            "{context}"
        );
        assert_eq!(downstream.resolution_reason(), FINAL_REFUSAL_REASON, "{context}");
        assert_eq!(downstream.input(), b"downstream input", "{context}");
        assert!(downstream.output().is_empty(), "{context}");
        assert_eq!(
            downstream.baggage(),
            BTreeMap::from([("started".to_string(), "downstream/1".to_string())]),
            "{context}"
        );
    }

    Ok(())
}

/// Reason the executor below refuses its first execution with.
const REFUSAL_REASON: &str = "refused on purpose";

/// A task its executor refused once reads, while the retry is still ahead of it, as a retry pending
/// with the attempts its budget has left, and carries the refusal as its reason.
///
/// The pool is stopped as soon as it reports the refusal stored: the retry may start no earlier than
/// `FAILED_TASK_RETRY_PAUSE` after the refusal, so the stored state is the refusal's when the pool
/// stops - which the status the read finds proves.
async fn run_reader_reports_a_retrying_task(harness: &dyn ProviderHarness) -> Result<(), Box<dyn std::error::Error>> {
    let job_code = JobCode::new("retrying_task_job");
    for codec in CODECS {
        let state_prefix = build_state_prefix("retrying-task", codec);
        let executions = Arc::new(AtomicU32::new(0));
        let executions_for_executor = Arc::clone(&executions);
        let executor = task_fn(move |_ctx| {
            let executions = Arc::clone(&executions_for_executor);
            async move {
                if executions.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Err(Error::Other(REFUSAL_REASON.to_string()).into());
                }
                Ok(TaskOutcome::Completed(TASK_OUTPUT.to_vec()))
            }
        });
        let job_def = build_job_definition(
            &job_code,
            vec![TaskDefinition::new(TaskCode::new("flaky"), TASK_TIMEOUT).with_max_attempts(3)],
            &executor,
        )?;
        let metrics = Arc::new(CountingMetrics::default());
        let mut manager_env = start_pool(
            harness,
            &state_prefix,
            codec,
            job_def,
            Arc::clone(&metrics) as Arc<dyn MetricsSink>,
        )
        .await?;
        wait_until(|| metrics.failed_tasks() == 1, "the pool stored the refusal").await?;
        manager_env.stop().await;
        let reader = build_reader(harness, &state_prefix, Arc::new(NoopMetrics)).await?;

        let run = read_newest_iteration(&reader, &job_code).await?;

        let tasks = run.tasks().collect::<Vec<_>>();
        let [task] = tasks.as_slice() else {
            return Err(format!("one task was planned, read {}", tasks.len()).into());
        };
        assert_eq!(
            task.status(),
            &TaskStatus::Failed,
            "{} {codec:?}: the read must find the refusal rather than the retry",
            harness.provider_name()
        );
        assert_eq!(task.attempt(), 1, "{} {codec:?}", harness.provider_name());
        assert_eq!(
            run.condition(task.id(), Utc::now()),
            Some(TaskCondition::RetryPending { attempts_left: 2 }),
            "{} {codec:?}",
            harness.provider_name()
        );
        assert!(
            task.resolution_reason().contains(REFUSAL_REASON),
            "{} {codec:?}: got {:?}",
            harness.provider_name(),
            task.resolution_reason()
        );
    }

    Ok(())
}

/// A task whose executor holds it reads as running up to its deadline and, past it, as deadline
/// expired, which any worker may take over. The read is made while the executor still holds the
/// task, so the state is the one its start stored; the verdict is judged at moments the case names,
/// since a verdict reads no clock.
async fn run_reader_reports_an_expired_deadline(
    harness: &dyn ProviderHarness,
) -> Result<(), Box<dyn std::error::Error>> {
    let job_code = JobCode::new("expired_deadline_job");
    for codec in CODECS {
        let state_prefix = build_state_prefix("expired-deadline", codec);
        let has_started = Arc::new(AtomicBool::new(false));
        let release = Arc::new(Notify::new());
        let has_started_for_executor = Arc::clone(&has_started);
        let release_for_executor = Arc::clone(&release);
        // Ignores its token on purpose: an executor that outlives its deadline is what leaves a
        // started task behind a deadline that has passed.
        let executor = task_fn(move |_ctx| {
            let has_started = Arc::clone(&has_started_for_executor);
            let release = Arc::clone(&release_for_executor);
            async move {
                has_started.store(true, Ordering::SeqCst);
                release.notified().await;
                Ok(TaskOutcome::Completed(TASK_OUTPUT.to_vec()))
            }
        });
        let job_def = build_job_definition(
            &job_code,
            vec![TaskDefinition::new(TaskCode::new("held"), TASK_TIMEOUT)],
            &executor,
        )?;
        let mut manager_env = start_pool(harness, &state_prefix, codec, job_def, Arc::new(NoopMetrics)).await?;
        wait_until(|| has_started.load(Ordering::SeqCst), "the executor holds the task").await?;
        let reader = build_reader(harness, &state_prefix, Arc::new(NoopMetrics)).await?;

        // Released before the result is looked at, so a failed read still lets the pool stop.
        let read_result = read_newest_iteration(&reader, &job_code)
            .await
            .map_err(|error| error.to_string());
        release.notify_one();
        manager_env.stop().await;
        let run = read_result?;

        let tasks = run.tasks().collect::<Vec<_>>();
        let [task] = tasks.as_slice() else {
            return Err(format!("one task was planned, read {}", tasks.len()).into());
        };
        assert_eq!(
            task.status(),
            &TaskStatus::Started,
            "{} {codec:?}",
            harness.provider_name()
        );
        assert!(
            task.processing_by().is_some(),
            "{} {codec:?}: a started task names the worker holding it",
            harness.provider_name()
        );
        let deadline_at = task.deadline_at().ok_or_else(|| {
            format!(
                "{} {codec:?}: a started task carries a deadline",
                harness.provider_name()
            )
        })?;
        assert_eq!(
            run.condition(task.id(), deadline_at),
            Some(TaskCondition::Running),
            "{} {codec:?}: a deadline still holds at the instant it names",
            harness.provider_name()
        );
        assert_eq!(
            run.condition(task.id(), deadline_at + TimeDelta::milliseconds(1)),
            Some(TaskCondition::DeadlineExpired),
            "{} {codec:?}",
            harness.provider_name()
        );
    }

    Ok(())
}

/// An iteration cleanup removes between the listing that named it and the read is not stored any
/// more, which is an answer rather than a failure: a console shows it as no longer kept.
async fn run_read_of_an_iteration_cleaned_up_after_listing_is_none(
    harness: &dyn ProviderHarness,
) -> Result<(), Box<dyn std::error::Error>> {
    let job_code = JobCode::new("cleaned_up_job");
    let cancel_token = CancellationToken::new();
    for codec in CODECS {
        let state_prefix = build_state_prefix("cleaned-up", codec);
        let writer = build_state_writer(harness, &state_prefix, codec).await?;
        persist_completed_iterations(writer.as_ref(), &job_code, [1]).await?;
        let reader = build_reader(harness, &state_prefix, Arc::new(NoopMetrics)).await?;
        let iterations = reader.list_iterations(&job_code, &cancel_token).await?;
        let [listed] = iterations.as_slice() else {
            return Err(format!("one iteration was stored, listed {iterations:?}").into());
        };
        assert!(
            reader.read_iteration(&job_code, listed, &cancel_token).await?.is_some(),
            "{} {codec:?}: the listed iteration reads while it is stored",
            harness.provider_name()
        );
        let keys = harness.read_state_keys(&format!("{state_prefix}/{job_code}/")).await?;
        assert_eq!(keys.len(), 1, "{} {codec:?}", harness.provider_name());
        harness.delete_state_object(&keys[0]).await?;

        let read = reader.read_iteration(&job_code, listed, &cancel_token).await?;

        assert!(
            read.is_none(),
            "{} {codec:?}: an iteration no longer stored reads as none",
            harness.provider_name()
        );
    }

    Ok(())
}

/// A prefix holding no state lists no job, and a job holding no state lists no iteration - even one
/// whose code begins the code of a job that has state, since a job's prefix ends where its own code
/// does. Empty is the answer there, not an error.
async fn run_listing_a_prefix_or_a_job_without_state_is_empty(
    harness: &dyn ProviderHarness,
) -> Result<(), Box<dyn std::error::Error>> {
    let cancel_token = CancellationToken::new();
    // Written first: the store the prefixes below share is created by its first writer, and a
    // reader creates none.
    let writer = build_state_writer(harness, "one-job", JobStateCodecKind::Json).await?;
    persist_completed_iterations(writer.as_ref(), &JobCode::new("job_a"), [1]).await?;
    let empty_reader = build_reader(harness, "nothing-stored", Arc::new(NoopMetrics)).await?;
    let reader = build_reader(harness, "one-job", Arc::new(NoopMetrics)).await?;
    assert_eq!(
        collect_iter_nums(&reader.list_iterations(&JobCode::new("job_a"), &cancel_token).await?),
        vec![1],
        "{}: the job that has state lists it",
        harness.provider_name()
    );

    let job_listings = empty_reader.list_jobs(&cancel_token).await?;
    let iterations = reader.list_iterations(&JobCode::new("job"), &cancel_token).await?;

    assert!(
        job_listings.is_empty(),
        "{}: got {job_listings:?}",
        harness.provider_name()
    );
    assert!(iterations.is_empty(), "{}: got {iterations:?}", harness.provider_name());
    Ok(())
}

/// An iteration both codecs stored is two objects, so both listings name it once for each, and
/// each reads back by its own codec.
async fn run_an_iteration_stored_by_both_codecs_is_listed_once_for_each(
    harness: &dyn ProviderHarness,
) -> Result<(), Box<dyn std::error::Error>> {
    let job_code = JobCode::new("job_a");
    let state_prefix = "both-codecs";
    let cancel_token = CancellationToken::new();
    for codec in CODECS {
        let writer = build_state_writer(harness, state_prefix, codec).await?;
        persist_completed_iterations(writer.as_ref(), &job_code, [1]).await?;
    }
    let keys = harness.read_state_keys(&format!("{state_prefix}/{job_code}/")).await?;
    assert_eq!(
        keys.len(),
        2,
        "{}: both codecs stored the iteration, found {keys:?}",
        harness.provider_name()
    );
    let reader = build_reader(harness, state_prefix, Arc::new(NoopMetrics)).await?;

    let job_listings = reader.list_jobs(&cancel_token).await?;
    let iterations = reader.list_iterations(&job_code, &cancel_token).await?;

    let [job_listing] = job_listings.as_slice() else {
        return Err(format!(
            "{}: one job has state, listed {job_listings:?}",
            harness.provider_name()
        )
        .into());
    };
    assert_eq!(job_listing.code(), &job_code, "{}", harness.provider_name());
    for listed in [job_listing.iterations(), iterations.as_slice()] {
        let mut codecs_of_iteration_1 = listed
            .iter()
            .filter(|iteration| iteration.iter_num() == 1)
            .map(IterationListing::codec)
            .collect::<Vec<_>>();
        // The two share an iteration number, so the order they come in is no contract.
        codecs_of_iteration_1.sort_by_key(|codec| *codec == JobStateCodecKind::Json);
        assert_eq!(listed.len(), 2, "{}: got {listed:?}", harness.provider_name());
        assert_eq!(
            codecs_of_iteration_1,
            vec![JobStateCodecKind::Cbor, JobStateCodecKind::Json],
            "{}",
            harness.provider_name()
        );
    }
    for iteration in &iterations {
        let run = reader
            .read_iteration(&job_code, iteration, &cancel_token)
            .await?
            .ok_or_else(|| format!("{}: a listed iteration is stored", harness.provider_name()))?;
        assert_eq!(run.iter_num(), 1, "{} {:?}", harness.provider_name(), iteration.codec());
    }
    Ok(())
}

/// Objects under the prefix that are not state objects - a stray file beside the jobs, one inside a
/// job's prefix, a state name whose number does not parse, a state object nested below a job's
/// prefix - are skipped by both listings, and none of them fails a listing.
async fn run_listing_skips_keys_that_are_not_state_objects(
    harness: &dyn ProviderHarness,
) -> Result<(), Box<dyn std::error::Error>> {
    let job_code = JobCode::new("job_a");
    let cancel_token = CancellationToken::new();
    for codec in CODECS {
        let state_prefix = build_state_prefix("stray-keys", codec);
        let writer = build_state_writer(harness, &state_prefix, codec).await?;
        persist_completed_iterations(writer.as_ref(), &job_code, 1..=2).await?;
        let stray_keys = [
            format!("{state_prefix}/x.txt"),
            format!("{state_prefix}/{job_code}/x.txt"),
            format!("{state_prefix}/{job_code}/state-latest.json"),
            // The key iteration 1 of a job named `other` would have, one level below this job's.
            format!("{state_prefix}/{job_code}/other/state-18446744073709551614.json"),
        ];
        for stray_key in &stray_keys {
            harness.write_state_object(stray_key, b"not a state object".to_vec()).await?;
        }
        let stored_keys = harness.read_state_keys(&state_prefix).await?;
        assert!(
            stray_keys.iter().all(|stray_key| stored_keys.contains(stray_key)),
            "{} {codec:?}: the stray objects are stored, found {stored_keys:?}",
            harness.provider_name()
        );
        let reader = build_reader(harness, &state_prefix, Arc::new(NoopMetrics)).await?;

        let iterations = reader.list_iterations(&job_code, &cancel_token).await?;
        let job_listings = reader.list_jobs(&cancel_token).await?;

        assert_eq!(
            collect_iter_nums(&iterations),
            vec![2, 1],
            "{} {codec:?}",
            harness.provider_name()
        );
        let listed = job_listings
            .iter()
            .map(|job_listing| (job_listing.code().as_str(), collect_iter_nums(job_listing.iterations())))
            .collect::<Vec<_>>();
        assert_eq!(
            listed,
            vec![("job_a", vec![2, 1])],
            "{} {codec:?}",
            harness.provider_name()
        );
    }

    Ok(())
}

/// Building a reader over a container that is not there fails naming it, and leaves it not there:
/// a reader never creates what it reads, whatever its configuration allows.
async fn run_reader_refuses_a_missing_bucket_and_creates_none(
    harness: &dyn ProviderHarness,
) -> Result<(), Box<dyn std::error::Error>> {
    assert!(
        !harness.has_container(ABSENT_CONTAINER_NAME).await?,
        "{}: the case is about a container nobody created",
        harness.provider_name()
    );

    // Taken apart at once: the boxed error is not `Send`, and the case awaits again below. What is
    // kept of it is its text and, for an error of this crate, its variant and retryability.
    let Some((error, is_other_and_is_retryable)) = harness
        .build_reader(
            &ProviderStorageRequest::new(
                "absent",
                JobStateCodecKind::Json,
                Arc::new(UnusedJobRegistry),
                Arc::new(NoopMetrics),
            )
            .with_container_name(ABSENT_CONTAINER_NAME),
        )
        .await
        .err()
        .map(|error| {
            let is_other_and_is_retryable = error
                .downcast_ref::<Error>()
                .map(|error| (matches!(error, Error::Other(_)), error.is_retryable()));
            (error.to_string(), is_other_and_is_retryable)
        })
    else {
        return Err(format!(
            "{}: a reader was built over a missing container",
            harness.provider_name()
        )
        .into());
    };

    let Some((is_other, is_retryable)) = is_other_and_is_retryable else {
        return Err(format!(
            "{}: the refusal must be a jobmanager::Error, got: {error}",
            harness.provider_name()
        )
        .into());
    };
    assert!(is_other, "{}: got: {error}", harness.provider_name());
    assert!(!is_retryable, "{}: got: {error}", harness.provider_name());
    assert!(
        error.contains(ABSENT_CONTAINER_NAME),
        "{}: the error must name the container, got: {error}",
        harness.provider_name()
    );
    assert!(
        !harness.has_container(ABSENT_CONTAINER_NAME).await?,
        "{}: a reader must not have created the container",
        harness.provider_name()
    );
    Ok(())
}

/// Listing every job, listing a job's iterations and reading each of them sends no write and no
/// delete of any kind - counted on the storage metric, where a refused request is billed as surely
/// as an accepted one.
///
/// Checked by breaking it: a `put_object` of the bytes just read, added to `read_iteration`, is
/// counted under `PUT` and fails the case.
async fn run_reader_never_writes(harness: &dyn ProviderHarness) -> Result<(), Box<dyn std::error::Error>> {
    let job_code = JobCode::new("read_only_job");
    let cancel_token = CancellationToken::new();
    for codec in CODECS {
        let state_prefix = build_state_prefix("read-only", codec);
        let writer = build_state_writer(harness, &state_prefix, codec).await?;
        persist_completed_iterations(writer.as_ref(), &job_code, 1..=2).await?;
        let metrics = Arc::new(CountingMetrics::default());
        let reader = build_reader(harness, &state_prefix, Arc::clone(&metrics) as Arc<dyn MetricsSink>).await?;

        let job_listings = reader.list_jobs(&cancel_token).await?;
        let iterations = reader.list_iterations(&job_code, &cancel_token).await?;
        let mut runs = Vec::with_capacity(iterations.len());
        for iteration in &iterations {
            runs.push(reader.read_iteration(&job_code, iteration, &cancel_token).await?);
        }

        assert_eq!(job_listings.len(), 1, "{} {codec:?}", harness.provider_name());
        assert_eq!(
            runs.iter().filter(|run| run.is_some()).count(),
            2,
            "{} {codec:?}: both stored iterations were read",
            harness.provider_name()
        );
        assert_eq!(
            metrics.storage_operations_of("PUT"),
            0,
            "{} {codec:?}",
            harness.provider_name()
        );
        assert_eq!(
            metrics.storage_operations_of("DELETE"),
            0,
            "{} {codec:?}",
            harness.provider_name()
        );
        assert_eq!(
            metrics.storage_operations_total(),
            metrics.storage_operations_of("LIST") + metrics.storage_operations_of("GET"),
            "{} {codec:?}: a listing and a read are all a reader sends",
            harness.provider_name()
        );
    }

    Ok(())
}

#[cfg(feature = "storage-s3")]
mod on_s3 {
    use super::{
        run_an_iteration_stored_by_both_codecs_is_listed_once_for_each,
        run_listing_a_prefix_or_a_job_without_state_is_empty, run_listing_skips_keys_that_are_not_state_objects,
        run_read_of_an_iteration_cleaned_up_after_listing_is_none, run_reader_lists_a_jobs_iterations_newest_first,
        run_reader_lists_every_job_with_its_iterations, run_reader_never_writes,
        run_reader_reads_a_completed_run_with_its_tasks, run_reader_reads_back_every_setting_a_task_was_defined_with,
        run_reader_refuses_a_missing_bucket_and_creates_none, run_reader_reports_a_retrying_task,
        run_reader_reports_an_expired_deadline, run_reader_returns_definition_baggage_merged_under_execution_baggage,
    };
    use crate::tests::common::provider_harness::S3ProviderHarness;

    #[tokio::test]
    async fn reader_lists_every_job_with_its_iterations_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_lists_every_job_with_its_iterations(&S3ProviderHarness::shared().await?).await
    }

    #[tokio::test]
    async fn reader_lists_a_jobs_iterations_newest_first_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_lists_a_jobs_iterations_newest_first(&S3ProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reader_reads_a_completed_run_with_its_tasks_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_reads_a_completed_run_with_its_tasks(&S3ProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reader_reads_back_every_setting_a_task_was_defined_with_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_reads_back_every_setting_a_task_was_defined_with(&S3ProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reader_returns_definition_baggage_merged_under_execution_baggage_on_s3()
    -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_returns_definition_baggage_merged_under_execution_baggage(&S3ProviderHarness::shared().await?).await
    }

    #[tokio::test]
    async fn listing_a_prefix_or_a_job_without_state_is_empty_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_listing_a_prefix_or_a_job_without_state_is_empty(&S3ProviderHarness::shared().await?).await
    }

    #[tokio::test]
    async fn an_iteration_stored_by_both_codecs_is_listed_once_for_each_on_s3() -> Result<(), Box<dyn std::error::Error>>
    {
        crate::tests::common::init_tracing();
        run_an_iteration_stored_by_both_codecs_is_listed_once_for_each(&S3ProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reader_reports_a_retrying_task_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_reports_a_retrying_task(&S3ProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reader_reports_an_expired_deadline_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_reports_an_expired_deadline(&S3ProviderHarness::shared().await?).await
    }

    #[tokio::test]
    async fn read_of_an_iteration_cleaned_up_after_listing_is_none_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_read_of_an_iteration_cleaned_up_after_listing_is_none(&S3ProviderHarness::shared().await?).await
    }

    #[tokio::test]
    async fn listing_skips_keys_that_are_not_state_objects_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_listing_skips_keys_that_are_not_state_objects(&S3ProviderHarness::shared().await?).await
    }

    #[tokio::test]
    async fn reader_refuses_a_missing_bucket_and_creates_none_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_refuses_a_missing_bucket_and_creates_none(&S3ProviderHarness::shared().await?).await
    }

    #[tokio::test]
    async fn reader_never_writes_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_never_writes(&S3ProviderHarness::shared().await?).await
    }
}

#[cfg(feature = "storage-azure")]
mod on_azure {
    use super::{
        run_an_iteration_stored_by_both_codecs_is_listed_once_for_each,
        run_listing_a_prefix_or_a_job_without_state_is_empty, run_listing_skips_keys_that_are_not_state_objects,
        run_read_of_an_iteration_cleaned_up_after_listing_is_none, run_reader_lists_a_jobs_iterations_newest_first,
        run_reader_lists_every_job_with_its_iterations, run_reader_never_writes,
        run_reader_reads_a_completed_run_with_its_tasks, run_reader_reads_back_every_setting_a_task_was_defined_with,
        run_reader_refuses_a_missing_bucket_and_creates_none, run_reader_reports_a_retrying_task,
        run_reader_reports_an_expired_deadline, run_reader_returns_definition_baggage_merged_under_execution_baggage,
    };
    use crate::tests::common::provider_harness::AzureProviderHarness;

    #[tokio::test]
    async fn reader_lists_every_job_with_its_iterations_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_lists_every_job_with_its_iterations(&AzureProviderHarness::shared().await?).await
    }

    #[tokio::test]
    async fn reader_lists_a_jobs_iterations_newest_first_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_lists_a_jobs_iterations_newest_first(&AzureProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reader_reads_a_completed_run_with_its_tasks_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_reads_a_completed_run_with_its_tasks(&AzureProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reader_reads_back_every_setting_a_task_was_defined_with_on_azure() -> Result<(), Box<dyn std::error::Error>>
    {
        crate::tests::common::init_tracing();
        run_reader_reads_back_every_setting_a_task_was_defined_with(&AzureProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reader_returns_definition_baggage_merged_under_execution_baggage_on_azure()
    -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_returns_definition_baggage_merged_under_execution_baggage(&AzureProviderHarness::shared().await?)
            .await
    }

    #[tokio::test]
    async fn listing_a_prefix_or_a_job_without_state_is_empty_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_listing_a_prefix_or_a_job_without_state_is_empty(&AzureProviderHarness::shared().await?).await
    }

    #[tokio::test]
    async fn an_iteration_stored_by_both_codecs_is_listed_once_for_each_on_azure()
    -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_an_iteration_stored_by_both_codecs_is_listed_once_for_each(&AzureProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reader_reports_a_retrying_task_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_reports_a_retrying_task(&AzureProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reader_reports_an_expired_deadline_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_reports_an_expired_deadline(&AzureProviderHarness::shared().await?).await
    }

    #[tokio::test]
    async fn read_of_an_iteration_cleaned_up_after_listing_is_none_on_azure() -> Result<(), Box<dyn std::error::Error>>
    {
        crate::tests::common::init_tracing();
        run_read_of_an_iteration_cleaned_up_after_listing_is_none(&AzureProviderHarness::shared().await?).await
    }

    #[tokio::test]
    async fn listing_skips_keys_that_are_not_state_objects_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_listing_skips_keys_that_are_not_state_objects(&AzureProviderHarness::shared().await?).await
    }

    #[tokio::test]
    async fn reader_refuses_a_missing_bucket_and_creates_none_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_refuses_a_missing_bucket_and_creates_none(&AzureProviderHarness::shared().await?).await
    }

    #[tokio::test]
    async fn reader_never_writes_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_never_writes(&AzureProviderHarness::shared().await?).await
    }
}

#[cfg(feature = "storage-gcs")]
mod on_gcs {
    use super::{
        run_an_iteration_stored_by_both_codecs_is_listed_once_for_each,
        run_listing_a_prefix_or_a_job_without_state_is_empty, run_listing_skips_keys_that_are_not_state_objects,
        run_read_of_an_iteration_cleaned_up_after_listing_is_none, run_reader_lists_a_jobs_iterations_newest_first,
        run_reader_lists_every_job_with_its_iterations, run_reader_never_writes,
        run_reader_reads_a_completed_run_with_its_tasks, run_reader_reads_back_every_setting_a_task_was_defined_with,
        run_reader_refuses_a_missing_bucket_and_creates_none, run_reader_reports_a_retrying_task,
        run_reader_reports_an_expired_deadline, run_reader_returns_definition_baggage_merged_under_execution_baggage,
    };
    use crate::tests::common::provider_harness::GcsProviderHarness;

    #[tokio::test]
    async fn reader_lists_every_job_with_its_iterations_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_lists_every_job_with_its_iterations(&GcsProviderHarness::shared().await?).await
    }

    #[tokio::test]
    async fn reader_lists_a_jobs_iterations_newest_first_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_lists_a_jobs_iterations_newest_first(&GcsProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reader_reads_a_completed_run_with_its_tasks_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_reads_a_completed_run_with_its_tasks(&GcsProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reader_reads_back_every_setting_a_task_was_defined_with_on_gcs() -> Result<(), Box<dyn std::error::Error>>
    {
        crate::tests::common::init_tracing();
        run_reader_reads_back_every_setting_a_task_was_defined_with(&GcsProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reader_returns_definition_baggage_merged_under_execution_baggage_on_gcs()
    -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_returns_definition_baggage_merged_under_execution_baggage(&GcsProviderHarness::shared().await?).await
    }

    #[tokio::test]
    async fn listing_a_prefix_or_a_job_without_state_is_empty_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_listing_a_prefix_or_a_job_without_state_is_empty(&GcsProviderHarness::shared().await?).await
    }

    #[tokio::test]
    async fn an_iteration_stored_by_both_codecs_is_listed_once_for_each_on_gcs()
    -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_an_iteration_stored_by_both_codecs_is_listed_once_for_each(&GcsProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reader_reports_a_retrying_task_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_reports_a_retrying_task(&GcsProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reader_reports_an_expired_deadline_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_reports_an_expired_deadline(&GcsProviderHarness::shared().await?).await
    }

    #[tokio::test]
    async fn read_of_an_iteration_cleaned_up_after_listing_is_none_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_read_of_an_iteration_cleaned_up_after_listing_is_none(&GcsProviderHarness::shared().await?).await
    }

    #[tokio::test]
    async fn listing_skips_keys_that_are_not_state_objects_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_listing_skips_keys_that_are_not_state_objects(&GcsProviderHarness::shared().await?).await
    }

    #[tokio::test]
    async fn reader_refuses_a_missing_bucket_and_creates_none_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_refuses_a_missing_bucket_and_creates_none(&GcsProviderHarness::shared().await?).await
    }

    #[tokio::test]
    async fn reader_never_writes_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_never_writes(&GcsProviderHarness::shared().await?).await
    }
}
