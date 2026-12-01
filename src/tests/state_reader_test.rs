//! What the reader of the stored state lists and reads, against the state workers really wrote.
//!
//! Every case that reads state runs once per codec, under a state prefix of its own: the reader
//! decodes each object by the codec its key names, and it is built from a configuration naming JSON
//! whatever the state was written with, so the CBOR run is also the case where the configuration's
//! codec would be the wrong one.

use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU32, Ordering},
};
use std::time::Duration;

use chrono::{TimeDelta, Utc};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use super::common::counting_metrics::CountingMetrics;
use super::common::manager_env::ManagerEnv;
use super::common::provider_harness::{ProviderHarness, ProviderStorageRequest};
use super::common::waiting::wait_until;
use super::common::{UnusedJobRegistry, persist_completed_iterations};
use crate::core::error::Error;
use crate::core::job::{JobCode, JobDefinition, JobDefinitionId, JobStatus, TaskLimits};
use crate::core::registry::JobRegistry;
use crate::core::task::{TaskCode, TaskCondition, TaskDefinition, TaskStatus};
use crate::execution::executor::{TaskExecutor, TaskOutcome, task_fn};
use crate::execution::jobs_manager::JobsManagerConfig;
use crate::infra::metrics::{MetricsSink, NoopMetrics};
use crate::storage::reader::{IterationListing, JobListing, JobRun, JobStateReader};
use crate::storage::state_codec::JobStateCodecKind;
use crate::storage::{JobDefinitionRegistry, Storage};

/// Both codecs a state object can be written with.
const CODECS: [JobStateCodecKind; 2] = [JobStateCodecKind::Json, JobStateCodecKind::Cbor];

/// Deadline of the tasks a pool runs below: far longer than any case waits, so no deadline passes
/// while a case reads, and the moment a verdict is judged at is the one the case names.
const TASK_TIMEOUT: Duration = Duration::from_secs(30);

/// What the executors below complete their tasks with.
const TASK_OUTPUT: &[u8] = b"done";

/// Container neither the harness nor the case creates.
const ABSENT_CONTAINER_NAME: &str = "state-reader-absent";

/// Prefix the state of one codec is kept under, so the two runs of a case never meet.
fn build_state_prefix(scenario: &str, codec: JobStateCodecKind) -> String {
    format!("{scenario}-{}", format!("{codec:?}").to_lowercase())
}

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

/// The reader under test over `state_prefix`, its requests reported to `metrics`.
///
/// Configured with JSON whatever the state was written with - see the module comment - and with a
/// registry that refuses every lookup, because a reader has no job definitions to look up.
async fn build_reader(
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

fn collect_iter_nums(iterations: &[IterationListing]) -> Vec<u64> {
    iterations.iter().map(IterationListing::iter_num).collect()
}

/// One iteration of a job whose tasks are `task_defs`, each run by `executor`.
fn build_job_definition(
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
/// One worker is what makes the states below reachable at all: a second would take over the task
/// the expired-lease case holds, and start the retry the retrying case stops short of.
async fn start_pool(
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
            scheduler_config: super::common::build_poll_schedule_config(Duration::from_millis(20), Duration::ZERO),
            ..Default::default()
        },
        job_registry,
        vec![job_def],
        metrics,
    )
}

/// The newest iteration of `job_code`, read whole: the one listing and the one read a console makes
/// for a run page.
async fn read_newest_iteration(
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
            .iter()
            .map(|task| {
                (
                    task.code().as_str(),
                    task.status().clone(),
                    task.condition(now),
                    task.output(),
                )
            })
            .collect::<Vec<_>>();
        tasks.sort_by_key(|(task_code, ..)| *task_code);
        assert_eq!(
            tasks,
            vec![
                ("first", TaskStatus::Completed, TaskCondition::Completed, TASK_OUTPUT),
                ("second", TaskStatus::Completed, TaskCondition::Completed, TASK_OUTPUT),
            ],
            "{} {codec:?}",
            harness.provider_name()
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

        let [task] = run.tasks() else {
            return Err(format!("one task was planned, read {}", run.tasks().len()).into());
        };
        assert_eq!(
            task.status(),
            &TaskStatus::Failed,
            "{} {codec:?}: the read must find the refusal rather than the retry",
            harness.provider_name()
        );
        assert_eq!(task.attempt(), 1, "{} {codec:?}", harness.provider_name());
        assert_eq!(
            task.condition(Utc::now()),
            TaskCondition::RetryPending { attempts_left: 2 },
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

/// A task whose executor holds it reads as running up to its deadline and as a lease any worker may
/// take over past it. The read is made while the executor still holds the task, so the state is the
/// one its start stored; the verdict is judged at moments the case names, since a verdict reads no
/// clock.
async fn run_reader_reports_an_expired_lease(harness: &dyn ProviderHarness) -> Result<(), Box<dyn std::error::Error>> {
    let job_code = JobCode::new("expired_lease_job");
    for codec in CODECS {
        let state_prefix = build_state_prefix("expired-lease", codec);
        let has_started = Arc::new(AtomicBool::new(false));
        let release = Arc::new(Notify::new());
        let has_started_for_executor = Arc::clone(&has_started);
        let release_for_executor = Arc::clone(&release);
        // Ignores its token on purpose: an executor that outlives its deadline is what leaves a
        // started task behind a lease that has run out.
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

        let [task] = run.tasks() else {
            return Err(format!("one task was planned, read {}", run.tasks().len()).into());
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
            task.condition(deadline_at),
            TaskCondition::Running,
            "{} {codec:?}: a deadline still holds at the instant it names",
            harness.provider_name()
        );
        assert_eq!(
            task.condition(deadline_at + TimeDelta::milliseconds(1)),
            TaskCondition::LeaseExpired,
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

    // Taken as text at once: the boxed error is not `Send`, and the case awaits again below.
    let Some(error) = harness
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
        .map(|error| error.to_string())
    else {
        return Err(format!(
            "{}: a reader was built over a missing container",
            harness.provider_name()
        )
        .into());
    };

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
        run_listing_skips_keys_that_are_not_state_objects, run_read_of_an_iteration_cleaned_up_after_listing_is_none,
        run_reader_lists_a_jobs_iterations_newest_first, run_reader_lists_every_job_with_its_iterations,
        run_reader_never_writes, run_reader_reads_a_completed_run_with_its_tasks,
        run_reader_refuses_a_missing_bucket_and_creates_none, run_reader_reports_a_retrying_task,
        run_reader_reports_an_expired_lease,
    };
    use crate::tests::common::provider_harness::S3ProviderHarness;

    #[tokio::test]
    async fn reader_lists_every_job_with_its_iterations_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_lists_every_job_with_its_iterations(&S3ProviderHarness::start().await?).await
    }

    #[tokio::test]
    async fn reader_lists_a_jobs_iterations_newest_first_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_lists_a_jobs_iterations_newest_first(&S3ProviderHarness::start().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reader_reads_a_completed_run_with_its_tasks_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_reads_a_completed_run_with_its_tasks(&S3ProviderHarness::start().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reader_reports_a_retrying_task_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_reports_a_retrying_task(&S3ProviderHarness::start().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reader_reports_an_expired_lease_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_reports_an_expired_lease(&S3ProviderHarness::start().await?).await
    }

    #[tokio::test]
    async fn read_of_an_iteration_cleaned_up_after_listing_is_none_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_read_of_an_iteration_cleaned_up_after_listing_is_none(&S3ProviderHarness::start().await?).await
    }

    #[tokio::test]
    async fn listing_skips_keys_that_are_not_state_objects_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_listing_skips_keys_that_are_not_state_objects(&S3ProviderHarness::start().await?).await
    }

    #[tokio::test]
    async fn reader_refuses_a_missing_bucket_and_creates_none_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_refuses_a_missing_bucket_and_creates_none(&S3ProviderHarness::start().await?).await
    }

    #[tokio::test]
    async fn reader_never_writes_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_never_writes(&S3ProviderHarness::start().await?).await
    }
}

#[cfg(feature = "storage-azure")]
mod on_azure {
    use super::{
        run_listing_skips_keys_that_are_not_state_objects, run_read_of_an_iteration_cleaned_up_after_listing_is_none,
        run_reader_lists_a_jobs_iterations_newest_first, run_reader_lists_every_job_with_its_iterations,
        run_reader_never_writes, run_reader_reads_a_completed_run_with_its_tasks,
        run_reader_refuses_a_missing_bucket_and_creates_none, run_reader_reports_a_retrying_task,
        run_reader_reports_an_expired_lease,
    };
    use crate::tests::common::provider_harness::AzureProviderHarness;

    #[tokio::test]
    async fn reader_lists_every_job_with_its_iterations_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_lists_every_job_with_its_iterations(&AzureProviderHarness::start().await?).await
    }

    #[tokio::test]
    async fn reader_lists_a_jobs_iterations_newest_first_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_lists_a_jobs_iterations_newest_first(&AzureProviderHarness::start().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reader_reads_a_completed_run_with_its_tasks_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_reads_a_completed_run_with_its_tasks(&AzureProviderHarness::start().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reader_reports_a_retrying_task_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_reports_a_retrying_task(&AzureProviderHarness::start().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reader_reports_an_expired_lease_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_reports_an_expired_lease(&AzureProviderHarness::start().await?).await
    }

    #[tokio::test]
    async fn read_of_an_iteration_cleaned_up_after_listing_is_none_on_azure() -> Result<(), Box<dyn std::error::Error>>
    {
        crate::tests::common::init_tracing();
        run_read_of_an_iteration_cleaned_up_after_listing_is_none(&AzureProviderHarness::start().await?).await
    }

    #[tokio::test]
    async fn listing_skips_keys_that_are_not_state_objects_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_listing_skips_keys_that_are_not_state_objects(&AzureProviderHarness::start().await?).await
    }

    #[tokio::test]
    async fn reader_refuses_a_missing_bucket_and_creates_none_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_refuses_a_missing_bucket_and_creates_none(&AzureProviderHarness::start().await?).await
    }

    #[tokio::test]
    async fn reader_never_writes_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_never_writes(&AzureProviderHarness::start().await?).await
    }
}

#[cfg(feature = "storage-gcs")]
mod on_gcs {
    use super::{
        run_listing_skips_keys_that_are_not_state_objects, run_read_of_an_iteration_cleaned_up_after_listing_is_none,
        run_reader_lists_a_jobs_iterations_newest_first, run_reader_lists_every_job_with_its_iterations,
        run_reader_never_writes, run_reader_reads_a_completed_run_with_its_tasks,
        run_reader_refuses_a_missing_bucket_and_creates_none, run_reader_reports_a_retrying_task,
        run_reader_reports_an_expired_lease,
    };
    use crate::tests::common::provider_harness::GcsProviderHarness;

    #[tokio::test]
    async fn reader_lists_every_job_with_its_iterations_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_lists_every_job_with_its_iterations(&GcsProviderHarness::start().await?).await
    }

    #[tokio::test]
    async fn reader_lists_a_jobs_iterations_newest_first_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_lists_a_jobs_iterations_newest_first(&GcsProviderHarness::start().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reader_reads_a_completed_run_with_its_tasks_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_reads_a_completed_run_with_its_tasks(&GcsProviderHarness::start().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reader_reports_a_retrying_task_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_reports_a_retrying_task(&GcsProviderHarness::start().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reader_reports_an_expired_lease_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_reports_an_expired_lease(&GcsProviderHarness::start().await?).await
    }

    #[tokio::test]
    async fn read_of_an_iteration_cleaned_up_after_listing_is_none_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_read_of_an_iteration_cleaned_up_after_listing_is_none(&GcsProviderHarness::start().await?).await
    }

    #[tokio::test]
    async fn listing_skips_keys_that_are_not_state_objects_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_listing_skips_keys_that_are_not_state_objects(&GcsProviderHarness::start().await?).await
    }

    #[tokio::test]
    async fn reader_refuses_a_missing_bucket_and_creates_none_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_refuses_a_missing_bucket_and_creates_none(&GcsProviderHarness::start().await?).await
    }

    #[tokio::test]
    async fn reader_never_writes_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_reader_never_writes(&GcsProviderHarness::start().await?).await
    }
}
