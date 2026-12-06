//! The baggage of a task - what its definition carried, what the pool's start hook began each
//! execution with and what its executor added - read back through the reader of the stored state,
//! once per codec.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::{Notify, mpsc};
use tokio_util::sync::CancellationToken;

use super::common::provider_harness::ProviderHarness;
use super::common::storage_wrapper::ContendedSave;
use super::common::stored_run::{
    CODECS, StartNamingHook, build_job_definition, build_reader, build_state_prefix, read_newest_iteration,
    start_contended_pool, start_pool, start_pool_with_task_hook,
};
use super::common::waiting::wait_until;
use crate::core::baggage::{Baggage, BaggageError};
use crate::core::error::Error;
use crate::core::job::{JobCode, JobDefinition, JobDefinitionId, TaskLimits};
use crate::core::task::{SkipCause, TaskCode, TaskDefinition, TaskRetry, TaskStatus};
use crate::execution::executor::{TaskOutcome, TaskResult, task_fn};
use crate::execution::task_context::TaskContext;
use crate::execution::task_hook::{TaskHook, TaskStartContext};
use crate::infra::metrics::NoopMetrics;
use crate::storage::reader::{IterationListing, TaskRun};
use crate::storage::state_codec::JobStateCodecKind;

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

impl TaskHook for AttemptCountingHook {
    fn collect_start_baggage(&self, _task: &TaskStartContext<'_>) -> Baggage {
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

impl TaskHook for SpanRecordingHook {
    fn collect_start_baggage(&self, task: &TaskStartContext<'_>) -> Baggage {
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
        let mut manager_env = start_pool_with_task_hook(
            harness,
            &state_prefix,
            codec,
            job_def,
            Arc::clone(&hook) as Arc<dyn TaskHook>,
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

        let tasks = run.tasks().collect::<Vec<_>>();

        let [task] = tasks.as_slice() else {
            return Err(format!("one task was planned, read {}", tasks.len()).into());
        };
        assert_eq!(
            task.status(),
            &TaskStatus::Started,
            "{} {codec:?}: the read must find the state the start stored",
            harness.provider_name()
        );
        assert_eq!(
            task.baggage(),
            build_entries(&[("started", "held/1")]),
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
        let mut manager_env = start_pool_with_task_hook(
            harness,
            &state_prefix,
            codec,
            job_def,
            Arc::clone(&hook) as Arc<dyn TaskHook>,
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
        let tasks = run.tasks().collect::<Vec<_>>();
        let [task] = tasks.as_slice() else {
            return Err(format!("one task was planned, read {}", tasks.len()).into());
        };
        assert_eq!(
            (task.status(), task.attempt()),
            (&TaskStatus::Completed, 2),
            "{} {codec:?}: the retry must have completed the task",
            harness.provider_name()
        );
        assert_eq!(
            task.baggage(),
            build_entries(&[("attempt", "2")]),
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

        let tasks = run.tasks().collect::<Vec<_>>();

        let [task] = tasks.as_slice() else {
            return Err(format!("one task was planned, read {}", tasks.len()).into());
        };
        assert_eq!(
            task.status(),
            &TaskStatus::Completed,
            "{} {codec:?}: the task must have been executed",
            harness.provider_name()
        );
        assert_eq!(task.baggage(), BTreeMap::new(), "{} {codec:?}", harness.provider_name());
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
        let mut manager_env = start_pool_with_task_hook(
            harness,
            &state_prefix,
            codec,
            job_def,
            Arc::clone(&hook) as Arc<dyn TaskHook>,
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

/// The map the reader returns for a task holding `entries`, for an expectation stated entry by entry.
fn build_entries(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
    entries
        .iter()
        .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
        .collect()
}

/// A baggage of `entries`, held to the limits a consumer's baggage is held to.
fn build_baggage(entries: &[(&str, &str)]) -> Result<Baggage, BaggageError> {
    Baggage::try_from(build_entries(entries))
}

/// Runs `job_def`, whose one iteration plans one task, to its end on a pool whose starts a
/// [`StartNamingHook`] names, and reads that task back.
async fn run_the_only_task_to_its_end(
    harness: &dyn ProviderHarness,
    state_prefix: &str,
    codec: JobStateCodecKind,
    job_def: JobDefinition,
) -> Result<TaskRun, Box<dyn std::error::Error>> {
    let job_code = job_def.code().clone();
    let mut manager_env = start_pool_with_task_hook(
        harness,
        state_prefix,
        codec,
        job_def,
        Arc::new(StartNamingHook::default()),
    )
    .await?;
    manager_env.wait_for_all_jobs_completion(COMPLETION_TIMEOUT).await?;
    manager_env.stop().await;
    let reader = build_reader(harness, state_prefix, Arc::new(NoopMetrics)).await?;

    let run = read_newest_iteration(&reader, &job_code).await?;

    let tasks = run.tasks().collect::<Vec<_>>();

    let [task] = tasks.as_slice() else {
        return Err(format!("one task was planned, read {}", tasks.len()).into());
    };
    Ok((*task).clone())
}

/// How the executor of [`run_executor_baggage_is_saved_with_the_write_ending_its_execution`] ends
/// an execution after adding to its baggage.
#[derive(Debug, Clone, Copy)]
enum ExecutionEnding {
    Completion,
    /// The executor completes its own task through its handle, then returns
    /// [`TaskOutcome::Deferred`].
    DeferredCompletion,
    Failure,
    SkippedBranch,
    TerminalFailure,
}

impl ExecutionEnding {
    /// The entry the executor adds before it ends.
    const fn executor_entry(self) -> (&'static str, &'static str) {
        match self {
            Self::Completion | Self::DeferredCompletion => ("snapshot", "7"),
            Self::Failure | Self::SkippedBranch | Self::TerminalFailure => ("seen", "1"),
        }
    }

    fn end_execution(self, ctx: &TaskContext) -> TaskResult {
        match self {
            Self::Completion => Ok(TaskOutcome::Completed(Vec::new())),
            Self::DeferredCompletion => {
                ctx.job().complete_task(ctx.task().id(), Vec::new())?;
                Ok(TaskOutcome::Deferred)
            }
            Self::Failure => Err(Error::Other("refused on purpose".to_string()).into()),
            Self::SkippedBranch => Ok(TaskOutcome::SkippedBranch("branch is pointless".to_string())),
            Self::TerminalFailure => Ok(TaskOutcome::TerminallyFailed("refused for good".to_string())),
        }
    }

    /// The status the write ending the execution leaves the task in, and whether that write allows
    /// a retry - which is what tells the two refusals apart.
    const fn task_resolution(self) -> (TaskStatus, TaskRetry) {
        match self {
            Self::Completion | Self::DeferredCompletion => (TaskStatus::Completed, TaskRetry::WhileBudgetLasts),
            Self::Failure => (TaskStatus::Failed, TaskRetry::WhileBudgetLasts),
            Self::SkippedBranch => (
                TaskStatus::Skipped(SkipCause::ExecutorDecision),
                TaskRetry::WhileBudgetLasts,
            ),
            Self::TerminalFailure => (TaskStatus::Failed, TaskRetry::Never),
        }
    }

    const fn scenario(self) -> &'static str {
        match self {
            Self::Completion => "executor-baggage-completion",
            Self::DeferredCompletion => "executor-baggage-deferred-completion",
            Self::Failure => "executor-baggage-failure",
            Self::SkippedBranch => "executor-baggage-skipped-branch",
            Self::TerminalFailure => "executor-baggage-terminal-failure",
        }
    }
}

/// What the executor adds rides the write that ends its execution, next to what the start hook
/// began the execution with, however the execution ends.
///
/// The task has one attempt, so the state read is the one that write left: a refusal starts no
/// retry, whose start would drop the baggage again.
async fn run_executor_baggage_is_saved_with_the_write_ending_its_execution(
    harness: &dyn ProviderHarness,
    ending: ExecutionEnding,
) -> Result<(), Box<dyn std::error::Error>> {
    let job_code = JobCode::new("executor_baggage_job");
    let (key, value) = ending.executor_entry();
    let executor = task_fn(move |ctx| async move {
        ctx.extend_task_baggage(build_baggage(&[(key, value)])?)?;
        ending.end_execution(&ctx)
    });
    for codec in CODECS {
        let state_prefix = build_state_prefix(ending.scenario(), codec);
        let job_def = build_job_definition(
            &job_code,
            vec![TaskDefinition::new(TaskCode::new("ending"), TASK_TIMEOUT).with_max_attempts(1)],
            &executor,
        )?;

        let task = run_the_only_task_to_its_end(harness, &state_prefix, codec, job_def).await?;

        assert_eq!(
            (task.status().clone(), task.retry()),
            ending.task_resolution(),
            "{} {codec:?} {ending:?}: the execution must have ended as its executor decided",
            harness.provider_name()
        );
        assert_eq!(
            task.baggage(),
            build_entries(&[("started", "ending/1"), (key, value)]),
            "{} {codec:?} {ending:?}",
            harness.provider_name()
        );
    }

    Ok(())
}

/// A shutdown while the executor runs saves nothing of that execution, so what the executor added
/// never reaches the store: the task stays as its start saved it.
async fn run_a_cancelled_execution_saves_no_baggage(
    harness: &dyn ProviderHarness,
) -> Result<(), Box<dyn std::error::Error>> {
    let job_code = JobCode::new("cancelled_baggage_job");
    for codec in CODECS {
        let state_prefix = build_state_prefix("cancelled-baggage", codec);
        let is_executing = Arc::new(AtomicBool::new(false));
        let is_executing_for_executor = Arc::clone(&is_executing);
        let executor = task_fn(move |ctx| {
            let is_executing = Arc::clone(&is_executing_for_executor);
            async move {
                ctx.extend_task_baggage(build_baggage(&[("seen", "1")])?)?;
                is_executing.store(true, Ordering::SeqCst);
                ctx.cancel_token().cancelled().await;
                Ok(TaskOutcome::Cancelled)
            }
        });
        let job_def = build_job_definition(
            &job_code,
            vec![TaskDefinition::new(TaskCode::new("held"), TASK_TIMEOUT)],
            &executor,
        )?;
        let mut manager_env = start_pool_with_task_hook(
            harness,
            &state_prefix,
            codec,
            job_def,
            Arc::new(StartNamingHook::default()),
        )
        .await?;
        wait_until(
            || is_executing.load(Ordering::SeqCst),
            "the executor adds to its baggage",
        )
        .await?;

        manager_env.stop().await;

        let reader = build_reader(harness, &state_prefix, Arc::new(NoopMetrics)).await?;
        let run = read_newest_iteration(&reader, &job_code).await?;
        let tasks = run.tasks().collect::<Vec<_>>();
        let [task] = tasks.as_slice() else {
            return Err(format!("one task was planned, read {}", tasks.len()).into());
        };
        assert_eq!(
            task.status(),
            &TaskStatus::Started,
            "{} {codec:?}: no write may have ended the cancelled execution",
            harness.provider_name()
        );
        assert_eq!(
            task.baggage(),
            build_entries(&[("started", "held/1")]),
            "{} {codec:?}",
            harness.provider_name()
        );
    }

    Ok(())
}

/// A context the executor let outlive its call refuses to add to the baggage, as its handle refuses
/// every other call: the worker has saved the execution by then, and the entry would be lost.
///
/// The background task is parked until the iteration is over, so the call is made on a handle
/// already closed by construction rather than by timing.
async fn run_a_closed_handle_refuses_baggage(harness: &dyn ProviderHarness) -> Result<(), Box<dyn std::error::Error>> {
    let job_code = JobCode::new("closed_handle_baggage_job");
    for codec in CODECS {
        let state_prefix = build_state_prefix("closed-handle-baggage", codec);
        let release = Arc::new(Notify::new());
        let release_for_executor = Arc::clone(&release);
        let (late_call_reports, mut late_call_receiver) = mpsc::channel::<Result<(), Error>>(1);
        let executor = task_fn(move |ctx| {
            let release = Arc::clone(&release_for_executor);
            let late_call_reports = late_call_reports.clone();
            async move {
                let late_baggage = build_baggage(&[("late", "1")])?;
                tokio::spawn(async move {
                    release.notified().await;
                    let _ = late_call_reports.send(ctx.extend_task_baggage(late_baggage)).await;
                });
                Ok(TaskOutcome::Completed(Vec::new()))
            }
        });
        let job_def = build_job_definition(
            &job_code,
            vec![TaskDefinition::new(TaskCode::new("escaping"), TASK_TIMEOUT)],
            &executor,
        )?;
        let mut manager_env = start_pool_with_task_hook(
            harness,
            &state_prefix,
            codec,
            job_def,
            Arc::new(StartNamingHook::default()),
        )
        .await?;
        manager_env.wait_for_all_jobs_completion(COMPLETION_TIMEOUT).await?;

        release.notify_one();
        let late_call = tokio::time::timeout(COMPLETION_TIMEOUT, late_call_receiver.recv())
            .await?
            .ok_or("the background task must report its late call")?;
        manager_env.stop().await;

        let late_call_error = late_call.expect_err("a handle that outlived its call must refuse the entry");
        assert!(
            matches!(late_call_error, Error::Other(_)) && !late_call_error.is_retryable(),
            "{} {codec:?}: {late_call_error:?}",
            harness.provider_name()
        );
        let reader = build_reader(harness, &state_prefix, Arc::new(NoopMetrics)).await?;
        let run = read_newest_iteration(&reader, &job_code).await?;
        let tasks = run.tasks().collect::<Vec<_>>();
        let [task] = tasks.as_slice() else {
            return Err(format!("one task was planned, read {}", tasks.len()).into());
        };
        assert_eq!(
            task.baggage(),
            build_entries(&[("started", "escaping/1")]),
            "{} {codec:?}",
            harness.provider_name()
        );
    }

    Ok(())
}

/// An extension that would take the execution baggage past the total is refused to the executor
/// whole: none of its entries is kept, though each would have fitted alone. The extension before it
/// is kept, and the execution still ends as its executor decides.
async fn run_an_extension_past_the_total_is_refused_to_the_executor(
    harness: &dyn ProviderHarness,
) -> Result<(), Box<dyn std::error::Error>> {
    let job_code = JobCode::new("oversized_baggage_job");
    let value_at_limit = "v".repeat(256);
    // 5 entries of a longest key and a longest value: 1920 bytes, a baggage of its own, which the
    // 282 bytes of the start entry and the entry at the limit take past the total of 2048.
    let keys_past_total: Vec<String> = (0..5).map(|position| format!("{position:0>128}")).collect();
    let entries_past_total: Vec<(&str, &str)> = keys_past_total
        .iter()
        .map(|key| (key.as_str(), value_at_limit.as_str()))
        .collect();
    for codec in CODECS {
        let state_prefix = build_state_prefix("oversized-baggage", codec);
        let entry_results = Arc::new(Mutex::new(Vec::new()));
        let entry_results_for_executor = Arc::clone(&entry_results);
        let at_limit = build_baggage(&[("at_limit", value_at_limit.as_str())])?;
        let past_total = build_baggage(&entries_past_total)?;
        let executor = task_fn(move |ctx| {
            entry_results_for_executor.lock().extend([
                ctx.extend_task_baggage(at_limit.clone()),
                ctx.extend_task_baggage(past_total.clone()),
            ]);
            async { Ok(TaskOutcome::Completed(Vec::new())) }
        });
        let job_def = build_job_definition(
            &job_code,
            vec![TaskDefinition::new(TaskCode::new("oversized"), TASK_TIMEOUT)],
            &executor,
        )?;

        let task = run_the_only_task_to_its_end(harness, &state_prefix, codec, job_def).await?;

        let entry_results = std::mem::take(&mut *entry_results.lock());
        let [at_limit_result, past_total_result] = entry_results.as_slice() else {
            return Err(format!("one execution makes two extensions, got {entry_results:?}").into());
        };
        assert!(
            at_limit_result.is_ok(),
            "{} {codec:?}: {at_limit_result:?}",
            harness.provider_name()
        );
        assert!(
            matches!(
                past_total_result,
                Err(Error::Baggage(BaggageError::TooLarge { bytes: 2202 }))
            ),
            "{} {codec:?}: {past_total_result:?}",
            harness.provider_name()
        );
        assert_eq!(
            task.status(),
            &TaskStatus::Completed,
            "{} {codec:?}",
            harness.provider_name()
        );
        assert_eq!(
            task.baggage(),
            build_entries(&[("started", "oversized/1"), ("at_limit", &value_at_limit)]),
            "{} {codec:?}",
            harness.provider_name()
        );
    }

    Ok(())
}

/// The executor names the run it belongs to by the two values the reader names a run by: the code
/// of its job and the number of its iteration. The job runs two iterations, so a context answering
/// with one fixed number cannot pass.
async fn run_the_executor_names_its_run(harness: &dyn ProviderHarness) -> Result<(), Box<dyn std::error::Error>> {
    let job_code = JobCode::new("named_run_job");
    for codec in CODECS {
        let state_prefix = build_state_prefix("named-run", codec);
        let named_runs = Arc::new(Mutex::new(Vec::new()));
        let named_runs_for_executor = Arc::clone(&named_runs);
        let executor = task_fn(move |ctx| {
            named_runs_for_executor
                .lock()
                .push((ctx.job_code().clone(), ctx.job_iter_num()));
            async { Ok(TaskOutcome::Completed(Vec::new())) }
        });
        let job_def = build_job_definition(
            &job_code,
            vec![TaskDefinition::new(TaskCode::new("naming"), TASK_TIMEOUT)],
            &executor,
        )?
        .with_max_iterations(2)?;
        let mut manager_env = start_pool(harness, &state_prefix, codec, job_def, Arc::new(NoopMetrics)).await?;
        manager_env.wait_for_all_jobs_completion(COMPLETION_TIMEOUT).await?;
        manager_env.stop().await;
        let reader = build_reader(harness, &state_prefix, Arc::new(NoopMetrics)).await?;

        let iterations = reader.list_iterations(&job_code, &CancellationToken::new()).await?;

        assert_eq!(
            iterations.iter().map(IterationListing::iter_num).collect::<Vec<_>>(),
            vec![2, 1],
            "{} {codec:?}: the reader must list both runs",
            harness.provider_name()
        );
        let mut named_runs = named_runs.lock().clone();
        named_runs.sort_by_key(|(_, iter_num)| *iter_num);
        assert_eq!(
            named_runs,
            vec![(job_code.clone(), 1), (job_code.clone(), 2)],
            "{} {codec:?}: each execution must name the run it ran in",
            harness.provider_name()
        );
    }

    Ok(())
}

/// A start drops what the executor added to the execution before it, not only what a hook returned:
/// with no hook to replace the baggage, a retry whose start is stored holds none of the entries its
/// refused predecessor's failure saved. That the failure does save them is
/// [`run_executor_baggage_is_saved_with_the_write_ending_its_execution`]'s to show.
async fn run_a_retry_does_not_carry_the_executor_baggage_of_the_execution_before(
    harness: &dyn ProviderHarness,
) -> Result<(), Box<dyn std::error::Error>> {
    let job_code = JobCode::new("retry_baggage_job");
    for codec in CODECS {
        let state_prefix = build_state_prefix("retry-baggage", codec);
        let executions = Arc::new(AtomicU32::new(0));
        let is_retry_executing = Arc::new(AtomicBool::new(false));
        let release = Arc::new(Notify::new());
        let executions_for_executor = Arc::clone(&executions);
        let is_retry_executing_for_executor = Arc::clone(&is_retry_executing);
        let release_for_executor = Arc::clone(&release);
        let executor = task_fn(move |ctx| {
            let executions = Arc::clone(&executions_for_executor);
            let is_retry_executing = Arc::clone(&is_retry_executing_for_executor);
            let release = Arc::clone(&release_for_executor);
            async move {
                if executions.fetch_add(1, Ordering::SeqCst) == 0 {
                    ctx.extend_task_baggage(build_baggage(&[("first_execution", "1")])?)?;
                    return Err(Error::Other("refused on purpose".to_string()).into());
                }
                is_retry_executing.store(true, Ordering::SeqCst);
                release.notified().await;
                Ok(TaskOutcome::Completed(Vec::new()))
            }
        });
        let job_def = build_job_definition(
            &job_code,
            vec![TaskDefinition::new(TaskCode::new("retried"), TASK_TIMEOUT).with_max_attempts(2)],
            &executor,
        )?;
        let mut manager_env = start_pool(harness, &state_prefix, codec, job_def, Arc::new(NoopMetrics)).await?;
        wait_until(|| is_retry_executing.load(Ordering::SeqCst), "the retry runs").await?;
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
            (task.status(), task.attempt()),
            (&TaskStatus::Started, 2),
            "{} {codec:?}: the read must find the state the retry's start stored",
            harness.provider_name()
        );
        assert_eq!(task.baggage(), BTreeMap::new(), "{} {codec:?}", harness.provider_name());
    }

    Ok(())
}

/// An entry the executor sets under the key the start hook set replaces the hook's value: both
/// belong to the one execution, and the executor's is set last.
async fn run_an_executor_entry_replaces_the_start_entry_of_its_key(
    harness: &dyn ProviderHarness,
) -> Result<(), Box<dyn std::error::Error>> {
    let job_code = JobCode::new("replacing_baggage_job");
    let executor = task_fn(|ctx| async move {
        ctx.extend_task_baggage(build_baggage(&[("started", "by the executor")])?)?;
        Ok(TaskOutcome::Completed(Vec::new()))
    });
    for codec in CODECS {
        let state_prefix = build_state_prefix("replacing-baggage", codec);
        let job_def = build_job_definition(
            &job_code,
            vec![TaskDefinition::new(TaskCode::new("replacing"), TASK_TIMEOUT)],
            &executor,
        )?;

        let task = run_the_only_task_to_its_end(harness, &state_prefix, codec, job_def).await?;

        assert_eq!(
            task.baggage(),
            build_entries(&[("started", "by the executor")]),
            "{} {codec:?}",
            harness.provider_name()
        );
    }

    Ok(())
}

/// Code of the task the planner below adds while it runs.
const ADDED_TASK_CODE: &str = "added";

/// A task an executor adds while it runs carries the baggage of its definition, as an initial task
/// does. The save carrying it is made twice per codec: once as it comes, and once losing its race to
/// a rival write, so the added task reaches the store through the merge that keeps a task the
/// execution created.
async fn run_an_added_task_carries_its_definition_baggage(
    harness: &dyn ProviderHarness,
) -> Result<(), Box<dyn std::error::Error>> {
    let job_code = JobCode::new("added_task_baggage_job");
    let mut definition_baggage = Baggage::new();
    definition_baggage.insert("partition", "2026-12-01")?;
    let planner_executor = task_fn(move |ctx| {
        let added_task_def =
            TaskDefinition::new(TaskCode::new(ADDED_TASK_CODE), TASK_TIMEOUT).with_baggage(definition_baggage.clone());
        async move {
            ctx.job().add_task(added_task_def)?;
            Ok(TaskOutcome::Completed(Vec::new()))
        }
    });
    let added_executor = task_fn(|_ctx| async { Ok(TaskOutcome::Completed(Vec::new())) });
    for codec in CODECS {
        for is_save_contended in [false, true] {
            let scenario = if is_save_contended {
                "added-task-baggage-contended"
            } else {
                "added-task-baggage"
            };
            let state_prefix = build_state_prefix(scenario, codec);
            let job_def = JobDefinition::new(
                JobDefinitionId::new(),
                job_code.clone(),
                vec![(
                    TaskDefinition::new(TaskCode::new("planner"), TASK_TIMEOUT),
                    Arc::clone(&planner_executor),
                )],
                vec![(TaskCode::new(ADDED_TASK_CODE), Arc::clone(&added_executor))],
                Vec::new(),
                TaskLimits::default(),
            )?
            .with_max_iterations(1)?;
            let context = format!("{} {codec:?} contended: {is_save_contended}", harness.provider_name());
            let (mut manager_env, contending) = if is_save_contended {
                let (manager_env, contending) = start_contended_pool(
                    harness,
                    &state_prefix,
                    codec,
                    job_def,
                    ContendedSave::OfTask {
                        code: TaskCode::new("planner"),
                        status: TaskStatus::Completed,
                    },
                )
                .await?;
                (manager_env, Some(contending))
            } else {
                (
                    start_pool(harness, &state_prefix, codec, job_def, Arc::new(NoopMetrics)).await?,
                    None,
                )
            };
            manager_env.wait_for_all_jobs_completion(COMPLETION_TIMEOUT).await?;
            manager_env.stop().await;
            let reader = build_reader(harness, &state_prefix, Arc::new(NoopMetrics)).await?;

            let run = read_newest_iteration(&reader, &job_code).await?;

            if let Some(contending) = contending {
                assert_eq!(
                    contending.interferences(),
                    1,
                    "{context}: the save of the planner's result must have lost its race"
                );
            }
            let added_task = run
                .tasks()
                .find(|task| task.code().as_str() == ADDED_TASK_CODE)
                .ok_or_else(|| {
                    format!(
                        "{context}: the added task is stored, read {:?}",
                        run.tasks().collect::<Vec<_>>()
                    )
                })?;
            assert_eq!(added_task.status(), &TaskStatus::Completed, "{context}");
            assert_eq!(
                added_task.baggage(),
                build_entries(&[("partition", "2026-12-01")]),
                "{context}"
            );
        }
    }

    Ok(())
}

#[cfg(feature = "storage-s3")]
mod on_s3 {
    use super::{
        ExecutionEnding, run_a_cancelled_execution_saves_no_baggage, run_a_closed_handle_refuses_baggage,
        run_a_pool_without_a_hook_stores_no_start_baggage,
        run_a_retried_task_holds_only_the_start_baggage_of_its_latest_execution,
        run_a_retry_does_not_carry_the_executor_baggage_of_the_execution_before,
        run_an_added_task_carries_its_definition_baggage, run_an_executor_entry_replaces_the_start_entry_of_its_key,
        run_an_extension_past_the_total_is_refused_to_the_executor,
        run_executor_baggage_is_saved_with_the_write_ending_its_execution,
        run_start_baggage_is_stored_with_the_save_that_starts_the_task, run_the_executor_names_its_run,
        run_the_hook_sees_the_execution_span,
    };
    use crate::tests::common::provider_harness::S3ProviderHarness;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn start_baggage_is_stored_with_the_save_that_starts_the_task_on_s3() -> Result<(), Box<dyn std::error::Error>>
    {
        crate::tests::common::init_tracing();
        run_start_baggage_is_stored_with_the_save_that_starts_the_task(&S3ProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_retried_task_holds_only_the_start_baggage_of_its_latest_execution_on_s3()
    -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_a_retried_task_holds_only_the_start_baggage_of_its_latest_execution(&S3ProviderHarness::shared().await?)
            .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pool_without_a_hook_stores_no_start_baggage_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_a_pool_without_a_hook_stores_no_start_baggage(&S3ProviderHarness::shared().await?).await
    }

    #[tokio::test]
    async fn the_hook_sees_the_execution_span_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_the_hook_sees_the_execution_span(&S3ProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn executor_baggage_is_saved_with_the_completion_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_executor_baggage_is_saved_with_the_write_ending_its_execution(
            &S3ProviderHarness::shared().await?,
            ExecutionEnding::Completion,
        )
        .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn executor_baggage_is_saved_with_a_deferred_completion_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_executor_baggage_is_saved_with_the_write_ending_its_execution(
            &S3ProviderHarness::shared().await?,
            ExecutionEnding::DeferredCompletion,
        )
        .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_executor_entry_replaces_the_start_entry_of_its_key_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_an_executor_entry_replaces_the_start_entry_of_its_key(&S3ProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_added_task_carries_its_definition_baggage_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_an_added_task_carries_its_definition_baggage(&S3ProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn executor_baggage_is_saved_with_a_failure_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_executor_baggage_is_saved_with_the_write_ending_its_execution(
            &S3ProviderHarness::shared().await?,
            ExecutionEnding::Failure,
        )
        .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn executor_baggage_is_saved_with_a_skipped_branch_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_executor_baggage_is_saved_with_the_write_ending_its_execution(
            &S3ProviderHarness::shared().await?,
            ExecutionEnding::SkippedBranch,
        )
        .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn executor_baggage_is_saved_with_a_terminal_failure_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_executor_baggage_is_saved_with_the_write_ending_its_execution(
            &S3ProviderHarness::shared().await?,
            ExecutionEnding::TerminalFailure,
        )
        .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cancelled_execution_saves_no_baggage_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_a_cancelled_execution_saves_no_baggage(&S3ProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_closed_handle_refuses_baggage_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_a_closed_handle_refuses_baggage(&S3ProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_extension_past_the_total_is_refused_to_the_executor_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_an_extension_past_the_total_is_refused_to_the_executor(&S3ProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_executor_names_its_run_on_s3() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_the_executor_names_its_run(&S3ProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_retry_does_not_carry_the_executor_baggage_of_the_execution_before_on_s3()
    -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_a_retry_does_not_carry_the_executor_baggage_of_the_execution_before(&S3ProviderHarness::shared().await?)
            .await
    }
}

#[cfg(feature = "storage-azure")]
mod on_azure {
    use super::{
        ExecutionEnding, run_a_cancelled_execution_saves_no_baggage, run_a_closed_handle_refuses_baggage,
        run_a_pool_without_a_hook_stores_no_start_baggage,
        run_a_retried_task_holds_only_the_start_baggage_of_its_latest_execution,
        run_a_retry_does_not_carry_the_executor_baggage_of_the_execution_before,
        run_an_added_task_carries_its_definition_baggage, run_an_executor_entry_replaces_the_start_entry_of_its_key,
        run_an_extension_past_the_total_is_refused_to_the_executor,
        run_executor_baggage_is_saved_with_the_write_ending_its_execution,
        run_start_baggage_is_stored_with_the_save_that_starts_the_task, run_the_executor_names_its_run,
        run_the_hook_sees_the_execution_span,
    };
    use crate::tests::common::provider_harness::AzureProviderHarness;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn start_baggage_is_stored_with_the_save_that_starts_the_task_on_azure()
    -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_start_baggage_is_stored_with_the_save_that_starts_the_task(&AzureProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_retried_task_holds_only_the_start_baggage_of_its_latest_execution_on_azure()
    -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_a_retried_task_holds_only_the_start_baggage_of_its_latest_execution(&AzureProviderHarness::shared().await?)
            .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pool_without_a_hook_stores_no_start_baggage_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_a_pool_without_a_hook_stores_no_start_baggage(&AzureProviderHarness::shared().await?).await
    }

    #[tokio::test]
    async fn the_hook_sees_the_execution_span_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_the_hook_sees_the_execution_span(&AzureProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn executor_baggage_is_saved_with_the_completion_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_executor_baggage_is_saved_with_the_write_ending_its_execution(
            &AzureProviderHarness::shared().await?,
            ExecutionEnding::Completion,
        )
        .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn executor_baggage_is_saved_with_a_deferred_completion_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_executor_baggage_is_saved_with_the_write_ending_its_execution(
            &AzureProviderHarness::shared().await?,
            ExecutionEnding::DeferredCompletion,
        )
        .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_executor_entry_replaces_the_start_entry_of_its_key_on_azure() -> Result<(), Box<dyn std::error::Error>>
    {
        crate::tests::common::init_tracing();
        run_an_executor_entry_replaces_the_start_entry_of_its_key(&AzureProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_added_task_carries_its_definition_baggage_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_an_added_task_carries_its_definition_baggage(&AzureProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn executor_baggage_is_saved_with_a_failure_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_executor_baggage_is_saved_with_the_write_ending_its_execution(
            &AzureProviderHarness::shared().await?,
            ExecutionEnding::Failure,
        )
        .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn executor_baggage_is_saved_with_a_skipped_branch_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_executor_baggage_is_saved_with_the_write_ending_its_execution(
            &AzureProviderHarness::shared().await?,
            ExecutionEnding::SkippedBranch,
        )
        .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn executor_baggage_is_saved_with_a_terminal_failure_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_executor_baggage_is_saved_with_the_write_ending_its_execution(
            &AzureProviderHarness::shared().await?,
            ExecutionEnding::TerminalFailure,
        )
        .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cancelled_execution_saves_no_baggage_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_a_cancelled_execution_saves_no_baggage(&AzureProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_closed_handle_refuses_baggage_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_a_closed_handle_refuses_baggage(&AzureProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_extension_past_the_total_is_refused_to_the_executor_on_azure() -> Result<(), Box<dyn std::error::Error>>
    {
        crate::tests::common::init_tracing();
        run_an_extension_past_the_total_is_refused_to_the_executor(&AzureProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_executor_names_its_run_on_azure() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_the_executor_names_its_run(&AzureProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_retry_does_not_carry_the_executor_baggage_of_the_execution_before_on_azure()
    -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_a_retry_does_not_carry_the_executor_baggage_of_the_execution_before(&AzureProviderHarness::shared().await?)
            .await
    }
}

#[cfg(feature = "storage-gcs")]
mod on_gcs {
    use super::{
        ExecutionEnding, run_a_cancelled_execution_saves_no_baggage, run_a_closed_handle_refuses_baggage,
        run_a_pool_without_a_hook_stores_no_start_baggage,
        run_a_retried_task_holds_only_the_start_baggage_of_its_latest_execution,
        run_a_retry_does_not_carry_the_executor_baggage_of_the_execution_before,
        run_an_added_task_carries_its_definition_baggage, run_an_executor_entry_replaces_the_start_entry_of_its_key,
        run_an_extension_past_the_total_is_refused_to_the_executor,
        run_executor_baggage_is_saved_with_the_write_ending_its_execution,
        run_start_baggage_is_stored_with_the_save_that_starts_the_task, run_the_executor_names_its_run,
        run_the_hook_sees_the_execution_span,
    };
    use crate::tests::common::provider_harness::GcsProviderHarness;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn start_baggage_is_stored_with_the_save_that_starts_the_task_on_gcs()
    -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_start_baggage_is_stored_with_the_save_that_starts_the_task(&GcsProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_retried_task_holds_only_the_start_baggage_of_its_latest_execution_on_gcs()
    -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_a_retried_task_holds_only_the_start_baggage_of_its_latest_execution(&GcsProviderHarness::shared().await?)
            .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pool_without_a_hook_stores_no_start_baggage_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_a_pool_without_a_hook_stores_no_start_baggage(&GcsProviderHarness::shared().await?).await
    }

    #[tokio::test]
    async fn the_hook_sees_the_execution_span_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_the_hook_sees_the_execution_span(&GcsProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn executor_baggage_is_saved_with_the_completion_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_executor_baggage_is_saved_with_the_write_ending_its_execution(
            &GcsProviderHarness::shared().await?,
            ExecutionEnding::Completion,
        )
        .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn executor_baggage_is_saved_with_a_deferred_completion_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_executor_baggage_is_saved_with_the_write_ending_its_execution(
            &GcsProviderHarness::shared().await?,
            ExecutionEnding::DeferredCompletion,
        )
        .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_executor_entry_replaces_the_start_entry_of_its_key_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_an_executor_entry_replaces_the_start_entry_of_its_key(&GcsProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_added_task_carries_its_definition_baggage_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_an_added_task_carries_its_definition_baggage(&GcsProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn executor_baggage_is_saved_with_a_failure_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_executor_baggage_is_saved_with_the_write_ending_its_execution(
            &GcsProviderHarness::shared().await?,
            ExecutionEnding::Failure,
        )
        .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn executor_baggage_is_saved_with_a_skipped_branch_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_executor_baggage_is_saved_with_the_write_ending_its_execution(
            &GcsProviderHarness::shared().await?,
            ExecutionEnding::SkippedBranch,
        )
        .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn executor_baggage_is_saved_with_a_terminal_failure_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_executor_baggage_is_saved_with_the_write_ending_its_execution(
            &GcsProviderHarness::shared().await?,
            ExecutionEnding::TerminalFailure,
        )
        .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cancelled_execution_saves_no_baggage_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_a_cancelled_execution_saves_no_baggage(&GcsProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_closed_handle_refuses_baggage_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_a_closed_handle_refuses_baggage(&GcsProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_extension_past_the_total_is_refused_to_the_executor_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_an_extension_past_the_total_is_refused_to_the_executor(&GcsProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_executor_names_its_run_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_the_executor_names_its_run(&GcsProviderHarness::shared().await?).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_retry_does_not_carry_the_executor_baggage_of_the_execution_before_on_gcs()
    -> Result<(), Box<dyn std::error::Error>> {
        crate::tests::common::init_tracing();
        run_a_retry_does_not_carry_the_executor_baggage_of_the_execution_before(&GcsProviderHarness::shared().await?)
            .await
    }
}
