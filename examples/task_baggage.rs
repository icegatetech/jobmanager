// What a task carries for whoever reads its state later, and how it is read back.
//
// A baggage is text key-value entries the crate stores with a task and never reads itself. Three
// moments write it, and this example uses each:
//
// 1. Definition - `TaskDefinition::with_baggage`: the entries the task is created with, kept for its
//    whole life.
// 2. Start - a `TaskHook` set with `.task_hook(..)`: asked at every start, inside the execution's
//    span, and saved with the write that marks the task started - so the entries survive a worker
//    that dies while the executor runs.
// 3. Execution - `TaskContext::extend_task_baggage`: entries the executor adds, saved with the write
//    that ends the execution.
//
// Nothing in a pool hands the baggage back: `JobStateReader` does, built from the same storage
// configuration, once the iteration is over. `TaskRun::baggage` lays the execution's entries over
// the definition's, so `stage` - set by both - reads as the executor left it.

#![allow(missing_docs)]

mod harness;

use std::sync::Arc;

use jobmanager::prelude::*;
use jobmanager::{Baggage, CancellationToken, JobStateReader, TaskHook, TaskStartContext};
use uuid::Uuid;

const LOAD_TASK_CODE: &str = "load";

/// Records the id of the span every execution runs in, so the logs of one execution can be found
/// from the task's stored state.
///
/// A subscriber exporting to OpenTelemetry would give that span a trace id worth recording instead;
/// this example has none, so the span's own id stands in, unique only within this process.
struct ExecutionSpanHook;

impl TaskHook for ExecutionSpanHook {
    fn collect_start_baggage(&self, task: &TaskStartContext<'_>) -> Baggage {
        let mut baggage = Baggage::new();
        // A span the subscriber's filter leaves out carries no id, and then there is nothing to record.
        let Some(span_id) = task.execution_span().id() else {
            return baggage;
        };
        if let Err(error) = baggage.insert("execution_span_id", span_id.into_u64().to_string()) {
            tracing::warn!("execution span id not recorded: {error}");
        }
        baggage
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    harness::init_tracing()?;

    // One prefix for the pool and the reader, unique to this run - see
    // `harness::build_run_scoped_s3_config` for why a capped example needs one.
    let state_prefix = format!("task-baggage/{}", Uuid::new_v4());
    let job_code = JobCode::new("task-baggage");

    let mut definition_baggage = Baggage::new();
    definition_baggage.insert("partition", "2026-12-01")?;
    definition_baggage.insert("stage", "defined")?;

    let manager = JobsManager::builder()
        .s3(harness::build_s3_config(&state_prefix)?)
        .workers(1)
        .poll_interval(Duration::from_millis(300))
        .task_hook(Arc::new(ExecutionSpanHook))
        .job(job_code.clone(), move |job| {
            job.max_iterations(1);
            job.add_task(
                TaskDefinition::new(LOAD_TASK_CODE, Duration::from_secs(30)).with_baggage(definition_baggage),
                task_fn(|context| async move { load_rows(&context) }),
            );
        })
        .build()
        .await?;

    let handle = manager.start()?;
    handle.wait_for_job_completion(&job_code).await?;
    handle.shutdown().await?;

    print_stored_baggage(&state_prefix, &job_code).await
}

/// Does the work, then records what it did in the execution's baggage. `stage` replaces the entry
/// the definition carried under the same key, in what `TaskRun::baggage` reads.
fn load_rows(context: &TaskContext) -> TaskResult {
    let rows_written = 42;
    tracing::info!(rows_written, "rows loaded");

    let mut execution_baggage = Baggage::new();
    execution_baggage.insert("rows_written", rows_written.to_string())?;
    execution_baggage.insert("stage", "loaded")?;
    context.extend_task_baggage(execution_baggage)?;

    Ok(TaskOutcome::empty())
}

/// Reads the newest iteration of `job_code` back and logs every task's baggage, the way a tool
/// explaining a job would.
async fn print_stored_baggage(state_prefix: &str, job_code: &JobCode) -> Result<()> {
    let reader = JobStateReader::s3(harness::build_s3_config(state_prefix)?).await?;
    let cancel_token = CancellationToken::new();

    let iterations = reader.list_iterations(job_code, &cancel_token).await?;
    let Some(newest_iteration) = iterations.first() else {
        return Err(Error::Other(format!("no state of {job_code} is stored")));
    };
    let Some(job_run) = reader.read_iteration(job_code, newest_iteration, &cancel_token).await? else {
        return Err(Error::Other(format!(
            "iteration {} of {job_code} is gone",
            newest_iteration.iter_num()
        )));
    };

    let now = chrono::Utc::now();
    for task_run in job_run.tasks() {
        tracing::info!(
            task = %task_run.code(),
            condition = ?job_run.condition(task_run.id(), now),
            baggage = ?task_run.baggage(),
            "stored task"
        );
    }
    Ok(())
}
