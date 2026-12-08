use tracing::Span;
use uuid::Uuid;

use crate::core::baggage::Baggage;
use crate::core::job::JobCode;
use crate::core::task::TaskCode;

/// Called for every task start, inside the execution span, before the write that marks the task
/// started; what it returns is saved with that write as the start of the execution baggage.
///
/// Every start asks it: the first one, a retry after a refusal, and a takeover of a task whose
/// holder let its deadline pass. A start begins the execution baggage anew, so once it is saved
/// nothing an earlier start returned is left. Saved with the start, the entries survive a worker that
/// dies while the executor runs, and they cost no request of their own. The crate stores them and
/// never reads them.
///
/// Being asked is no promise that the start happens: one that loses its write to another worker
/// drops what was returned. The hook runs on the worker between the pick and the write, so it has to
/// return promptly. A panic in it fails the start - nothing is written and the task waits for a
/// later poll - so a hook that panics on every call keeps its tasks from ever starting.
///
/// Set on a pool with [`JobsManagerBuilder::task_hook`](crate::JobsManagerBuilder::task_hook).
///
/// # Examples
///
/// A hook recording the id of the span each execution runs in, so the execution's logs can be found
/// from the task's stored state through [`TaskRun::baggage`](crate::TaskRun::baggage):
///
/// ```
/// use std::sync::Arc;
///
/// use jobmanager::{Baggage, JobsManagerBuilder, TaskHook, TaskStartContext};
///
/// struct ExecutionSpanHook;
///
/// impl TaskHook for ExecutionSpanHook {
///     fn collect_start_baggage(&self, task: &TaskStartContext<'_>) -> Baggage {
///         let mut baggage = Baggage::new();
///         if let Some(span_id) = task.execution_span().id()
///             && let Err(error) =
///                 baggage.insert("execution_span_id", span_id.into_u64().to_string())
///         {
///             tracing::warn!("execution span id not recorded: {error}");
///         }
///         baggage
///     }
/// }
///
/// let builder = JobsManagerBuilder::new().task_hook(Arc::new(ExecutionSpanHook));
/// ```
pub trait TaskHook: Send + Sync + 'static {
    /// The entries the start of `task` saves on the execution it begins; an empty map saves none.
    fn collect_start_baggage(&self, task: &TaskStartContext<'_>) -> Baggage;
}

/// The start of one task in one iteration of its job, as the start hook is given it: the job, the
/// iteration, the task, and the span of the execution the start begins.
#[derive(Debug)]
pub struct TaskStartContext<'a> {
    job_code: &'a JobCode,
    job_iter_num: u64,
    task_id: Uuid,
    task_code: &'a TaskCode,
    execution_span: &'a Span,
}

impl<'a> TaskStartContext<'a> {
    pub(crate) const fn new(
        job_code: &'a JobCode,
        job_iter_num: u64,
        task_id: Uuid,
        task_code: &'a TaskCode,
        execution_span: &'a Span,
    ) -> Self {
        Self {
            job_code,
            job_iter_num,
            task_id,
            task_code,
            execution_span,
        }
    }

    /// Code of the job the task belongs to.
    pub const fn job_code(&self) -> &JobCode {
        self.job_code
    }

    /// Iteration of the job the task belongs to.
    pub const fn job_iter_num(&self) -> u64 {
        self.job_iter_num
    }

    /// Identifier of the task, unique within its iteration.
    pub const fn task_id(&self) -> Uuid {
        self.task_id
    }

    /// Code of the task, as its job's description names it.
    pub const fn task_code(&self) -> &TaskCode {
        self.task_code
    }

    /// The span the execution this start begins runs in: the INFO-level `execute_task` span of the
    /// `jobmanager` target, a root of its own. It is the current span while the hook runs. Where the
    /// subscriber's filter leaves it out it is disabled, and carries no id.
    pub const fn execution_span(&self) -> &Span {
        self.execution_span
    }
}
