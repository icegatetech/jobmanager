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
/// Set on a pool with [`JobsManagerBuilder::start_baggage`](crate::JobsManagerBuilder::start_baggage).
pub trait TaskStartBaggage: Send + Sync + 'static {
    /// The entries the start of `task` saves on the execution it begins; an empty map saves none.
    fn collect_start_baggage(&self, task: &StartingTask<'_>) -> Baggage;
}

/// The task being started, as the hook sees it.
#[derive(Debug)]
pub struct StartingTask<'a> {
    job_code: &'a JobCode,
    iter_num: u64,
    task_id: Uuid,
    task_code: &'a TaskCode,
    execution_span: &'a Span,
}

impl<'a> StartingTask<'a> {
    pub(crate) const fn new(
        job_code: &'a JobCode,
        iter_num: u64,
        task_id: Uuid,
        task_code: &'a TaskCode,
        execution_span: &'a Span,
    ) -> Self {
        Self {
            job_code,
            iter_num,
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
    pub const fn iter_num(&self) -> u64 {
        self.iter_num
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
    /// subscriber's filter leaves it out it is disabled, and carries neither an id nor metadata.
    pub const fn execution_span(&self) -> &Span {
        self.execution_span
    }
}
