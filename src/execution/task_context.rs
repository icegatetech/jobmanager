use std::sync::Arc;

use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::core::error::Error;
use crate::core::job::JobCode;
use crate::core::task::{ImmutableTask, TaskCode};
use crate::execution::job_handle::JobHandle;

/// Everything one task execution is given: the task itself, the job it runs in, and the
/// cancellation signal of this execution.
///
/// Owned rather than borrowed, so an executor can be a plain async closure. The job handle inside
/// stops working the moment the executor returns; see [`JobHandle`].
pub struct TaskContext {
    task: Arc<dyn ImmutableTask>,
    job: Arc<dyn JobHandle>,
    job_code: JobCode,
    iter_num: u64,
    cancel_token: CancellationToken,
}

impl TaskContext {
    /// `job_code` and `iter_num` name the iteration of the job `job` is a handle to.
    pub(crate) const fn new(
        task: Arc<dyn ImmutableTask>,
        job: Arc<dyn JobHandle>,
        job_code: JobCode,
        iter_num: u64,
        cancel_token: CancellationToken,
    ) -> Self {
        Self {
            task,
            job,
            job_code,
            iter_num,
            cancel_token,
        }
    }

    /// Code of the job the task runs in.
    pub const fn job_code(&self) -> &JobCode {
        &self.job_code
    }

    /// Number of the job's iteration the task runs in, the one the stored state names it by.
    pub const fn iter_num(&self) -> u64 {
        self.iter_num
    }

    /// Identifier of the task being executed.
    pub fn id(&self) -> &Uuid {
        self.task.id()
    }

    /// Code the task was defined with.
    pub fn code(&self) -> &TaskCode {
        self.task.code()
    }

    /// Input payload the task was created with. Empty if none was supplied.
    pub fn input(&self) -> &[u8] {
        self.task.get_input()
    }

    /// Cancellation signal of this execution; select on it in long-running work.
    ///
    /// Three events cancel it: a shutdown of the worker pool, the task's own deadline passing, and
    /// the executor cancelling the token itself. The first two are cooperative - an executor that
    /// ignores the token keeps running, which is why a deadline lets another worker take the task
    /// over rather than stopping the work.
    ///
    /// The token is this execution's own, so cancelling it stops the work waiting on it and nothing
    /// beyond: it neither cancels the pool nor makes the worker treat the outcome as a deadline. An
    /// executor that cancels itself and then returns
    /// [`TaskOutcome::Cancelled`](crate::TaskOutcome::Cancelled) has refused the task, and it is
    /// failed as such.
    pub const fn cancel_token(&self) -> &CancellationToken {
        &self.cancel_token
    }

    /// Whether this execution has been cancelled; see [`Self::cancel_token`] for what cancels it.
    pub fn is_cancelled(&self) -> bool {
        self.cancel_token.is_cancelled()
    }

    /// Access to the job this task runs in: creating follow-up tasks, reading siblings,
    /// rescheduling the next iteration.
    pub fn job(&self) -> &dyn JobHandle {
        self.job.as_ref()
    }

    /// Sets `key` to `value` in this execution's baggage, replacing an earlier entry of `key` - the
    /// start hook's included; saved with the write that ends the execution. Calls
    /// [`JobHandle::set_baggage`] on [`Self::job`], whose contract this is.
    ///
    /// # Errors
    ///
    /// The errors of [`JobHandle::set_baggage`].
    pub fn set_baggage(&self, key: &str, value: &str) -> Result<(), Error> {
        self.job.set_baggage(key, value)
    }

    /// Read-only view of the task being executed, for the fields not surfaced directly here.
    ///
    /// It is a snapshot taken when the task was picked up, so it does not reflect a change the
    /// executor itself makes through [`Self::job`].
    pub const fn task(&self) -> &Arc<dyn ImmutableTask> {
        &self.task
    }
}
