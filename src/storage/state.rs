use std::collections::BTreeMap;

use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::core::baggage::Baggage;
use crate::core::job::{Job, JobCode, JobStatus, TaskLimits};
use crate::core::task::{DependencyTolerance, RestoredTask, Task, TaskCode, TaskRetry, TaskStatus};

/// A refusal nobody declared terminal is the ordinary one, so the common case costs no bytes.
// By reference because that is the shape `skip_serializing_if` calls a predicate with; passing this
// one by value would not be a predicate serde can use.
#[allow(clippy::trivially_copy_pass_by_ref)]
const fn is_repeatable_refusal(retry: &TaskRetry) -> bool {
    matches!(retry, TaskRetry::WhileBudgetLasts)
}

/// A task that declared nothing follows the ordinary rule, so the common case costs no bytes.
// By reference for the same reason as [`is_repeatable_refusal`].
#[allow(clippy::trivially_copy_pass_by_ref)]
const fn is_undeclared_tolerance(tolerance: &DependencyTolerance) -> bool {
    !tolerance.is_declared()
}

/// One task as every backend persists it.
///
/// This is the whole of what survives a save: a field the domain keeps but this structure does not
/// carry is gone the moment the state is stored, under every backend alike. `Task::created_by_task`
/// is such a field - it names an execution that is still running, and no execution outlives the save
/// of its own result.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct StoredTask {
    id: Uuid,
    code: String,
    status: TaskStatus,
    created_by_worker: Uuid,
    #[serde(deserialize_with = "StoredTask::deserialize_milliseconds")]
    timeout_ms: i64,
    #[serde(deserialize_with = "StoredTask::deserialize_milliseconds")]
    max_lifetime_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    processing_by: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    started_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    completed_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    deadline_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    lifetime_deadline_at: Option<DateTime<Utc>>,
    attempt: u32,
    max_attempts: u32,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    input: Vec<u8>,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    output: Vec<u8>,
    #[serde(skip_serializing_if = "String::is_empty", default)]
    resolution_reason: String,
    #[serde(default, skip_serializing_if = "is_repeatable_refusal")]
    retry: TaskRetry,
    #[serde(default, skip_serializing_if = "is_undeclared_tolerance")]
    tolerance: DependencyTolerance,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    depends_on: Vec<Uuid>,
    /// Plain maps, not [`Baggage`]s: the limits a baggage is built under are what bound the maps an
    /// object carries, but an object reads back whatever limits its writer held them to. Ordered,
    /// so the same entries always write the same bytes; absent from an object written before tasks
    /// carried baggage, which reads as none.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    definition_baggage: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    execution_baggage: BTreeMap<String, String>,
}

impl StoredTask {
    /// A length in milliseconds a `Duration` can hold: `i64::MIN` has no negation, and building a
    /// `Duration` of it panics rather than fails.
    fn deserialize_milliseconds<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<i64, D::Error> {
        let milliseconds = i64::deserialize(deserializer)?;
        if milliseconds < -i64::MAX {
            return Err(serde::de::Error::custom(format!(
                "{milliseconds} ms is out of the range of a duration"
            )));
        }
        Ok(milliseconds)
    }

    fn from_task(task: &Task) -> Self {
        Self {
            id: *task.id(),
            code: task.code().to_string(),
            status: task.status().clone(),
            timeout_ms: task.timeout().num_milliseconds(),
            max_lifetime_ms: task.max_lifetime().num_milliseconds(),
            created_by_worker: task.created_by_worker(),
            processing_by: task.processing_by_worker(),
            started_at: task.started_at(),
            completed_at: task.completed_at(),
            deadline_at: task.deadline_at(),
            lifetime_deadline_at: task.lifetime_deadline_at(),
            attempt: task.attempt(),
            max_attempts: task.max_attempts(),
            input: task.input().to_vec(),
            output: task.output().to_vec(),
            resolution_reason: task.resolution_reason().to_string(),
            retry: task.retry(),
            tolerance: task.tolerance(),
            depends_on: task.depends_on().to_vec(),
            definition_baggage: task.definition_baggage().entries().clone(),
            execution_baggage: task.execution_baggage().entries().clone(),
        }
    }

    /// Rebuilds the task this state describes.
    fn into_task(self) -> Task {
        Task::restore(RestoredTask {
            id: self.id,
            code: TaskCode::new(self.code),
            status: self.status,
            processing_by_worker: self.processing_by,
            created_by_worker: self.created_by_worker,
            timeout: Duration::milliseconds(self.timeout_ms),
            max_lifetime: Duration::milliseconds(self.max_lifetime_ms),
            started_at: self.started_at,
            completed_at: self.completed_at,
            deadline_at: self.deadline_at,
            lifetime_deadline_at: self.lifetime_deadline_at,
            attempt: self.attempt,
            max_attempts: self.max_attempts,
            input: self.input,
            output: self.output,
            resolution_reason: self.resolution_reason,
            retry: self.retry,
            tolerance: self.tolerance,
            depends_on: self.depends_on,
            definition_baggage: Baggage::from_entries_unchecked(self.definition_baggage),
            execution_baggage: Baggage::from_entries_unchecked(self.execution_baggage),
        })
    }
}

/// One job iteration as every backend persists it.
///
/// The settings a job runs by are deliberately absent: they are re-read from the job's description
/// on every load, so changing one in code also applies to iterations already in storage.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct StoredJob {
    id: Uuid,
    code: String,
    iter_num: u64,
    status: JobStatus,
    tasks: Vec<StoredTask>,
    updated_by: Uuid,
    started_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    running_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    completed_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_start_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    metadata: Option<std::collections::HashMap<String, serde_json::Value>>,
}

impl StoredJob {
    /// Code of the job the state belongs to, which a backend needs before the job itself exists -
    /// the settings it is rebuilt with come from that job's description.
    pub(crate) fn code(&self) -> &str {
        &self.code
    }

    pub(crate) fn from_job(job: &Job) -> Self {
        Self {
            id: *job.id(),
            code: job.code().to_string(),
            iter_num: job.iter_num(),
            status: job.status().clone(),
            tasks: job.tasks_as_iter().map(StoredTask::from_task).collect(),
            updated_by: job.updated_by_worker_id(),
            started_at: job.started_at(),
            running_at: job.running_at(),
            completed_at: job.completed_at(),
            next_start_at: job.next_start_at(),
            metadata: if job.metadata().is_empty() {
                None
            } else {
                Some(job.metadata().clone())
            },
        }
    }

    /// Rebuilds the job, taking the settings from its current description and `version` from the
    /// backend that read it.
    pub(crate) fn into_job(
        self,
        max_iterations: Option<u64>,
        iteration_interval: Option<std::time::Duration>,
        task_limits: TaskLimits,
        version: &str,
    ) -> Job {
        let tasks = self.tasks.into_iter().map(StoredTask::into_task).collect::<Vec<Task>>();

        Job::restore(
            self.id,
            JobCode::new(self.code),
            version.to_string(),
            self.iter_num,
            self.status,
            tasks,
            self.updated_by,
            self.started_at,
            self.running_at,
            self.completed_at,
            self.next_start_at,
            self.metadata.unwrap_or_default(),
            max_iterations,
            iteration_interval,
            task_limits,
        )
    }
}

/// Read-only accessors for [`JobStateReader`](crate::storage::reader::JobStateReader), which
/// rebuilds a run from the stored state without a job description.
impl StoredJob {
    pub(crate) const fn id(&self) -> Uuid {
        self.id
    }

    pub(crate) const fn iter_num(&self) -> u64 {
        self.iter_num
    }

    pub(crate) const fn status(&self) -> &JobStatus {
        &self.status
    }

    pub(crate) const fn updated_by(&self) -> Uuid {
        self.updated_by
    }

    pub(crate) const fn started_at(&self) -> DateTime<Utc> {
        self.started_at
    }

    pub(crate) const fn running_at(&self) -> Option<DateTime<Utc>> {
        self.running_at
    }

    pub(crate) const fn completed_at(&self) -> Option<DateTime<Utc>> {
        self.completed_at
    }

    /// The job's code and its tasks, each rebuilt as [`Self::into_job`] rebuilds it - for a reader
    /// of the stored state, which has no job description to rebuild the job itself with.
    pub(crate) fn into_code_and_tasks(self) -> (JobCode, Vec<Task>) {
        (
            JobCode::new(self.code),
            self.tasks.into_iter().map(StoredTask::into_task).collect(),
        )
    }
}

/// Copy of `job` holding only what this backend keeps, for one that stores the domain state itself
/// instead of a serialized form.
///
/// Dropping a field is the backend's own business - the domain state is written as if all of it
/// survives - so a backend that skips the serialization still has to hand back what a reader of a
/// serialized one would get, and the mapping above is the single description of that.
pub(crate) fn copy_persisted_state(job: &Job) -> Job {
    StoredJob::from_job(job).into_job(
        job.max_iterations(),
        job.iteration_interval(),
        job.task_limits(),
        job.version(),
    )
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap};

    use super::*;
    use crate::core::task::SkipCause;
    use crate::core::task::{DEFAULT_MAX_ATTEMPTS, TaskDefinition};
    use crate::storage::state_codec::JobStateCodecKind;

    const TIMEOUT: Duration = Duration::seconds(5);

    /// Version every fixture below is restored with, which a copy of the state has to carry over -
    /// a backend that lost it would save the job as a new object instead of a conditional update.
    const FIXTURE_VERSION: &str = "version";

    /// State whose only task carries `task_status` and `task_bounds` - the timeout and the maximum
    /// lifetime - as written, so that a state missing either, or holding a status whose other
    /// fields were not written with it, can be handed to the parser exactly as the tests below need
    /// it.
    fn stored_job_json(task_status: &str, task_bounds: &str) -> String {
        format!(
            r#"{{
                "id": "00000000-0000-0000-0000-000000000001",
                "code": "job",
                "iter_num": 1,
                "status": "started",
                "tasks": [{{
                    "id": "00000000-0000-0000-0000-000000000002",
                    "code": "task",
                    "status": "{task_status}",
                    "created_by_worker": "00000000-0000-0000-0000-000000000003",
                    "attempt": 0,
                    "max_attempts": 5{task_bounds}
                }}],
                "updated_by": "00000000-0000-0000-0000-000000000003",
                "started_at": "2026-01-01T00:00:00Z"
            }}"#
        )
    }

    /// The state a save writes, whose lifetime is deliberately not a multiple of the timeout: a
    /// value recomputed from anything rather than read out of the object would not match it.
    fn stored_job_json_with_bounds() -> String {
        stored_job_json("todo", r#", "timeout_ms": 5000, "max_lifetime_ms": 7000"#)
    }

    fn restore_job_from(json: &str) -> Job {
        serde_json::from_str::<StoredJob>(json)
            .expect("the stored state must parse")
            .into_job(None, None, TaskLimits::default(), FIXTURE_VERSION)
    }

    /// What a backend keeping the domain state itself hands back, for the tests whose subject is
    /// what survives the save.
    fn persisted_copy_of(job: &Job) -> Job {
        copy_persisted_state(job)
    }

    #[test]
    fn stored_task_bounds_come_back_as_written() {
        let job = restore_job_from(&stored_job_json_with_bounds());

        let task = job.tasks_as_iter().next().expect("the state declares one task");
        assert_eq!(task.timeout(), TIMEOUT);
        assert_eq!(task.max_lifetime(), Duration::seconds(7));
    }

    /// The lifetime is part of what a task is, not an optional extra: state without it is refused
    /// rather than read as a zero, which would fail the task at its first start, or as a value
    /// invented here, which would be a limit nobody declared.
    #[test]
    fn state_without_a_maximum_lifetime_is_refused() {
        let error = serde_json::from_str::<StoredJob>(&stored_job_json("todo", r#", "timeout_ms": 5000"#))
            .expect_err("state without the lifetime must not parse");

        assert!(error.to_string().contains("max_lifetime_ms"), "got: {error}");
    }

    /// The timeout is refused on the same grounds as the lifetime, and a zero would cost as much:
    /// the deadline a start hands out is already in the past, so the task is taken over on every
    /// pass it is picked on until its lifetime runs out.
    #[test]
    fn state_without_a_timeout_is_refused() {
        let error = serde_json::from_str::<StoredJob>(&stored_job_json("todo", r#", "max_lifetime_ms": 7000"#))
            .expect_err("state without the timeout must not parse");

        assert!(error.to_string().contains("timeout_ms"), "got: {error}");
    }

    /// The parentage of a running execution is what a save is not allowed to keep: kept, a later
    /// failure of that task would drop work the iteration already owns.
    #[test]
    fn a_persisted_copy_drops_the_execution_that_created_a_task() {
        let (job, child_id) = job_with_a_task_created_by_its_execution();

        let stored = persisted_copy_of(&job);

        assert_eq!(
            stored
                .find_task(&child_id)
                .expect("the created task must survive the save")
                .created_by_task(),
            None
        );
    }

    /// A job holding the one thing a save drops: a task an execution created, alongside the started
    /// task it belongs to.
    fn job_with_a_task_created_by_its_execution() -> (Job, Uuid) {
        let mut job = job_with_started_task();
        let parent_id = *job.tasks_as_iter().next().expect("the description declares one task").id();
        let child_id = job
            .add_task(
                &TaskDefinition::new(TaskCode::new("child"), TIMEOUT.to_std().expect("a positive timeout")),
                Uuid::from_u128(3),
                Some(parent_id),
            )
            .expect("a running execution may create a task");
        assert_eq!(
            job.find_task(&child_id)
                .expect("the created task must be in the job")
                .created_by_task(),
            Some(parent_id),
            "the fixture must have attributed the task to its execution"
        );

        (job, child_id)
    }

    /// A save keeps the result of the work, so the round trip has to carry the fields a worker
    /// decides by - not only drop the ones it must.
    #[test]
    fn a_persisted_copy_keeps_the_state_a_worker_decides_by() {
        let job = job_with_started_task();

        let stored = persisted_copy_of(&job);

        let task = job.tasks_as_iter().next().expect("the description declares one task");
        let stored_task = stored.find_task(task.id()).expect("the task must survive the save");
        assert_eq!(stored_task.status(), task.status());
        assert_eq!(stored_task.attempt(), 1);
        assert_eq!(stored_task.max_attempts(), DEFAULT_MAX_ATTEMPTS);
        assert_eq!(stored_task.deadline_at(), task.deadline_at());
        assert_eq!(stored_task.lifetime_deadline_at(), task.lifetime_deadline_at());
        assert_eq!(stored_task.processing_by_worker(), Some(Uuid::from_u128(3)));
        assert_eq!(stored.iter_num(), job.iter_num());
        assert_eq!(stored.version(), job.version());
    }

    /// A job holding one task a worker has already started, which is the state every field above is
    /// observable in.
    fn job_with_started_task() -> Job {
        let mut job = restore_job_from(&stored_job_json_with_bounds());
        let task_id = *job.tasks_as_iter().next().expect("the state declares one task").id();
        job.start_task(&task_id, Uuid::from_u128(3)).expect("a todo task must start");
        job
    }

    /// A refusal declared terminal must stay terminal across a save: a worker that read the state
    /// back and retried it would spend the budget the declaration exists to save.
    #[test]
    fn a_persisted_copy_keeps_a_terminal_refusal() {
        let mut job = job_with_started_task();
        let task_id = *job.tasks_as_iter().next().expect("the state declares one task").id();
        job.fail_task(&task_id, "decode input", TaskRetry::Never, Uuid::from_u128(3))
            .expect("a started task must fail");

        let stored = persisted_copy_of(&job);

        assert!(
            stored
                .find_task(&task_id)
                .expect("the task must survive the save")
                .is_terminally_failed_at(Utc::now())
        );
    }

    /// The cause is what the verdict of the iteration reads, so a save that lost it would turn a
    /// failure into a success after a restart.
    #[test]
    fn a_persisted_copy_keeps_why_a_task_was_skipped() {
        let mut job = job_with_started_task();
        let task_id = *job.tasks_as_iter().next().expect("the state declares one task").id();
        job.skip_task_by_executor(&task_id, "branch is pointless", Uuid::from_u128(3))
            .expect("a started task may be skipped");

        let stored = persisted_copy_of(&job);

        let task = stored.find_task(&task_id).expect("the task must survive the save");
        assert!(task.is_skipped());
        assert_eq!(task.skip_cause(), Some(SkipCause::ExecutorDecision));
    }

    /// A runtime task lives in the object alone - it has no description to be re-read from - so a
    /// save that lost what it tolerates would block it after a restart on a dependency it declared
    /// it survives.
    #[test]
    fn a_persisted_copy_keeps_what_a_task_tolerates() {
        let mut job = job_with_started_task();
        let parent_id = *job.tasks_as_iter().next().expect("the state declares one task").id();
        let tolerance = DependencyTolerance {
            allows_failed: true,
            allows_skipped: false,
        };
        let tolerant_id = job
            .add_task(
                &TaskDefinition::new(TaskCode::new("tolerant"), TIMEOUT.to_std().expect("a positive timeout"))
                    .with_dependencies(vec![crate::core::task::TaskRef::created(parent_id)])
                    .with_dependency_tolerance(tolerance),
                Uuid::from_u128(3),
                None,
            )
            .expect("a tolerant task with a dependency is legal");

        let stored = persisted_copy_of(&job);

        assert_eq!(
            stored
                .find_task(&tolerant_id)
                .expect("the task must survive the save")
                .tolerance(),
            tolerance
        );
    }

    /// Metadata is stored only when there is any, so the empty map has to survive as an empty map
    /// rather than come back as something a worker sees differently.
    #[test]
    fn a_persisted_copy_keeps_an_empty_metadata_map() {
        let job = restore_job_from(&stored_job_json_with_bounds());

        assert_eq!(*persisted_copy_of(&job).metadata(), HashMap::new());
    }

    /// A W3C trace id, as a release before baggage stored one on a task under `execution_trace_id`.
    const TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";

    /// What the CBOR codec writes for the state `json_bytes` holds, with `task_fields` added to its
    /// task as they are - fields the codec itself would not write, or would not read back.
    fn encode_cbor_with_task_fields(json_bytes: &[u8], task_fields: Vec<(&str, ciborium::Value)>) -> Vec<u8> {
        let cbor_bytes = JobStateCodecKind::Cbor
            .codec()
            .serialize(&serde_json::from_slice::<StoredJob>(json_bytes).expect("the stored state must parse"))
            .expect("the state must encode");
        let mut job_value: ciborium::Value =
            ciborium::de::from_reader(cbor_bytes.as_slice()).expect("the codec writes CBOR");
        job_value
            .as_map_mut()
            .and_then(|fields| fields.iter_mut().find(|(key, _)| key.as_text() == Some("tasks")))
            .and_then(|(_, tasks)| tasks.as_array_mut())
            .and_then(|tasks| tasks.first_mut())
            .and_then(ciborium::Value::as_map_mut)
            .expect("the state holds a task")
            .extend(
                task_fields
                    .into_iter()
                    .map(|(key, value)| (ciborium::Value::Text(key.to_string()), value)),
            );
        let mut bytes = Vec::new();
        ciborium::ser::into_writer(&job_value, &mut bytes).expect("a CBOR value encodes");
        bytes
    }

    /// The job `stored_bytes` holds, decoded by `codec` as a backend decodes it.
    fn restore_job_through(codec: JobStateCodecKind, stored_bytes: &[u8]) -> Job {
        codec
            .codec()
            .deserialize(stored_bytes)
            .expect("the stored state must decode")
            .into_job(None, None, TaskLimits::default(), FIXTURE_VERSION)
    }

    /// An object written before tasks carried baggage has neither map, and has to read as a task
    /// with both empty - under both codecs - whatever else it holds: a trace id, which the release
    /// before baggage stored and this one no longer has, included.
    #[test]
    fn stored_task_without_baggage_reads_with_empty_maps() {
        let json_bytes = stored_job_json(
            "completed",
            &format!(r#", "timeout_ms": 5000, "max_lifetime_ms": 7000, "execution_trace_id": "{TRACE_ID}""#),
        )
        .into_bytes();
        // What the CBOR codec of that release wrote: the trace id under the key the codec no longer has.
        let cbor_bytes = encode_cbor_with_task_fields(
            &json_bytes,
            vec![("execution_trace_id", ciborium::Value::Text(TRACE_ID.to_string()))],
        );

        for (codec, stored_bytes) in [
            (JobStateCodecKind::Json, json_bytes),
            (JobStateCodecKind::Cbor, cbor_bytes),
        ] {
            assert!(
                stored_bytes
                    .windows(b"execution_trace_id".len())
                    .any(|window| window == b"execution_trace_id"),
                "{codec:?}: the fixture must be an object carrying the trace id"
            );

            let job = restore_job_through(codec, &stored_bytes);

            let task = job.tasks_as_iter().next().expect("the state declares one task");
            assert!(task.definition_baggage().is_empty(), "{codec:?}");
            assert!(task.execution_baggage().is_empty(), "{codec:?}");
        }
    }

    /// Both maps come back from either codec as stored, with a value that is not ASCII.
    #[test]
    fn stored_task_round_trips_both_baggage_maps() {
        let mut definition_baggage = Baggage::new();
        definition_baggage.insert("a", "1").expect("fits");
        let mut execution_baggage = Baggage::new();
        execution_baggage.insert("b", "\u{fc}").expect("fits");
        let mut stored_job =
            serde_json::from_str::<StoredJob>(&stored_job_json_with_bounds()).expect("the stored state must parse");
        stored_job.tasks[0].definition_baggage = definition_baggage.entries().clone();
        stored_job.tasks[0].execution_baggage = execution_baggage.entries().clone();
        let job = stored_job.into_job(None, None, TaskLimits::default(), FIXTURE_VERSION);

        for codec in [JobStateCodecKind::Json, JobStateCodecKind::Cbor] {
            let stored_bytes = codec
                .codec()
                .serialize(&StoredJob::from_job(&job))
                .expect("the state must encode");

            let restored = restore_job_through(codec, &stored_bytes);

            let task = restored.tasks_as_iter().next().expect("the state declares one task");
            assert_eq!(task.definition_baggage(), &definition_baggage, "{codec:?}");
            assert_eq!(task.execution_baggage(), &execution_baggage, "{codec:?}");
        }
    }

    /// The limits bound what is added to a baggage, never what a state already holds: maps past
    /// every one of them - an empty key, a key and a value too long, a map past the total - read
    /// back as written under both codecs, so state a worker wrote under other limits is not refused.
    #[test]
    fn stored_task_with_baggage_past_the_limits_reads_back_as_written() {
        let definition_entries = BTreeMap::from([
            (String::new(), "empty key".to_string()),
            ("k".repeat(129), "v".to_string()),
            ("long".to_string(), "v".repeat(257)),
        ]);
        let execution_entries = (0..6)
            .map(|position| (format!("{position:0>128}"), "v".repeat(256)))
            .collect::<BTreeMap<_, _>>();
        let bounds = r#", "timeout_ms": 5000, "max_lifetime_ms": 7000"#;
        let json_bytes = stored_job_json(
            "completed",
            &format!(
                r#"{bounds}, "definition_baggage": {}, "execution_baggage": {}"#,
                serde_json::to_string(&definition_entries).expect("a map serializes"),
                serde_json::to_string(&execution_entries).expect("a map serializes"),
            ),
        )
        .into_bytes();
        let cbor_bytes = encode_cbor_with_task_fields(
            stored_job_json("completed", bounds).as_bytes(),
            vec![
                ("definition_baggage", encode_cbor_map(&definition_entries)),
                ("execution_baggage", encode_cbor_map(&execution_entries)),
            ],
        );

        for (codec, stored_bytes) in [
            (JobStateCodecKind::Json, json_bytes),
            (JobStateCodecKind::Cbor, cbor_bytes),
        ] {
            let job = restore_job_through(codec, &stored_bytes);

            let task = job.tasks_as_iter().next().expect("the state declares one task");
            assert_eq!(task.definition_baggage().entries(), &definition_entries, "{codec:?}");
            assert_eq!(task.execution_baggage().entries(), &execution_entries, "{codec:?}");
        }
    }

    fn encode_cbor_map(entries: &BTreeMap<String, String>) -> ciborium::Value {
        ciborium::Value::Map(
            entries
                .iter()
                .map(|(key, value)| (ciborium::Value::Text(key.clone()), ciborium::Value::Text(value.clone())))
                .collect(),
        )
    }
}
