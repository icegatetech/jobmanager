# jobmanager

Distributed job and task manager for Rust, with job state kept in an object store.

Workers coordinate through conditional writes on the object store itself — no ZooKeeper, no
etcd, no database. If you already have an object store — S3 (or MinIO, RustFS, or any
S3-compatible one), Azure Blob Storage, or Google Cloud Storage — you have everything this needs.

## Model

A **job** is a named unit of work made of one or more **tasks**. A **worker** polls storage for
jobs that have runnable tasks, executes one task at a time, and writes the updated job back.

A worker pool polls on one schedule shared by all of its workers. A free worker takes the job whose poll
is due earliest and claims it for the length of one task start — the read of the job and the start of a
task; the task itself runs after the claim is released, so other workers can start further tasks
of the same job meanwhile. While every worker is busy nobody polls, and what an idle pool costs
the store does not depend on `JobsManagerBuilder::workers`.

Each job is polled on its own moment; the rules are documented on `JobsManagerBuilder::poll_interval`.

```
JobsManager ──┬── Worker ──┐
              ├── Worker ──┼──► Storage ──► S3 object per job
              └── Worker ──┘
```

Several workers may run different tasks of the same job concurrently. The whole state of a job
lives in a single object, and every write is conditional on the object's `ETag`: a worker that
loses the race gets an error instead of silently clobbering someone else's update. That is the
entire coordination mechanism.

Tasks can declare dependencies on each other, carry an input and an output payload, and have a
deadline. A job can repeat: it runs iterations on a schedule, and an executor can move the next
iteration earlier or later.

Two limits bound a task, and either one ends it. The **attempt budget**, set with
`TaskDefinition::with_max_attempts` and five by default, is spent by refusals of the executor — an
error or a panic. The **maximum lifetime**, set with `TaskDefinition::with_max_lifetime` and five
deadlines by default, runs from the task's first start and is what bounds takeovers: a worker that
takes an expired task over spends no attempt, so a task whose workers keep dying is retried until
its lifetime runs out rather than after a handful of deaths. That bound is absolute: every deadline
the task is given is capped by it, so the executor holding the task is signalled no later than the
lifetime passes, the task is failed on the first pick afterwards, and a result returned past the
lifetime is refused rather than stored. Once either limit is spent the task is terminal and is never
picked up again — which is not the end of the job: the next iteration is planned from scratch, so a
permanently failing task delays work instead of blocking it forever.

Besides finishing and refusing, an executor can call a refusal final with
`TaskOutcome::TerminallyFailed` or a branch pointless with `TaskOutcome::SkippedBranch`, and a task
can declare which unreachable dependencies it still starts on with
`TaskDefinition::with_dependency_tolerance`. What each does to the task, to whatever waited on it,
and to the verdict its iteration ends with is on the items themselves; the
[`terminal_failure`](examples/terminal_failure.rs), [`skipped_branch`](examples/skipped_branch.rs)
and [`degraded_dependency`](examples/degraded_dependency.rs) examples run one each.

Old iterations do not pile up: each job keeps its most recent ones, set per job with
`JobBuilder::keep_iterations`, and the rest are deleted in the background. Turn it off with
`.no_cleanup()`. Only jobs the builder knows about are cleaned, so renaming a job's code leaves its
old state under the previous prefix for you to delete. Switching `JobStateCodecKind` on a bucket
that already holds state leaves everything written under the previous codec in place: those objects
are no longer recognized as iterations, so delete them yourself. Cleanup is best-effort by design —
a sweep that is dropped or fails leaves the tail in place until the next start-up and never delays,
blocks, or fails an iteration.

## Quick start

By default the S3 examples run against a local S3-compatible store, and the Azure and Google Cloud
Storage ones against the emulator of their own provider; [`examples/README.md`](examples/README.md)
has the commands that bring each up, run one, and point one at a provider's own service instead.

The shape of it:

```rust
use jobmanager::prelude::*;
use jobmanager::S3Config;

let manager = JobsManager::builder()
    .s3(s3_config)
    .workers(4)
    .job("simple job", |j| {
        j.add_task(
            TaskDefinition::new("my task code", Duration::from_secs(5)),
            task_fn(|_ctx| async move { Ok(b"done".to_vec().into()) }),
        );
    })
    .build()
    .await?;

let handle = manager.start()?;
handle.shutdown_on_signal().await?;
```

`JobsManager::builder()` is the only way in: it takes the storage backend, the jobs, and their
executors, and validates the description — its rustdoc lists what `build()` rejects, all of it
before the first iteration rather than during one.

An executor is anything implementing `TaskExecutor`; wrap an async closure with `task_fn`, or pass
an `Arc<YourStruct>` straight in. Returning a payload is what closes the task, so it cannot be left
hanging by forgetting to complete it; return `TaskOutcome::Deferred` to keep manual control.

The handle owns the pool — dropping it aborts every worker — so it is `#[must_use]`. Besides
`shutdown`, it can wait for work: `wait_for_iteration_completion` and `wait_for_job_completion`
block until the named job reaches the point they name, so nothing has to poll storage or sleep.
What each of them guarantees is on the method.

[`examples/`](examples/) holds a worked example of each shape the crate is used in — a fan-out with a
join task, executors that hold dependencies, several processes over one bucket, deadline takeovers,
attempt budgets, and adaptive scheduling. See [its README](examples/README.md) for the catalogue.

## Storage backends

| Builder call     | Feature                          | Backend                                                                                                          |
|------------------|----------------------------------|------------------------------------------------------------------------------------------------------------------|
| `.s3(config)`    | `storage-s3`, in the default set | production; one object per job, conditional writes for concurrency, read cache in front                          |
| `.azure(config)` | `storage-azure`                  | production, the same shape over an Azure Blob Storage container                                                  |
| `.gcs(config)`   | `storage-gcs`                    | production, the same shape over a Google Cloud Storage bucket                                                    |
| `.no_cache()`    | any of the above                 | the same backend without the cache                                                                               |
| `.in_memory()`   | none                             | tests and examples; conditional writes as above, but only the current iteration and nothing survives the process |

Every object backend answers a read, a write and a listing page with one request each, and pays the
same number of requests for every scenario a pool repeats — the register of those numbers is
`make quota`. Deleting old iterations is where they part: S3 carries a whole sweep in one
multi-object delete, Azure and Google Cloud Storage send one delete per iteration, and `make quota`
states that difference as separate numbers.

The backends themselves are not part of the public API — the builder constructs and wires them,
including the registry they read job settings from.

Job state serializes as either JSON (readable, debuggable) or CBOR (compact) — pick with
`JobStateCodecKind`.

## Reading job state

`JobStateReader` lists and reads the state a pool stores, for a tool that explains a job without
running one — an operator console, a diagnostic script. Build it from the configuration the pool
uses, with `JobStateReader::s3`, `::azure` or `::gcs`; it reads the state under that
configuration's prefix:

- `list_jobs` — every job that has state, each with the iterations the store holds, newest first,
  and what the listing says of each object: when it was last written, and its size.
- `list_iterations` — the same for one job.
- `read_iteration` — one iteration, as a `JobRun` holding a `TaskRun` per task.
  `TaskRun::condition(now)` says what a task's state means at a moment you name, by the rules the
  workers act on: running, lease expired, retry pending, past its lifetime, and so on.

What it never does: write, delete, take a task, or create the bucket or container — building a
reader fails when the container is not there, whatever the configuration allows. It shares no
client or cache with a pool, so it adds nothing to a pool's passes. It reads objects of either
codec, each by the codec its key names. A request the store refused with a status that clears on
its own is repeated under the configuration's retry policy, as a pool's are, so an error that
reaches you is one no repetition cleared. Cleanup goes on deleting old iterations while you read,
so an iteration a listing named reads as `None` once it is gone.

A call that meets no failure costs the listing pages or the one read its documentation names, and
the numbers it is held to are in the register `make quota` prints, among the scenarios a pool
repeats.

## Baggage

A task carries a baggage: text key-value entries the crate stores with the task and hands back
through `TaskRun::baggage`, but never reads. Three moments write it:

- **Definition** — `TaskDefinition::with_baggage`. Stored with the task from its creation, and kept
  for the task's whole life.
- **Start** — a hook set with `JobsManagerBuilder::start_baggage`, asked at every start of a task.
  What it returns is saved with the write that marks the task started, so it survives a worker that
  dies mid-execution.
- **Execution** — `TaskContext::set_baggage`, called by the executor. Saved with the write that ends
  the execution, whatever the task ends as; an execution that ends with no write, like one cut short
  by a shutdown, saves nothing.

Start and execution entries belong to one execution: the next start of the task drops them.
`TaskRun::baggage` lays them over the definition's entries, so a key both hold reads as the
execution's value. An entry past one of the `MAX_BAGGAGE_*` limits is refused with an error, never
dropped silently.

## Features

| Feature         | Default | What it brings                                                                                                                                                                       |
|-----------------|---------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `storage-s3`    | yes     | `.s3(config)`, `JobStateReader::s3` and the `aws-sdk-s3` / `aws-config` dependencies                                                                                                 |
| `storage-azure` | no      | `.azure(config)`, `JobStateReader::azure` and the `azure_storage_blob` / `azure_core` dependencies                                                                                   |
| `storage-gcs`   | no      | `.gcs(config)`, `JobStateReader::gcs` and the `google-cloud-auth` / `reqwest` / `http` dependencies                                                                                  |
| `metrics-otel`  | no      | `OtelMetrics`, the `MetricsSink` implementation over OpenTelemetry, and the `opentelemetry` dependency                                                                               |

At least one storage backend feature must be selected — `storage-s3`, `storage-azure` or
`storage-gcs` — and a selection with none fails to compile with a message saying so. `.in_memory()`
needs no feature, but it persists nothing, so it is not a backend to run work on. Pick the features
explicitly like this:

```toml
jobmanager = { git = "...", default-features = false, features = ["storage-s3", "metrics-otel"] }
```

## Observability

Job and task durations, storage latency, cache hit rate, task takeovers, and save-conflict retries
are written to a `MetricsSink`. Nothing is recorded until one is registered with
`.metrics(...)`. `OtelMetrics` implements it on top of OpenTelemetry and takes a `Meter` you own, so
the `metrics-otel` feature is only useful to a consumer that already depends on `opentelemetry`.

Without that feature the `opentelemetry` dependency is absent from your tree while every
measurement still reaches a sink of your own.

To link a task to the trace its execution runs in, return the trace id from a start hook set with
`.start_baggage(...)`, and read it back with `TaskRun::baggage`.

## Status

Version 0.2.0. The crate is extracted from a production system and is used there, but the public
API is not yet stable and it is not published to crates.io. Depend on it by git revision:

```toml
jobmanager = { git = "https://github.com/icegatetech/jobmanager", rev = "..." }
```

## Development

See [CONTRIBUTING.md](CONTRIBUTING.md). Tests need Docker — they start a real S3-compatible
container, and an emulator per provider for the Azure and Google Cloud Storage backends.

## License

Apache-2.0. See [LICENSE](LICENSE).
