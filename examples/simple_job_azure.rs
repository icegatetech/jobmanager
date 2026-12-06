// The same minimal job as `simple_job_s3`, with its state kept in an Azure Blob Storage container:
// the builder call that names the store is the only line the two differ in.

#![allow(missing_docs)]

mod harness;

use jobmanager::prelude::*;

#[tokio::main]
async fn main() -> Result<()> {
    harness::init_tracing()?;

    tracing::info!("Starting simple job example on azure");

    let manager = JobsManager::builder()
        .azure(harness::build_azure_config("simple-json-azure")?)
        .job("simple job", |j| {
            j.add_task(
                TaskDefinition::new("my task code", Duration::from_secs(5)),
                task_fn(|ctx| async move {
                    tracing::info!("Executing task: {}", ctx.task().id());
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    tracing::info!("Task completed: {}", ctx.task().id());
                    Ok(b"done".to_vec().into())
                }),
            );
        })
        .build()
        .await?;

    tracing::info!("Starting job manager (press Ctrl+C to stop)");
    let handle = manager.start()?;
    handle.shutdown_on_signal().await?;

    tracing::info!("Job manager stopped");
    Ok(())
}
