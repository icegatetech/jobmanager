use std::{sync::Arc, time::Duration};

use chrono::SubsecRound;
use tokio_util::sync::CancellationToken;

use super::common::persist_completed_iterations;
use super::common::provider_harness::{ProviderHarness, ProviderStorageRequest};
use crate::core::job::{JobCode, JobDefinition, JobDefinitionId, TaskLimits};
use crate::core::registry::JobRegistry;
use crate::core::task::{TaskCode, TaskDefinition};
use crate::execution::executor::{TaskOutcome, task_fn};
use crate::infra::metrics::NoopMetrics;
use crate::storage::JobDefinitionRegistry;
use crate::storage::backend::ListingRequest;
use crate::storage::state_codec::JobStateCodecKind;

/// Prefix the case keeps its state objects under.
const STATE_PREFIX: &str = "jobs";

/// Page large enough that the one object the case writes cannot be split from its listing.
const LISTING_PAGE_SIZE: i32 = 100;

fn build_job_definition(job_code: &JobCode) -> Result<JobDefinition, Box<dyn std::error::Error>> {
    let executor = task_fn(|_ctx| async { Ok(TaskOutcome::Completed(b"done".to_vec())) });
    let task_def = TaskDefinition::new(TaskCode::new("listing_task"), Duration::from_secs(5));

    Ok(JobDefinition::new(
        JobDefinitionId::new(),
        job_code.clone(),
        vec![(task_def, executor)],
        Vec::new(),
        Vec::new(),
        TaskLimits::default(),
    )?)
}

/// A listing names, for every state object, when it was last written and how long it is, so a
/// caller that only lists learns both without reading the object.
///
/// The expectation comes from the probe: the length of the bytes it reads from the store, and the
/// last-modified time the object's own metadata names. Both instants are the store's clock, never
/// the host's, which runs apart from it. They are compared at whole seconds, the finest that S3's
/// `HEAD` - an HTTP date - and Azure's properties name; a listing may name a finer one.
async fn run_listed_state_objects_carry_last_modified_and_size(
    harness: &dyn ProviderHarness,
) -> Result<(), Box<dyn std::error::Error>> {
    let job_code = JobCode::new("listing_metadata_job");
    let job_prefix = format!("{STATE_PREFIX}/{job_code}/");
    let registry =
        Arc::new(JobRegistry::new(vec![build_job_definition(&job_code)?])?) as Arc<dyn JobDefinitionRegistry>;
    let request = ProviderStorageRequest::new(STATE_PREFIX, JobStateCodecKind::Json, registry, Arc::new(NoopMetrics));
    let storage = harness.build_storage(&request).await?;
    let backend = harness.build_backend(&request).await?;

    persist_completed_iterations(storage.as_ref(), &job_code, [0]).await?;

    let keys = harness.read_state_keys(&job_prefix).await?;
    assert_eq!(
        keys.len(),
        1,
        "{}: one iteration is one object",
        harness.provider_name()
    );
    let stored_length = harness.read_state_object(&keys[0]).await?.len() as u64;
    assert_ne!(
        stored_length,
        0,
        "{}: the object read is not empty",
        harness.provider_name()
    );
    let stored_last_modified = harness.read_state_object_last_modified(&keys[0]).await?;

    let listed_page = backend
        .list_objects(
            ListingRequest {
                prefix: &job_prefix,
                start_key: None,
                page_size: LISTING_PAGE_SIZE,
                cursor: None,
            },
            &CancellationToken::new(),
        )
        .await?;

    assert_eq!(listed_page.objects.len(), 1, "{}", harness.provider_name());
    let listed = &listed_page.objects[0];
    assert_eq!(listed.key, keys[0], "{}", harness.provider_name());
    assert_eq!(listed.size, Some(stored_length), "{}: size", harness.provider_name());
    let last_modified = listed
        .last_modified
        .ok_or_else(|| format!("{}: the listing named no last-modified time", harness.provider_name()))?;
    assert_eq!(
        last_modified.trunc_subsecs(0),
        stored_last_modified.trunc_subsecs(0),
        "{}: the listing names the instant the object's own metadata names",
        harness.provider_name()
    );

    Ok(())
}

#[cfg(feature = "storage-s3")]
#[tokio::test]
async fn listed_state_objects_carry_last_modified_and_size_on_s3() -> Result<(), Box<dyn std::error::Error>> {
    super::common::init_tracing();
    run_listed_state_objects_carry_last_modified_and_size(
        &super::common::provider_harness::S3ProviderHarness::shared().await?,
    )
    .await
}

#[cfg(feature = "storage-azure")]
#[tokio::test]
async fn listed_state_objects_carry_last_modified_and_size_on_azure() -> Result<(), Box<dyn std::error::Error>> {
    super::common::init_tracing();
    run_listed_state_objects_carry_last_modified_and_size(
        &super::common::provider_harness::AzureProviderHarness::shared().await?,
    )
    .await
}

#[cfg(feature = "storage-gcs")]
#[tokio::test]
async fn listed_state_objects_carry_last_modified_and_size_on_gcs() -> Result<(), Box<dyn std::error::Error>> {
    super::common::init_tracing();
    run_listed_state_objects_carry_last_modified_and_size(
        &super::common::provider_harness::GcsProviderHarness::shared().await?,
    )
    .await
}
