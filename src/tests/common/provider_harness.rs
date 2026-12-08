//! One provider for a test: the backend under test, and a probe that reads the same container
//! without going through it. The store is the one the whole test binary shares; the container or
//! bucket in it is the test's own.
//!
//! The trait exists because every integration test that reaches a real store is owed by every
//! provider, and a second copy of one per provider is what drifts apart.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};

use crate::execution::builder::JobsManagerBuilder;
use crate::infra::metrics::MetricsSink;
use crate::storage::backend::Backend;
use crate::storage::reader::JobStateReader;
use crate::storage::state_codec::JobStateCodecKind;
use crate::storage::{JobDefinitionRegistry, Storage};

/// Start of the name of the container or bucket a harness keeps its state objects in.
const PERIMETER_CONTAINER_NAME_PREFIX: &str = "provider-perimeter";

/// Number the next harness puts after [`PERIMETER_CONTAINER_NAME_PREFIX`].
static NEXT_PERIMETER_NUMBER: AtomicU64 = AtomicU64::new(1);

/// Name of a container or bucket no other harness of this process keeps its state in.
///
/// A harness may borrow a store the whole test binary shares, so a container of its own is what
/// keeps one case from reading what another wrote - whatever state prefixes and job codes the two
/// chose. Serves `S3ProviderHarness`, `AzureProviderHarness` and `GcsProviderHarness`.
fn allocate_perimeter_container_name() -> String {
    let number = NEXT_PERIMETER_NUMBER.fetch_add(1, Ordering::Relaxed);

    format!("{PERIMETER_CONTAINER_NAME_PREFIX}-{number}")
}

/// What a test asks a provider for.
///
/// A struct rather than a parameter list because the backend a case needs is described by several
/// independent choices, and only one case makes each of them.
pub struct ProviderStorageRequest {
    state_prefix: String,
    codec: JobStateCodecKind,
    list_page_size: Option<i32>,
    request_timeout: Option<Duration>,
    container_name: Option<String>,
    registry: Arc<dyn JobDefinitionRegistry>,
    metrics: Arc<dyn MetricsSink>,
}

impl ProviderStorageRequest {
    /// State objects under `state_prefix`, encoded by `codec`, with the provider's own default
    /// listing page size.
    pub fn new(
        state_prefix: impl Into<String>,
        codec: JobStateCodecKind,
        registry: Arc<dyn JobDefinitionRegistry>,
        metrics: Arc<dyn MetricsSink>,
    ) -> Self {
        Self {
            state_prefix: state_prefix.into(),
            codec,
            list_page_size: None,
            request_timeout: None,
            container_name: None,
            registry,
            metrics,
        }
    }

    /// Asks for a listing page small enough that a case can make cleanup page at all.
    #[must_use]
    pub const fn with_list_page_size(mut self, list_page_size: i32) -> Self {
        self.list_page_size = Some(list_page_size);
        self
    }

    /// Asks for a request timeout shorter than the provider's default, which is what a case about
    /// deadlines needs so a request cannot outlive the deadline it is racing.
    #[must_use]
    pub const fn with_request_timeout(mut self, request_timeout: Duration) -> Self {
        self.request_timeout = Some(request_timeout);
        self
    }

    /// Asks for a container other than the harness's own, which is what a case about one that is
    /// not there needs.
    #[must_use]
    pub fn with_container_name(mut self, container_name: impl Into<String>) -> Self {
        self.container_name = Some(container_name.into());
        self
    }

    /// Container the request names: `harness_container_name` unless the case asked for another.
    fn pick_container_name<'a>(&'a self, harness_container_name: &'a str) -> &'a str {
        self.container_name.as_deref().unwrap_or(harness_container_name)
    }
}

#[async_trait]
pub trait ProviderHarness: Send + Sync {
    /// Name of the provider, which a parameterized test puts in its diagnostics.
    fn provider_name(&self) -> &'static str;

    /// The backend under test, connected to this harness's container.
    async fn build_storage(
        &self,
        request: &ProviderStorageRequest,
    ) -> Result<Arc<dyn Storage>, Box<dyn std::error::Error>>;

    /// The provider's backend itself, without the storage built over it, so a case can call what
    /// the backend answers a listing with before anything decides what the answer means.
    async fn build_backend(
        &self,
        request: &ProviderStorageRequest,
    ) -> Result<Box<dyn Backend>, Box<dyn std::error::Error>>;

    /// Points `builder` at this harness's container under `state_prefix`.
    ///
    /// The way in for a case about the public builder itself, which constructs the backend from a
    /// provider's own configuration rather than taking a [`Storage`] - naming one provider there
    /// would tie the case to it.
    fn attach_storage(&self, builder: JobsManagerBuilder, state_prefix: &str) -> JobsManagerBuilder;

    /// Keys of the state objects under `state_prefix`, in ascending order, read by a client of the
    /// test itself rather than by the backend under test.
    async fn read_state_keys(&self, state_prefix: &str) -> Result<Vec<String>, Box<dyn std::error::Error>>;

    /// Bytes of the object stored under `key`, read by a client of the test itself rather than by
    /// the backend under test.
    async fn read_state_object(&self, key: &str) -> Result<Vec<u8>, Box<dyn std::error::Error>>;

    /// When the store says the object under `key` was last written, as the object's own metadata
    /// names it - read by a client of the test itself, by the store's clock. S3 answers it as an
    /// HTTP date and Azure in whole seconds, so on those two nothing finer than the second is
    /// named.
    async fn read_state_object_last_modified(&self, key: &str) -> Result<DateTime<Utc>, Box<dyn std::error::Error>>;

    /// The reader of the stored state over the container `request` names, built the way the public
    /// constructor of this provider builds one, with every request it makes reported to the
    /// request's metrics.
    async fn build_reader(
        &self,
        request: &ProviderStorageRequest,
    ) -> Result<JobStateReader, Box<dyn std::error::Error>>;

    /// Stores `body` under `key` through a client of the test itself, so a case can put an object
    /// beside the state that no backend would write.
    async fn write_state_object(&self, key: &str, body: Vec<u8>) -> Result<(), Box<dyn std::error::Error>>;

    /// Deletes the object under `key` through a client of the test itself, the way cleanup would
    /// remove it under a reader.
    async fn delete_state_object(&self, key: &str) -> Result<(), Box<dyn std::error::Error>>;

    /// Whether the container `container_name` is there, asked by a client of the test itself.
    ///
    /// Only the provider's "not found" reads as `false`; every other refusal is an error, so a store
    /// that answered `500` cannot pass for one that holds no such container.
    async fn has_container(&self, container_name: &str) -> Result<bool, Box<dyn std::error::Error>>;
}

#[cfg(feature = "storage-s3")]
mod s3 {
    use std::sync::Arc;

    use async_trait::async_trait;
    use chrono::{DateTime, Utc};
    use tokio::sync::OnceCell;

    use super::{ProviderHarness, ProviderStorageRequest, allocate_perimeter_container_name};
    use crate::execution::builder::JobsManagerBuilder;
    use crate::storage::Storage;
    use crate::storage::backend::Backend;
    use crate::storage::reader::JobStateReader;
    use crate::storage::s3::{S3Backend, S3Config};
    use crate::storage::state_codec::JobStateCodecKind;
    use crate::tests::common::s3_container::S3TestContainer;
    use crate::tests::common::shared_container::SharedContainer;

    /// Region the test store is addressed with; an S3-compatible store ignores it, but the SDK
    /// requires one.
    const PERIMETER_REGION: &str = "us-east-1";

    /// The S3-compatible store of the whole test binary, started by the first case that asks for it.
    static SHARED_CONTAINER: OnceCell<SharedContainer<S3TestContainer>> = OnceCell::const_new();

    /// The S3-compatible store of the whole test binary, with a bucket of the test's own.
    pub struct S3ProviderHarness {
        container: Arc<S3TestContainer>,
        /// Container or bucket of this harness alone; see [`allocate_perimeter_container_name`].
        container_name: String,
        probe: aws_sdk_s3::Client,
    }

    impl S3ProviderHarness {
        /// Borrows the store of the whole test binary, with a bucket of the test's own; see [`SharedContainer`].
        ///
        /// # Errors
        ///
        /// Returns an error when the container does not start or become reachable.
        pub async fn shared() -> Result<Self, Box<dyn std::error::Error>> {
            let container = SharedContainer::borrow_container(&SHARED_CONTAINER, S3TestContainer::start).await?;
            let probe = build_probe(&container).await;

            Ok(Self {
                container,
                container_name: allocate_perimeter_container_name(),
                probe,
            })
        }

        /// Configuration of the backend under test, shared by everything the harness builds from
        /// a request.
        fn build_perimeter_config(
            &self,
            request: &ProviderStorageRequest,
        ) -> Result<S3Config, crate::core::error::Error> {
            let mut config = S3Config::new(request.pick_container_name(&self.container_name), PERIMETER_REGION)
                .with_endpoint(self.container.endpoint())
                .with_static_credentials(self.container.username(), self.container.password(), None)
                .with_state_prefix(&request.state_prefix)
                .with_job_state_codec(request.codec);
            if let Some(list_page_size) = request.list_page_size {
                config = config.with_list_page_size(list_page_size)?;
            }
            if let Some(request_timeout) = request.request_timeout {
                config = config.with_request_timeout(request_timeout);
            }

            Ok(config)
        }
    }

    /// S3 client belonging to the test, so what the backend stored is read without going through
    /// it.
    async fn build_probe(container: &S3TestContainer) -> aws_sdk_s3::Client {
        let credentials =
            aws_sdk_s3::config::Credentials::new(container.username(), container.password(), None, None, "test-probe");
        let sdk_config = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .region(aws_config::Region::new(PERIMETER_REGION))
            .credentials_provider(credentials)
            .load()
            .await;

        aws_sdk_s3::Client::from_conf(
            aws_sdk_s3::config::Builder::from(&sdk_config)
                .endpoint_url(container.endpoint().to_string())
                .force_path_style(true)
                .build(),
        )
    }

    #[async_trait]
    impl ProviderHarness for S3ProviderHarness {
        fn provider_name(&self) -> &'static str {
            "s3"
        }

        async fn build_storage(
            &self,
            request: &ProviderStorageRequest,
        ) -> Result<Arc<dyn Storage>, Box<dyn std::error::Error>> {
            let config = self.build_perimeter_config(request)?;

            Ok(
                Arc::new(S3Backend::build(config, Arc::clone(&request.registry), Arc::clone(&request.metrics)).await?)
                    as Arc<dyn Storage>,
            )
        }

        async fn build_backend(
            &self,
            request: &ProviderStorageRequest,
        ) -> Result<Box<dyn Backend>, Box<dyn std::error::Error>> {
            let config = self.build_perimeter_config(request)?;
            let (store, _) = S3Backend::connect(&config, Arc::clone(&request.metrics)).await?;

            Ok(Box::new(store))
        }

        fn attach_storage(&self, builder: JobsManagerBuilder, state_prefix: &str) -> JobsManagerBuilder {
            builder.s3(S3Config::new(&self.container_name, PERIMETER_REGION)
                .with_endpoint(self.container.endpoint())
                .with_static_credentials(self.container.username(), self.container.password(), None)
                .with_state_prefix(state_prefix)
                .with_job_state_codec(JobStateCodecKind::Json))
        }

        async fn read_state_keys(&self, state_prefix: &str) -> Result<Vec<String>, Box<dyn std::error::Error>> {
            let mut keys = Vec::new();
            let mut continuation_token = None;

            loop {
                let listed = self
                    .probe
                    .list_objects_v2()
                    .bucket(&self.container_name)
                    .prefix(state_prefix)
                    .set_continuation_token(continuation_token)
                    .send()
                    .await?;

                keys.extend(listed.contents().iter().filter_map(|object| object.key().map(String::from)));

                continuation_token = listed.next_continuation_token().map(String::from);
                if continuation_token.is_none() {
                    break;
                }
            }

            keys.sort();
            Ok(keys)
        }

        async fn read_state_object(&self, key: &str) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
            let object = self.probe.get_object().bucket(&self.container_name).key(key).send().await?;

            Ok(object.body.collect().await?.into_bytes().to_vec())
        }

        async fn read_state_object_last_modified(
            &self,
            key: &str,
        ) -> Result<DateTime<Utc>, Box<dyn std::error::Error>> {
            let head = self.probe.head_object().bucket(&self.container_name).key(key).send().await?;
            let last_modified = head
                .last_modified()
                .ok_or_else(|| format!("the store named no last-modified time for {key}"))?;

            Ok(
                DateTime::from_timestamp(last_modified.secs(), last_modified.subsec_nanos())
                    .ok_or_else(|| format!("the last-modified time of {key} is out of range"))?,
            )
        }

        async fn build_reader(
            &self,
            request: &ProviderStorageRequest,
        ) -> Result<JobStateReader, Box<dyn std::error::Error>> {
            let config = self.build_perimeter_config(request)?;

            Ok(JobStateReader::from_s3_config(config, Arc::clone(&request.metrics)).await?)
        }

        async fn write_state_object(&self, key: &str, body: Vec<u8>) -> Result<(), Box<dyn std::error::Error>> {
            self.probe
                .put_object()
                .bucket(&self.container_name)
                .key(key)
                .body(aws_sdk_s3::primitives::ByteStream::from(body))
                .send()
                .await?;

            Ok(())
        }

        async fn delete_state_object(&self, key: &str) -> Result<(), Box<dyn std::error::Error>> {
            self.probe.delete_object().bucket(&self.container_name).key(key).send().await?;

            Ok(())
        }

        async fn has_container(&self, container_name: &str) -> Result<bool, Box<dyn std::error::Error>> {
            match self.probe.head_bucket().bucket(container_name).send().await {
                Ok(_) => Ok(true),
                Err(aws_sdk_s3::error::SdkError::ServiceError(service_error))
                    if service_error.raw().status().as_u16() == 404 =>
                {
                    Ok(false)
                }
                Err(e) => Err(Box::new(e)),
            }
        }
    }
}

#[cfg(feature = "storage-azure")]
mod azure {
    use std::sync::Arc;

    use async_trait::async_trait;
    use azure_core::http::RequestContent;
    use azure_storage_blob::BlobContainerClient;
    use azure_storage_blob::models::{BlobClientGetPropertiesResultHeaders, BlobContainerClientListBlobsOptions};
    use chrono::{DateTime, Utc};
    use futures_util::TryStreamExt;
    use tokio::sync::OnceCell;

    use super::{ProviderHarness, ProviderStorageRequest, allocate_perimeter_container_name};
    use crate::execution::builder::JobsManagerBuilder;
    use crate::storage::Storage;
    use crate::storage::azure::{AzureBackend, AzureConfig};
    use crate::storage::backend::Backend;
    use crate::storage::reader::JobStateReader;
    use crate::storage::state_codec::JobStateCodecKind;
    use crate::tests::common::azure_container::AzureTestContainer;
    use crate::tests::common::shared_container::SharedContainer;

    /// The Azure Blob Storage emulator of the whole test binary, started by the first case that
    /// asks for it.
    static SHARED_CONTAINER: OnceCell<SharedContainer<AzureTestContainer>> = OnceCell::const_new();

    /// The Azure Blob Storage emulator of the whole test binary, with a container of the test's own.
    pub struct AzureProviderHarness {
        container: Arc<AzureTestContainer>,
        /// Container or bucket of this harness alone; see [`allocate_perimeter_container_name`].
        container_name: String,
        /// Client belonging to the test, so what the backend stored is read without going through
        /// it. What it does not share with the backend is the key layout and the `Storage`
        /// implementation, which is what the assertions are about.
        probe: BlobContainerClient,
    }

    impl AzureProviderHarness {
        /// Borrows the emulator of the whole test binary, with a container of the test's own; see [`SharedContainer`].
        ///
        /// # Errors
        ///
        /// Returns an error when the container does not start or become reachable, or when the
        /// probe cannot be built against it.
        pub async fn shared() -> Result<Self, Box<dyn std::error::Error>> {
            let container = SharedContainer::borrow_container(&SHARED_CONTAINER, AzureTestContainer::start).await?;
            let container_name = allocate_perimeter_container_name();
            let probe = container.build_container_client(&container_name)?;

            Ok(Self {
                container,
                container_name,
                probe,
            })
        }

        /// Configuration of the backend under test, shared by everything the harness builds from
        /// a request.
        fn build_perimeter_config(
            &self,
            request: &ProviderStorageRequest,
        ) -> Result<AzureConfig, crate::core::error::Error> {
            let mut config = AzureConfig::new(
                self.container.endpoint(),
                AzureTestContainer::account(),
                AzureTestContainer::account_key(),
                request.pick_container_name(&self.container_name),
            )
            .with_state_prefix(&request.state_prefix)
            .with_job_state_codec(request.codec);
            if let Some(list_page_size) = request.list_page_size {
                config = config.with_list_page_size(list_page_size)?;
            }
            if let Some(request_timeout) = request.request_timeout {
                config = config.with_request_timeout(request_timeout);
            }

            Ok(config)
        }
    }

    #[async_trait]
    impl ProviderHarness for AzureProviderHarness {
        fn provider_name(&self) -> &'static str {
            "azure"
        }

        async fn build_storage(
            &self,
            request: &ProviderStorageRequest,
        ) -> Result<Arc<dyn Storage>, Box<dyn std::error::Error>> {
            let config = self.build_perimeter_config(request)?;

            Ok(
                Arc::new(
                    AzureBackend::build(config, Arc::clone(&request.registry), Arc::clone(&request.metrics)).await?,
                ) as Arc<dyn Storage>,
            )
        }

        async fn build_backend(
            &self,
            request: &ProviderStorageRequest,
        ) -> Result<Box<dyn Backend>, Box<dyn std::error::Error>> {
            let config = self.build_perimeter_config(request)?;
            let (store, _) = AzureBackend::connect(&config, Arc::clone(&request.metrics)).await?;

            Ok(Box::new(store))
        }

        fn attach_storage(&self, builder: JobsManagerBuilder, state_prefix: &str) -> JobsManagerBuilder {
            builder.azure(
                AzureConfig::new(
                    self.container.endpoint(),
                    AzureTestContainer::account(),
                    AzureTestContainer::account_key(),
                    &self.container_name,
                )
                .with_state_prefix(state_prefix)
                .with_job_state_codec(JobStateCodecKind::Json),
            )
        }

        async fn read_state_keys(&self, state_prefix: &str) -> Result<Vec<String>, Box<dyn std::error::Error>> {
            let options = BlobContainerClientListBlobsOptions {
                prefix: Some(state_prefix.to_string()),
                ..Default::default()
            };
            let mut pages = self.probe.list_blobs(Some(options))?.into_pages();

            let mut keys = Vec::new();
            while let Some(page) = pages.try_next().await? {
                keys.extend(page.into_model()?.blob_items.into_iter().filter_map(|blob| blob.name));
            }

            keys.sort();
            Ok(keys)
        }

        async fn read_state_object(&self, key: &str) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
            let downloaded = self.probe.blob_client(key).download(None).await?;

            Ok(downloaded.body.collect().await?.to_vec())
        }

        async fn read_state_object_last_modified(
            &self,
            key: &str,
        ) -> Result<DateTime<Utc>, Box<dyn std::error::Error>> {
            let properties = self.probe.blob_client(key).get_properties(None).await?;
            let last_modified = properties
                .last_modified()?
                .ok_or_else(|| format!("the store named no last-modified time for {key}"))?;

            Ok(
                DateTime::from_timestamp(last_modified.unix_timestamp(), last_modified.nanosecond())
                    .ok_or_else(|| format!("the last-modified time of {key} is out of range"))?,
            )
        }

        async fn build_reader(
            &self,
            request: &ProviderStorageRequest,
        ) -> Result<JobStateReader, Box<dyn std::error::Error>> {
            let config = self.build_perimeter_config(request)?;

            Ok(JobStateReader::from_azure_config(config, Arc::clone(&request.metrics)).await?)
        }

        async fn write_state_object(&self, key: &str, body: Vec<u8>) -> Result<(), Box<dyn std::error::Error>> {
            self.probe.blob_client(key).upload(RequestContent::from(body), None).await?;

            Ok(())
        }

        async fn delete_state_object(&self, key: &str) -> Result<(), Box<dyn std::error::Error>> {
            self.probe.blob_client(key).delete(None).await?;

            Ok(())
        }

        async fn has_container(&self, container_name: &str) -> Result<bool, Box<dyn std::error::Error>> {
            // Bound before the request: the error the build can fail with is not `Send`, so it must
            // not be alive across the await.
            let container_client = self.container.build_container_client(container_name)?;

            Ok(container_client.exists().await?)
        }
    }
}

#[cfg(feature = "storage-gcs")]
mod gcs {
    use std::sync::Arc;

    use async_trait::async_trait;
    use chrono::{DateTime, Utc};
    use serde::Deserialize;
    use tokio::sync::OnceCell;

    use super::{ProviderHarness, ProviderStorageRequest, allocate_perimeter_container_name};
    use crate::execution::builder::JobsManagerBuilder;
    use crate::storage::Storage;
    use crate::storage::backend::Backend;
    use crate::storage::gcs::{GcsBackend, GcsConfig};
    use crate::storage::reader::JobStateReader;
    use crate::storage::state_codec::JobStateCodecKind;
    use crate::tests::common::gcs_container::GcsTestContainer;
    use crate::tests::common::shared_container::SharedContainer;

    /// Project the perimeter's bucket is created under. The emulator accepts any name; the service
    /// would check it.
    const PERIMETER_PROJECT_ID: &str = "jobmanager-perimeter";

    /// The Google Cloud Storage emulator of the whole test binary, started by the first case that
    /// asks for it.
    static SHARED_CONTAINER: OnceCell<SharedContainer<GcsTestContainer>> = OnceCell::const_new();

    /// The Google Cloud Storage emulator of the whole test binary, with a bucket of the test's own.
    pub struct GcsProviderHarness {
        container: Arc<GcsTestContainer>,
        /// Container or bucket of this harness alone; see [`allocate_perimeter_container_name`].
        container_name: String,
        probe: reqwest::Client,
    }

    impl GcsProviderHarness {
        /// Borrows the emulator of the whole test binary, with a bucket of the test's own; see [`SharedContainer`].
        ///
        /// # Errors
        ///
        /// Returns an error when the container does not start or become reachable, or when the
        /// probe cannot be built.
        pub async fn shared() -> Result<Self, Box<dyn std::error::Error>> {
            let container = SharedContainer::borrow_container(&SHARED_CONTAINER, GcsTestContainer::start).await?;

            Ok(Self {
                container,
                container_name: allocate_perimeter_container_name(),
                probe: reqwest::Client::builder().build()?,
            })
        }

        /// Configuration of the backend under test, shared by everything the harness builds from
        /// a request.
        fn build_request_config(
            &self,
            request: &ProviderStorageRequest,
        ) -> Result<GcsConfig, crate::core::error::Error> {
            let mut config = build_perimeter_config(
                self.container.endpoint(),
                request.pick_container_name(&self.container_name),
                &request.state_prefix,
                request.codec,
            );
            if let Some(list_page_size) = request.list_page_size {
                config = config.with_list_page_size(list_page_size)?;
            }
            if let Some(request_timeout) = request.request_timeout {
                config = config.with_request_timeout(request_timeout);
            }

            Ok(config)
        }
    }

    /// One entry of a listing as the probe reads it.
    ///
    /// Declared here rather than taken from `gcs_client`, so what the assertions read is parsed by
    /// the test and not by the code under test - the same principle the Azure probe follows by
    /// sharing neither the key layout nor the `Storage` implementation.
    #[derive(Deserialize)]
    struct ProbeListedObject {
        name: String,
    }

    /// The metadata of one object as the probe reads it, declared here for the reason
    /// [`ProbeListedObject`] is.
    #[derive(Deserialize)]
    struct ProbeObjectMetadata {
        updated: DateTime<Utc>,
    }

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct ProbeListedPage {
        #[serde(default)]
        items: Vec<ProbeListedObject>,
        next_page_token: Option<String>,
    }

    /// Configuration of the backend under test: anonymous, because the emulator serves no
    /// credentials, and with the project a bucket is created under.
    fn build_perimeter_config(
        endpoint: &str,
        bucket_name: &str,
        state_prefix: &str,
        codec: JobStateCodecKind,
    ) -> GcsConfig {
        GcsConfig::new(endpoint, bucket_name)
            .with_anonymous_access()
            .with_project_id(PERIMETER_PROJECT_ID)
            .with_state_prefix(state_prefix)
            .with_job_state_codec(codec)
    }

    #[async_trait]
    impl ProviderHarness for GcsProviderHarness {
        fn provider_name(&self) -> &'static str {
            "gcs"
        }

        async fn build_storage(
            &self,
            request: &ProviderStorageRequest,
        ) -> Result<Arc<dyn Storage>, Box<dyn std::error::Error>> {
            let config = self.build_request_config(request)?;

            Ok(
                Arc::new(GcsBackend::build(config, Arc::clone(&request.registry), Arc::clone(&request.metrics)).await?)
                    as Arc<dyn Storage>,
            )
        }

        async fn build_backend(
            &self,
            request: &ProviderStorageRequest,
        ) -> Result<Box<dyn Backend>, Box<dyn std::error::Error>> {
            let config = self.build_request_config(request)?;
            let (store, _) = GcsBackend::connect(&config, Arc::clone(&request.metrics)).await?;

            Ok(Box::new(store))
        }

        fn attach_storage(&self, builder: JobsManagerBuilder, state_prefix: &str) -> JobsManagerBuilder {
            builder.gcs(build_perimeter_config(
                self.container.endpoint(),
                &self.container_name,
                state_prefix,
                JobStateCodecKind::Json,
            ))
        }

        async fn read_state_keys(&self, state_prefix: &str) -> Result<Vec<String>, Box<dyn std::error::Error>> {
            let mut keys = Vec::new();
            let mut page_token: Option<String> = None;

            loop {
                let mut url = format!(
                    "{}/storage/v1/b/{}/o?prefix={state_prefix}",
                    self.container.endpoint(),
                    self.container_name
                );
                if let Some(page_token) = &page_token {
                    url.push_str("&pageToken=");
                    url.push_str(page_token);
                }

                let listed_page: ProbeListedPage = self.probe.get(url).send().await?.error_for_status()?.json().await?;

                keys.extend(listed_page.items.into_iter().map(|object| object.name));

                page_token = listed_page.next_page_token;
                if page_token.is_none() {
                    break;
                }
            }

            keys.sort();
            Ok(keys)
        }

        async fn read_state_object(&self, key: &str) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
            // `/` in an object name is escaped in the path segment; state keys carry nothing else
            // that needs it.
            let url = format!(
                "{}/storage/v1/b/{}/o/{}?alt=media",
                self.container.endpoint(),
                self.container_name,
                key.replace('/', "%2F")
            );

            Ok(self.probe.get(url).send().await?.error_for_status()?.bytes().await?.to_vec())
        }

        async fn read_state_object_last_modified(
            &self,
            key: &str,
        ) -> Result<DateTime<Utc>, Box<dyn std::error::Error>> {
            let url = format!(
                "{}/storage/v1/b/{}/o/{}",
                self.container.endpoint(),
                self.container_name,
                key.replace('/', "%2F")
            );
            let metadata: ProbeObjectMetadata = self.probe.get(url).send().await?.error_for_status()?.json().await?;

            Ok(metadata.updated)
        }

        async fn build_reader(
            &self,
            request: &ProviderStorageRequest,
        ) -> Result<JobStateReader, Box<dyn std::error::Error>> {
            let config = self.build_request_config(request)?;

            Ok(JobStateReader::from_gcs_config(config, Arc::clone(&request.metrics)).await?)
        }

        async fn write_state_object(&self, key: &str, body: Vec<u8>) -> Result<(), Box<dyn std::error::Error>> {
            let url = format!(
                "{}/upload/storage/v1/b/{}/o?uploadType=media&name={}",
                self.container.endpoint(),
                self.container_name,
                key.replace('/', "%2F")
            );

            self.probe.post(url).body(body).send().await?.error_for_status()?;
            Ok(())
        }

        async fn delete_state_object(&self, key: &str) -> Result<(), Box<dyn std::error::Error>> {
            let url = format!(
                "{}/storage/v1/b/{}/o/{}",
                self.container.endpoint(),
                self.container_name,
                key.replace('/', "%2F")
            );

            self.probe.delete(url).send().await?.error_for_status()?;
            Ok(())
        }

        async fn has_container(&self, container_name: &str) -> Result<bool, Box<dyn std::error::Error>> {
            let response = self
                .probe
                .get(format!("{}/storage/v1/b/{container_name}", self.container.endpoint()))
                .send()
                .await?;
            let status = response.status();

            if status.is_success() {
                return Ok(true);
            }
            if status == reqwest::StatusCode::NOT_FOUND {
                return Ok(false);
            }

            Err(format!("the emulator answered {status} when asked about bucket {container_name}").into())
        }
    }
}

#[cfg(feature = "storage-azure")]
pub use azure::AzureProviderHarness;
#[cfg(feature = "storage-gcs")]
pub use gcs::GcsProviderHarness;
#[cfg(feature = "storage-s3")]
pub use s3::S3ProviderHarness;
