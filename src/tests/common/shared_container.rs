//! One Docker container per provider for the whole test binary.
//!
//! A Docker container per case is what an isolated store costs, and the Google Cloud Storage
//! emulator, started under emulation on an arm64 host, takes seconds to answer. A case is kept
//! apart from the others by a container or bucket of its own inside the shared store, which costs
//! one request rather than one start.

use std::error::Error;
use std::future::Future;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;

use tokio::sync::OnceCell;

/// A started container the process can name to the Docker daemon.
pub trait StartedContainer: Send + Sync + 'static {
    /// Id the Docker daemon knows the container by.
    fn container_id(&self) -> &str;
}

/// A container started once and kept until the test process exits.
pub struct SharedContainer<C> {
    container: Arc<C>,
    /// Held rather than dropped: the remover outlives the process by design, and a `Child` nobody
    /// holds is the zombie clippy refuses.
    _remover: Child,
}

impl<C: StartedContainer> SharedContainer<C> {
    /// The container in `cell`, started by `start` on the first call of the process.
    ///
    /// `start` runs on a runtime of its own: the runtime of the case that happened to come first
    /// ends with that case, and a container started on it would be left holding a client of a
    /// runtime that is gone.
    ///
    /// # Errors
    ///
    /// Returns an error when `start` fails or the remover cannot be spawned. A failed start leaves
    /// `cell` empty, so the next case tries again.
    pub async fn borrow_container<F, Fut>(cell: &'static OnceCell<Self>, start: F) -> Result<Arc<C>, Box<dyn Error>>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<C, Box<dyn Error>>>,
    {
        let shared = cell
            .get_or_try_init(|| async {
                tokio::task::spawn_blocking(move || Self::start_container(start))
                    .await?
                    .map_err(Box::<dyn Error>::from)
            })
            .await?;

        Ok(Arc::clone(&shared.container))
    }

    /// Starts the container on a runtime of its own and arranges its removal.
    ///
    /// The error is text: the boxed error of `start` is not `Send`, and this runs on a blocking
    /// thread.
    fn start_container<F, Fut>(start: F) -> Result<Self, String>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<C, Box<dyn Error>>>,
    {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|err| err.to_string())?;
        let container = runtime.block_on(start()).map_err(|err| err.to_string())?;
        let remover = Self::spawn_remover(container.container_id()).map_err(|err| err.to_string())?;

        Ok(Self {
            container: Arc::new(container),
            _remover: remover,
        })
    }

    /// Spawns a shell that removes `container_id` once this process has exited.
    ///
    /// A shared container lives in a static, and a static is never dropped, so the drop that
    /// removes a container per case never runs for it. The shell ignores the `SIGINT` a Ctrl-C
    /// sends to the whole foreground group, which is what stops it dying together with the tests.
    fn spawn_remover(container_id: &str) -> std::io::Result<Child> {
        Command::new("sh")
            .arg("-c")
            .arg(r#"trap '' INT; while kill -0 "$1" 2>/dev/null; do sleep 1; done; docker rm --force --volumes "$2""#)
            .arg("shared-container-remover")
            .arg(std::process::id().to_string())
            .arg(container_id)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
    }
}
