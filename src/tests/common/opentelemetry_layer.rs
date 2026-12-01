//! An OpenTelemetry layer over `tracing`, for a case about the trace an execution records.

/// Installs a `tracing-opentelemetry` layer over an SDK tracer as the default of the calling thread,
/// for as long as the guard lives. The tracer exports nothing: the trace ids it hands out are all a
/// case reads.
///
/// The default of one thread rather than the global subscriber, which every case shares and which
/// can be set only once - so a case installing it runs on a current-thread runtime, the one flavor
/// whose tasks, the pool's included, all run on the thread that installed it.
pub fn install_opentelemetry_layer() -> tracing::subscriber::DefaultGuard {
    use opentelemetry::trace::TracerProvider as _;
    use tracing_subscriber::layer::SubscriberExt as _;

    let tracer = opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .build()
        .tracer("jobmanager_test");
    tracing::subscriber::set_default(
        tracing_subscriber::registry().with(tracing_opentelemetry::layer().with_tracer(tracer)),
    )
}
