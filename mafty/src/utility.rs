#[cfg(feature = "otel")]
use core::error::Error;
#[cfg(feature = "otel")]
use opentelemetry_sdk::metrics::SdkMeterProvider;
use tracing_subscriber::EnvFilter;

/// Initializes structured logging configured by the standard logging
/// environment variables.
pub fn initialize_tracing() {
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(EnvFilter::from_default_env())
        .init();
}

/// Initializes a global meter provider that exports metrics through OTLP.
#[cfg(feature = "otel")]
pub fn initialize_opentelemetry() -> Result<SdkMeterProvider, Box<dyn Error>> {
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(
            opentelemetry_otlp::MetricExporter::builder()
                .with_tonic()
                .build()?,
        )
        .build();

    opentelemetry::global::set_meter_provider(provider.clone());

    Ok(provider)
}
