use tracing::{Level, Metadata};
use tracing_subscriber::{
    Layer,
    filter::{self, FilterFn},
    layer::SubscriberExt,
    util::{SubscriberInitExt, TryInitError},
};

use crate::{
    config::{LogFormat, LogLevel, LoggingConfig},
    observability,
};

/// Installs the log layer and, with `tracer`, the OpenTelemetry layer.
pub(crate) fn init(
    config: &LoggingConfig,
    tracer: Option<opentelemetry_sdk::trace::Tracer>,
) -> Result<(), TryInitError> {
    let level = match config.level {
        LogLevel::Error => Level::ERROR,
        LogLevel::Warn => Level::WARN,
        LogLevel::Info => Level::INFO,
        LogLevel::Debug => Level::DEBUG,
        LogLevel::Trace => Level::TRACE,
    };
    let allowed = log_filter(level);
    let layer = tracing_subscriber::fmt::layer().with_writer(std::io::stderr);

    match config.format {
        LogFormat::Json => tracing_subscriber::registry()
            .with(layer.json().with_filter(allowed))
            .with(tracer.map(observability::tracing::layer))
            .try_init(),
        LogFormat::Text => tracing_subscriber::registry()
            .with(layer.compact().with_filter(allowed))
            .with(tracer.map(observability::tracing::layer))
            .try_init(),
    }
}

/// Explicitly opts Narada events in without enabling dependency
/// diagnostics. Spans are for trace export only and never logged.
fn log_filter(level: Level) -> FilterFn<impl Fn(&Metadata<'_>) -> bool> {
    filter::filter_fn(move |metadata| {
        metadata.is_event()
            && metadata.level() <= &level
            && (metadata.target() == "narada" || metadata.target().starts_with("narada::"))
    })
}

/// The JSON log subscriber of `serve` at `info`, writing to `log`, without
/// trace export.
#[cfg(test)]
pub(crate) fn test_dispatch(log: crate::test_logs::LogBuffer) -> tracing::Dispatch {
    let layer = tracing_subscriber::fmt::layer()
        .json()
        .with_writer(move || log.clone())
        .with_filter(log_filter(Level::INFO));
    tracing::Dispatch::new(tracing_subscriber::registry().with(layer))
}
