use tracing::Level;
use tracing_subscriber::{
    Layer, filter,
    layer::SubscriberExt,
    util::{SubscriberInitExt, TryInitError},
};

use crate::config::{LogFormat, LogLevel, LoggingConfig};

pub(crate) fn init(config: &LoggingConfig) -> Result<(), TryInitError> {
    let level = match config.level {
        LogLevel::Error => Level::ERROR,
        LogLevel::Warn => Level::WARN,
        LogLevel::Info => Level::INFO,
        LogLevel::Debug => Level::DEBUG,
        LogLevel::Trace => Level::TRACE,
    };
    // Explicitly opt Narada events in without enabling dependency diagnostics.
    let allowed = filter::filter_fn(move |metadata| {
        metadata.level() <= &level
            && (metadata.target() == "narada" || metadata.target().starts_with("narada::"))
    });
    let layer = tracing_subscriber::fmt::layer().with_writer(std::io::stderr);

    match config.format {
        LogFormat::Json => tracing_subscriber::registry()
            .with(layer.json().with_filter(allowed))
            .try_init(),
        LogFormat::Text => tracing_subscriber::registry()
            .with(layer.compact().with_filter(allowed))
            .try_init(),
    }
}
