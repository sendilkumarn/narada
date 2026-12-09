use std::{future::Future, io, time::Duration};

use tokio::time::{Instant, timeout_at};

#[cfg(unix)]
pub(crate) fn signal() -> io::Result<impl Future<Output = io::Result<()>>> {
    use tokio::signal::unix::{SignalKind, signal};

    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => {},
            _ = terminate.recv() => {},
        }
        Ok(())
    })
}

#[cfg(windows)]
pub(crate) fn signal() -> io::Result<impl Future<Output = io::Result<()>>> {
    let mut interrupt = tokio::signal::windows::ctrl_c()?;
    Ok(async move {
        interrupt.recv().await;
        Ok(())
    })
}

#[cfg(not(any(unix, windows)))]
pub(crate) fn signal() -> io::Result<impl Future<Output = io::Result<()>>> {
    Ok(tokio::signal::ctrl_c())
}

pub(crate) async fn drain(
    server: impl Future<Output = io::Result<()>>,
    timeout: Duration,
) -> io::Result<()> {
    let deadline = Instant::now() + timeout;
    match timeout_at(deadline, server).await {
        Ok(result) => {
            result?;
            tracing::info!("HTTP server drained");
        }
        Err(_) => {
            tracing::warn!(
                timeout_seconds = timeout.as_secs_f64(),
                "HTTP shutdown deadline reached"
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::future::pending;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn stuck_work_reaches_the_deadline_and_returns_success() {
        let started = Instant::now();
        let timeout = Duration::from_secs(5);
        drain(pending(), timeout).await.unwrap();
        assert_eq!(started.elapsed(), timeout);
    }

    #[tokio::test(start_paused = true)]
    async fn finished_work_returns_before_the_deadline() {
        let started = Instant::now();
        drain(async { Ok(()) }, Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(started.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn server_errors_during_the_drain_are_returned() {
        let error = drain(
            async { Err(io::Error::other("drain failure")) },
            Duration::from_secs(5),
        )
        .await
        .unwrap_err();
        assert_eq!(error.to_string(), "drain failure");
    }

    #[tokio::test(start_paused = true)]
    async fn work_finishing_just_before_the_deadline_completes() {
        let started = Instant::now();
        drain(
            async {
                tokio::time::sleep(Duration::from_millis(4_999)).await;
                Ok(())
            },
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert_eq!(started.elapsed(), Duration::from_millis(4_999));
    }
}
