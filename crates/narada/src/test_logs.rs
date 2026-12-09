use std::{
    io,
    sync::{Arc, Mutex},
};

#[derive(Clone, Default)]
pub(crate) struct LogBuffer(Arc<Mutex<Vec<u8>>>);

impl io::Write for LogBuffer {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Reruns the named test alone in a child test process and reports whether
/// the caller is that child.
///
/// Tracing caches callsite interest process-wide. While a test's scoped
/// subscriber is the only registered dispatcher, a concurrent test thread
/// that first reaches a callsite caches its interest from that thread's
/// no-op default, which silently drops the scoped subscriber's events.
pub(crate) fn is_isolated_child(test: &str) -> bool {
    const CHILD: &str = "NARADA_ISOLATED_TEST";
    if std::env::var_os(CHILD).is_some() {
        return true;
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([test, "--exact", "--test-threads=1"])
        .env(CHILD, "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("test result: ok. 1 passed"),
        "isolated test failed\n{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    false
}

impl LogBuffer {
    pub(crate) fn subscriber(&self) -> tracing::Dispatch {
        let writer = self.clone();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_writer(move || writer.clone())
            .finish();
        tracing::Dispatch::new(subscriber)
    }

    pub(crate) fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}
