//! Hand-written WAT plugins compiled at test time.

use std::{
    fmt::Write as _,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use uuid::Uuid;

use super::Plugins;
use crate::{
    config::{FailurePolicy, PluginConfig},
    observability::metrics::Metrics,
};

/// A module file in its own temporary directory, removed on drop.
pub(crate) struct ModuleFile {
    dir: PathBuf,
    pub(crate) path: PathBuf,
}

impl ModuleFile {
    /// Compiles `wat` and writes the binary module.
    pub(crate) fn new(wat: &str) -> Self {
        Self::binary(&wat::parse_str(wat).unwrap())
    }

    pub(crate) fn binary(bytes: &[u8]) -> Self {
        let dir = std::env::temp_dir().join(format!("narada-plugin-{}", Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("plugin.wasm");
        std::fs::write(&path, bytes).unwrap();
        Self { dir, path }
    }
}

impl Drop for ModuleFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

pub(crate) fn config(name: &str, path: &Path, request: bool, response: bool) -> PluginConfig {
    PluginConfig {
        name: name.to_owned(),
        path: path.to_owned(),
        sha256: None,
        request,
        response,
        failure: FailurePolicy::Deny,
        fuel: 10_000_000,
        max_memory_bytes: 16 * 1024 * 1024,
        timeout: Duration::from_secs(5),
    }
}

/// Loads `configs` with a 4 KiB request body limit.
pub(crate) fn load_plugins(configs: &[PluginConfig], metrics: &Metrics) -> Arc<Plugins> {
    super::load(configs, 4096, metrics).unwrap().unwrap()
}

/// `bytes` as a WAT string literal.
fn literal(bytes: &[u8]) -> String {
    let mut out = String::from("\"");
    for &byte in bytes {
        if byte.is_ascii_graphic() && byte != b'"' && byte != b'\\' || byte == b' ' {
            out.push(char::from(byte));
        } else {
            let _ = write!(out, "\\{byte:02x}");
        }
    }
    out.push('"');
    out
}

/// The `i64` a hook returns for output at `offset` with `len` bytes.
pub(crate) fn packed(offset: u32, len: usize) -> i64 {
    (i64::from(offset) << 32) | i64::try_from(len).unwrap()
}

/// A module whose hooks run the given instruction sequences (leaving an
/// `i64` result), with `data` segments as `(offset, bytes)` and `memory`
/// initial pages. `narada_alloc` is a bump allocator from 8 KiB that grows
/// memory as needed.
pub(crate) fn module(
    pages: u32,
    data: &[(u32, &[u8])],
    request: Option<&str>,
    response: Option<&str>,
) -> String {
    let mut out = format!(
        r#"(module
  (memory (export "memory") {pages})
  (global $next (mut i32) (i32.const 8192))
  (func (export "narada_alloc") (param $len i32) (result i32)
    (local $ptr i32)
    (local.set $ptr (global.get $next))
    (global.set $next (i32.add (global.get $next) (local.get $len)))
    (if (i32.gt_u (global.get $next) (i32.mul (memory.size) (i32.const 65536)))
      (then
        (drop (memory.grow
          (i32.add
            (i32.div_u
              (i32.sub (global.get $next) (i32.mul (memory.size) (i32.const 65536)))
              (i32.const 65536))
            (i32.const 1))))))
    (local.get $ptr))
"#
    );
    for (offset, bytes) in data {
        let _ = writeln!(out, "  (data (i32.const {offset}) {})", literal(bytes));
    }
    for (name, body) in [
        ("narada_on_request", request),
        ("narada_on_response", response),
    ] {
        if let Some(body) = body {
            let _ = writeln!(
                out,
                "  (func (export \"{name}\") (param $ptr i32) (param $len i32) (result i64)\n    {body})"
            );
        }
    }
    out.push(')');
    out
}

/// A module whose hooks return fixed outputs.
pub(crate) fn fixed(request: Option<&str>, response: Option<&str>) -> String {
    let mut data = Vec::new();
    let mut bodies = [None, None];
    for (index, (output, offset)) in [(request, 0u32), (response, 4096)].into_iter().enumerate() {
        if let Some(output) = output {
            data.push((offset, output.as_bytes()));
            bodies[index] = Some(format!("(i64.const {})", packed(offset, output.len())));
        }
    }
    module(1, &data, bodies[0].as_deref(), bodies[1].as_deref())
}
