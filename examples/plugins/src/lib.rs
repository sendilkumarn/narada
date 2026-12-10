//! A sample Narada plugin: denies requests that contain a PEM private key
//! and allows every response.
//!
//! It implements the ABI in `docs/plugins.md` without the standard library,
//! an allocator, or imports. Each call runs in a fresh instance, so the
//! allocator only ever grows memory.

#![no_std]

use core::arch::wasm32;

const PAGE: usize = 65_536;
const NEEDLE: &[u8] = b"PRIVATE KEY-----";
const ALLOW: &[u8] = br#"{"action":"allow"}"#;
const DENY: &[u8] = br#"{"action":"deny","status":400,"code":"private_key","message":"Requests must not contain private keys"}"#;

#[panic_handler]
fn panic(_: &core::panic::PanicInfo<'_>) -> ! {
    wasm32::unreachable()
}

/// Returns a pointer to `len` fresh bytes, growing memory; traps when the
/// plugin's memory limit is reached.
#[unsafe(no_mangle)]
pub extern "C" fn narada_alloc(len: i32) -> i32 {
    let Ok(len) = usize::try_from(len) else {
        wasm32::unreachable()
    };
    let previous = wasm32::memory_grow(0, len.div_ceil(PAGE).max(1));
    if previous == usize::MAX {
        wasm32::unreachable()
    }
    i32::try_from(previous * PAGE).unwrap_or_else(|_| wasm32::unreachable())
}

#[unsafe(no_mangle)]
pub extern "C" fn narada_on_request(ptr: i32, len: i32) -> i64 {
    // SAFETY: Narada wrote `len` bytes of input at `ptr`, a region that
    // `narada_alloc` returned, before this call.
    let input = unsafe { core::slice::from_raw_parts(ptr as usize as *const u8, len as usize) };
    let denied = input.windows(NEEDLE.len()).any(|window| window == NEEDLE);
    output(if denied { DENY } else { ALLOW })
}

#[unsafe(no_mangle)]
pub extern "C" fn narada_on_response(_ptr: i32, _len: i32) -> i64 {
    output(ALLOW)
}

/// Packs a static output document as `(ptr << 32) | len`.
fn output(document: &'static [u8]) -> i64 {
    ((document.as_ptr() as usize as i64) << 32) | document.len() as i64
}
