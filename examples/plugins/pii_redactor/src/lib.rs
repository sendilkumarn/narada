//! Reference Narada WebAssembly plugin: redacts US SSNs (`NNN-NN-NNNN`) in
//! request and response JSON bodies using the `replace` verdict.
//!
//! Uses only `core` + `alloc` (no `std`, no WASI imports) and targets
//! `wasm32-unknown-unknown`.

#![cfg_attr(not(test), no_std)]

extern crate alloc;

use alloc::vec::Vec;

#[cfg(target_arch = "wasm32")]
use core::arch::wasm32;

#[cfg(target_arch = "wasm32")]
mod wasm_alloc {
    use core::alloc::{GlobalAlloc, Layout};
    use core::arch::wasm32;
    use core::cell::UnsafeCell;

    const PAGE: usize = 65_536;

    struct Bump(UnsafeCell<(usize, usize)>);
    unsafe impl Sync for Bump {}

    #[global_allocator]
    static ALLOC: Bump = Bump(UnsafeCell::new((0, 0)));

    unsafe impl GlobalAlloc for Bump {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            let state = unsafe { &mut *self.0.get() };
            let align = layout.align().max(8);
            let mut cursor = (state.0 + align - 1) & !(align - 1);
            let end = cursor.saturating_add(layout.size());
            if end > state.1 {
                let pages = end.saturating_sub(state.1).div_ceil(PAGE).max(1);
                let prev = wasm32::memory_grow(0, pages);
                if prev == usize::MAX {
                    return core::ptr::null_mut();
                }
                if state.0 == 0 {
                    cursor = prev * PAGE;
                    state.0 = cursor;
                }
                state.1 = (prev + pages) * PAGE;
            }
            state.0 = cursor + layout.size();
            cursor as *mut u8
        }

        unsafe fn dealloc(&self, _ptr: *mut u8, _layout: Layout) {}
    }
}

#[cfg(all(not(test), target_arch = "wasm32"))]
#[panic_handler]
fn panic(_: &core::panic::PanicInfo<'_>) -> ! {
    wasm32::unreachable()
}

#[cfg(target_arch = "wasm32")]
#[unsafe(no_mangle)]
pub extern "C" fn narada_alloc(len: i32) -> i32 {
    let Ok(len) = usize::try_from(len) else {
        wasm32::unreachable()
    };
    let mut buf = Vec::<u8>::with_capacity(len);
    let ptr = buf.as_mut_ptr();
    core::mem::forget(buf);
    ptr as usize as i32
}

#[cfg(target_arch = "wasm32")]
#[unsafe(no_mangle)]
pub extern "C" fn narada_on_request(ptr: i32, len: i32) -> i64 {
    let input = unsafe { core::slice::from_raw_parts(ptr as usize as *const u8, len as usize) };
    return_owned(handle_document(input))
}

#[cfg(target_arch = "wasm32")]
#[unsafe(no_mangle)]
pub extern "C" fn narada_on_response(ptr: i32, len: i32) -> i64 {
    let input = unsafe { core::slice::from_raw_parts(ptr as usize as *const u8, len as usize) };
    return_owned(handle_document(input))
}

#[cfg(target_arch = "wasm32")]
fn return_owned(buf: Vec<u8>) -> i64 {
    let ptr = buf.as_ptr() as usize as i64;
    let len = buf.len() as i64;
    core::mem::forget(buf);
    (ptr << 32) | len
}

/// Scans the `"body"` JSON field of a Narada plugin input document and replaces
/// any `NNN-NN-NNNN` SSN pattern with `[REDACTED]`, emitting `{"action":"replace","body":...}`
/// when modified or `{"action":"allow"}` otherwise.
pub fn handle_document(input: &[u8]) -> Vec<u8> {
    let Some(body_slice) = extract_body_slice(input) else {
        return b"{\"action\":\"allow\"}".to_vec();
    };
    let Some(redacted) = redact_ssns(body_slice) else {
        return b"{\"action\":\"allow\"}".to_vec();
    };
    let mut out = Vec::with_capacity(32 + redacted.len());
    out.extend_from_slice(b"{\"action\":\"replace\",\"body\":");
    out.extend_from_slice(&redacted);
    out.push(b'}');
    out
}

/// Extracts the raw JSON value of the top-level `"body":` field (up to the
/// closing `}` of the outer envelope).
fn extract_body_slice(input: &[u8]) -> Option<&[u8]> {
    let marker = b"\"body\":";
    let start = input.windows(marker.len()).position(|w| w == marker)? + marker.len();
    let rest = &input[start..];
    // Trim trailing whitespace and outer closing brace.
    let end = rest.iter().rposition(|&b| b == b'}')?;
    Some(rest[..end].trim_ascii())
}

/// Replaces `NNN-NN-NNNN` byte sequences (where adjacent bytes are not ASCII
/// digits) with `[REDACTED]`. Returns `None` if nothing changed.
pub fn redact_ssns(input: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(input.len());
    let mut changed = false;
    let mut i = 0;
    while i < input.len() {
        if i + 11 <= input.len()
            && is_ssn(&input[i..i + 11])
            && (i == 0 || !input[i - 1].is_ascii_digit())
            && (i + 11 == input.len() || !input[i + 11].is_ascii_digit())
        {
            out.extend_from_slice(b"[REDACTED]");
            changed = true;
            i += 11;
        } else {
            out.push(input[i]);
            i += 1;
        }
    }
    changed.then_some(out)
}

fn is_ssn(s: &[u8]) -> bool {
    s.len() == 11
        && s[0].is_ascii_digit()
        && s[1].is_ascii_digit()
        && s[2].is_ascii_digit()
        && s[3] == b'-'
        && s[4].is_ascii_digit()
        && s[5].is_ascii_digit()
        && s[6] == b'-'
        && s[7].is_ascii_digit()
        && s[8].is_ascii_digit()
        && s[9].is_ascii_digit()
        && s[10].is_ascii_digit()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allows_clean_documents_without_replacing() {
        let doc = br#"{"route":"chat_completions","body":{"model":"gpt-5","messages":[{"role":"user","content":"hello"}]}}"#;
        assert_eq!(handle_document(doc), br#"{"action":"allow"}"#);
    }

    #[test]
    fn redacts_ssn_patterns_in_body_with_replace_action() {
        let doc = br#"{"route":"chat_completions","body":{"model":"gpt-5","messages":[{"role":"user","content":"My SSN is 123-45-6789."}]}}"#;
        let out = handle_document(doc);
        let text = core::str::from_utf8(&out).unwrap();
        assert_eq!(
            text,
            r#"{"action":"replace","body":{"model":"gpt-5","messages":[{"role":"user","content":"My SSN is [REDACTED]."}]}}"#
        );
    }

    #[test]
    fn ignores_longer_digit_sequences() {
        assert_eq!(redact_ssns(b"9123-45-67890"), None);
    }
}
