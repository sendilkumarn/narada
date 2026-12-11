//! A sample Narada plugin: denies requests that contain a PEM private key
//! and allows every response.
//!
//! It implements the ABI in `docs/plugins.md` without the standard library,
//! an allocator, or imports. Each call runs in a fresh instance, so the
//! allocator only ever grows memory.

#![cfg_attr(not(test), no_std)]

#[cfg(target_arch = "wasm32")]
use core::arch::wasm32;

#[cfg(target_arch = "wasm32")]
const PAGE: usize = 65_536;
const NEEDLE: &[u8] = b"PRIVATE KEY-----";
#[cfg(target_arch = "wasm32")]
const ALLOW: &[u8] = br#"{"action":"allow"}"#;
#[cfg(target_arch = "wasm32")]
const DENY: &[u8] = br#"{"action":"deny","status":400,"code":"private_key","message":"Requests must not contain private keys"}"#;

#[cfg(all(not(test), target_arch = "wasm32"))]
#[panic_handler]
fn panic(_: &core::panic::PanicInfo<'_>) -> ! {
    wasm32::unreachable()
}

/// Returns a pointer to `len` fresh bytes, growing memory; traps when the
/// plugin's memory limit is reached.
#[cfg(target_arch = "wasm32")]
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

#[cfg(target_arch = "wasm32")]
#[unsafe(no_mangle)]
pub extern "C" fn narada_on_request(ptr: i32, len: i32) -> i64 {
    // SAFETY: Narada wrote `len` bytes of input at `ptr`, a region that
    // `narada_alloc` returned, before this call.
    let input = unsafe { core::slice::from_raw_parts(ptr as usize as *const u8, len as usize) };
    output(if contains_private_key(input) {
        DENY
    } else {
        ALLOW
    })
}

#[cfg(target_arch = "wasm32")]
#[unsafe(no_mangle)]
pub extern "C" fn narada_on_response(_ptr: i32, _len: i32) -> i64 {
    output(ALLOW)
}

/// Packs a static output document as `(ptr << 32) | len`.
#[cfg(target_arch = "wasm32")]
fn output(document: &'static [u8]) -> i64 {
    ((document.as_ptr() as usize as i64) << 32) | document.len() as i64
}

/// Sliding-window matcher for [`NEEDLE`] over a stream of decoded bytes.
struct Matcher {
    window: [u8; NEEDLE.len()],
    filled: usize,
}

impl Matcher {
    const fn new() -> Self {
        Self {
            window: [0; NEEDLE.len()],
            filled: 0,
        }
    }

    fn reset(&mut self) {
        self.filled = 0;
    }

    fn push(&mut self, byte: u8) -> bool {
        if self.filled < NEEDLE.len() {
            self.window[self.filled] = byte;
            self.filled += 1;
        } else {
            self.window.copy_within(1.., 0);
            self.window[NEEDLE.len() - 1] = byte;
        }
        self.filled == NEEDLE.len() && self.window == NEEDLE
    }

    fn push_slice(&mut self, bytes: &[u8]) -> bool {
        for &byte in bytes {
            if self.push(byte) {
                return true;
            }
        }
        false
    }
}

fn hex_value(byte: u8) -> Option<u16> {
    match byte {
        b'0'..=b'9' => Some(u16::from(byte - b'0')),
        b'a'..=b'f' => Some(u16::from(byte - b'a' + 10)),
        b'A'..=b'F' => Some(u16::from(byte - b'A' + 10)),
        _ => None,
    }
}

fn parse_hex4(bytes: &[u8]) -> Option<u16> {
    if bytes.len() < 4 {
        return None;
    }
    let a = hex_value(bytes[0])?;
    let b = hex_value(bytes[1])?;
    let c = hex_value(bytes[2])?;
    let d = hex_value(bytes[3])?;
    Some((a << 12) | (b << 8) | (c << 4) | d)
}

/// Scans every JSON string literal in `input`, decoding JSON string escapes
/// (including `\uXXXX` and UTF-16 surrogate pairs) before matching [`NEEDLE`].
fn contains_private_key(input: &[u8]) -> bool {
    let mut matcher = Matcher::new();
    let mut index = 0;
    while index < input.len() {
        if input[index] != b'"' {
            index += 1;
            continue;
        }
        index += 1;
        matcher.reset();
        while index < input.len() {
            match input[index] {
                b'"' => {
                    index += 1;
                    break;
                }
                b'\\' => {
                    index += 1;
                    if index >= input.len() {
                        break;
                    }
                    let escaped = input[index];
                    index += 1;
                    match escaped {
                        b'"' => {
                            if matcher.push(b'"') {
                                return true;
                            }
                        }
                        b'\\' => {
                            if matcher.push(b'\\') {
                                return true;
                            }
                        }
                        b'/' => {
                            if matcher.push(b'/') {
                                return true;
                            }
                        }
                        b'b' => {
                            if matcher.push(0x08) {
                                return true;
                            }
                        }
                        b'f' => {
                            if matcher.push(0x0c) {
                                return true;
                            }
                        }
                        b'n' => {
                            if matcher.push(b'\n') {
                                return true;
                            }
                        }
                        b'r' => {
                            if matcher.push(b'\r') {
                                return true;
                            }
                        }
                        b't' => {
                            if matcher.push(b'\t') {
                                return true;
                            }
                        }
                        b'u' => {
                            let Some(code_unit) = parse_hex4(&input[index..]) else {
                                matcher.reset();
                                continue;
                            };
                            index += 4;
                            let code_point = if (0xD800..=0xDBFF).contains(&code_unit) {
                                if input.get(index..index + 2) == Some(b"\\u")
                                    && let Some(low) = parse_hex4(&input[index + 2..])
                                    && (0xDC00..=0xDFFF).contains(&low)
                                {
                                    index += 6;
                                    let high = u32::from(code_unit - 0xD800);
                                    let low = u32::from(low - 0xDC00);
                                    0x1_0000 + ((high << 10) | low)
                                } else {
                                    matcher.reset();
                                    continue;
                                }
                            } else {
                                u32::from(code_unit)
                            };
                            let Some(ch) = char::from_u32(code_point) else {
                                matcher.reset();
                                continue;
                            };
                            let mut buf = [0u8; 4];
                            if matcher.push_slice(ch.encode_utf8(&mut buf).as_bytes()) {
                                return true;
                            }
                        }
                        other => {
                            if matcher.push(other) {
                                return true;
                            }
                        }
                    }
                }
                byte => {
                    index += 1;
                    if matcher.push(byte) {
                        return true;
                    }
                }
            }
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allows_ordinary_requests() {
        let payload = br#"{"body":{"messages":[{"role":"user","content":"Hello world"}]}}"#;
        assert!(!contains_private_key(payload));
        let split = br#"{"body":{"a":"PRIVATE ","b":"KEY-----"}}"#;
        assert!(!contains_private_key(split));
    }

    #[test]
    fn denies_plain_and_json_escaped_pem_markers() {
        for payload in [
            br#"{"body":{"messages":[{"content":"-----BEGIN PRIVATE KEY-----"}]}}"#.as_slice(),
            br#"{"body":{"messages":[{"content":"-----BEGIN \u0050RIVATE KEY-----"}]}}"#.as_slice(),
            br#"{"body":{"messages":[{"content":"-----BEGIN RSA \u0050RIVATE\u0020KEY\u002d\u002d\u002d\u002d\u002d"}]}}"#.as_slice(),
            br#"{"body":{"messages":[{"content":"prefix \"quote\" \\ -----END \u0050RIVATE KEY\u002D----"}]}}"#.as_slice(),
            br#"{"body":{"messages":[{"content":"\uD83D\uDD11 -----BEGIN \u0050RIVATE KEY-----"}]}}"#.as_slice(),
        ] {
            assert!(
                contains_private_key(payload),
                "expected deny for {}",
                core::str::from_utf8(payload).unwrap()
            );
        }
    }
}
