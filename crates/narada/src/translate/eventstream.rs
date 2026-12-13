//! Bounded incremental decoder for AWS `application/vnd.amazon.eventstream`
//! binary frames (used by Amazon Bedrock `ConverseStream`).
//!
//! Frame layout (all integers big-endian):
//! - `total_length`: `u32` (minimum 16, bounded by `max_frame_bytes`)
//! - `headers_length`: `u32`
//! - `prelude_crc`: `u32` (IEEE CRC32 of the first 8 bytes)
//! - `headers`: `headers_length` bytes
//! - `payload`: `total_length - headers_length - 16` bytes
//! - `message_crc`: `u32` (IEEE CRC32 of `0..total_length - 4`)

/// Maximum single EventStream frame size (2 MiB).
pub(crate) const MAX_FRAME_BYTES: usize = 2 * 1024 * 1024;

const PRELUDE_BYTES: usize = 12;
const MIN_FRAME_BYTES: usize = 16;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct EventMessage {
    pub(crate) message_type: Option<String>,
    pub(crate) event_type: Option<String>,
    pub(crate) exception_type: Option<String>,
    pub(crate) payload: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum EventStreamError {
    #[error("event stream frame exceeds size limit")]
    FrameTooLarge,
    #[error("malformed event stream frame")]
    Malformed,
    #[error("event stream checksum mismatch")]
    Checksum,
}

pub(crate) struct EventStreamDecoder {
    buffer: Vec<u8>,
    max_frame_bytes: usize,
}

impl EventStreamDecoder {
    pub(crate) fn new(max_frame_bytes: usize) -> Self {
        Self {
            buffer: Vec::new(),
            max_frame_bytes,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.buffer.is_empty()
    }

    /// Appends `bytes` and decodes the next complete frame if available.
    /// Call repeatedly with `&[]` until `Ok(None)` to drain all complete frames.
    pub(crate) fn next_message(
        &mut self,
        incoming: &mut &[u8],
    ) -> Result<Option<EventMessage>, EventStreamError> {
        if !incoming.is_empty() {
            // Pull only what we need if a huge chunk arrives, still enforcing the cap.
            let take = incoming.len().min(
                self.max_frame_bytes
                    .saturating_sub(self.buffer.len())
                    .saturating_add(1),
            );
            self.buffer.extend_from_slice(&incoming[..take]);
            *incoming = &incoming[take..];
        }

        if self.buffer.len() < PRELUDE_BYTES {
            return Ok(None);
        }

        let total_len = u32::from_be_bytes([
            self.buffer[0],
            self.buffer[1],
            self.buffer[2],
            self.buffer[3],
        ]) as usize;
        let headers_len = u32::from_be_bytes([
            self.buffer[4],
            self.buffer[5],
            self.buffer[6],
            self.buffer[7],
        ]) as usize;
        let prelude_crc = u32::from_be_bytes([
            self.buffer[8],
            self.buffer[9],
            self.buffer[10],
            self.buffer[11],
        ]);

        if total_len < MIN_FRAME_BYTES || headers_len > total_len - MIN_FRAME_BYTES {
            return Err(EventStreamError::Malformed);
        }
        if total_len > self.max_frame_bytes {
            return Err(EventStreamError::FrameTooLarge);
        }
        if crc32_ieee(&self.buffer[..8]) != prelude_crc {
            return Err(EventStreamError::Checksum);
        }

        if self.buffer.len() < total_len {
            return Ok(None);
        }

        let frame = &self.buffer[..total_len];
        let msg_crc_offset = total_len - 4;
        let expected_msg_crc = u32::from_be_bytes([
            frame[msg_crc_offset],
            frame[msg_crc_offset + 1],
            frame[msg_crc_offset + 2],
            frame[msg_crc_offset + 3],
        ]);
        if crc32_ieee(&frame[..msg_crc_offset]) != expected_msg_crc {
            return Err(EventStreamError::Checksum);
        }

        let headers_slice = &frame[PRELUDE_BYTES..PRELUDE_BYTES + headers_len];
        let payload_slice = &frame[PRELUDE_BYTES + headers_len..msg_crc_offset];
        let parsed = parse_headers(headers_slice)?;
        let payload = payload_slice.to_vec();

        self.buffer.drain(..total_len);
        Ok(Some(EventMessage {
            message_type: parsed.message_type,
            event_type: parsed.event_type,
            exception_type: parsed.exception_type,
            payload,
        }))
    }
}

#[derive(Default)]
struct EventHeaders {
    message_type: Option<String>,
    event_type: Option<String>,
    exception_type: Option<String>,
}

fn parse_headers(mut bytes: &[u8]) -> Result<EventHeaders, EventStreamError> {
    let mut headers = EventHeaders::default();

    while !bytes.is_empty() {
        let name_len = usize::from(bytes[0]);
        bytes = &bytes[1..];
        if bytes.len() < name_len + 1 {
            return Err(EventStreamError::Malformed);
        }
        let name =
            std::str::from_utf8(&bytes[..name_len]).map_err(|_| EventStreamError::Malformed)?;
        let value_type = bytes[name_len];
        bytes = &bytes[name_len + 1..];

        match value_type {
            // bool_true / bool_false
            0 | 1 => {}
            // byte
            2 => {
                if bytes.is_empty() {
                    return Err(EventStreamError::Malformed);
                }
                bytes = &bytes[1..];
            }
            // short
            3 => {
                if bytes.len() < 2 {
                    return Err(EventStreamError::Malformed);
                }
                bytes = &bytes[2..];
            }
            // int
            4 => {
                if bytes.len() < 4 {
                    return Err(EventStreamError::Malformed);
                }
                bytes = &bytes[4..];
            }
            // long / timestamp
            5 | 8 => {
                if bytes.len() < 8 {
                    return Err(EventStreamError::Malformed);
                }
                bytes = &bytes[8..];
            }
            // bytes
            6 => {
                if bytes.len() < 2 {
                    return Err(EventStreamError::Malformed);
                }
                let len = usize::from(u16::from_be_bytes([bytes[0], bytes[1]]));
                bytes = &bytes[2..];
                if bytes.len() < len {
                    return Err(EventStreamError::Malformed);
                }
                bytes = &bytes[len..];
            }
            // string
            7 => {
                if bytes.len() < 2 {
                    return Err(EventStreamError::Malformed);
                }
                let len = usize::from(u16::from_be_bytes([bytes[0], bytes[1]]));
                bytes = &bytes[2..];
                if bytes.len() < len {
                    return Err(EventStreamError::Malformed);
                }
                let val =
                    std::str::from_utf8(&bytes[..len]).map_err(|_| EventStreamError::Malformed)?;
                match name {
                    ":message-type" => headers.message_type = Some(val.to_owned()),
                    ":event-type" => headers.event_type = Some(val.to_owned()),
                    ":exception-type" => headers.exception_type = Some(val.to_owned()),
                    _ => {}
                }
                bytes = &bytes[len..];
            }
            // uuid
            9 => {
                if bytes.len() < 16 {
                    return Err(EventStreamError::Malformed);
                }
                bytes = &bytes[16..];
            }
            _ => return Err(EventStreamError::Malformed),
        }
    }

    Ok(headers)
}

/// Encodes a single AWS EventStream frame (used in unit and integration tests).
#[cfg(test)]
pub(crate) fn encode_frame(headers: &[(&str, &str)], payload: &[u8]) -> Vec<u8> {
    let mut header_bytes = Vec::new();
    for (name, value) in headers {
        header_bytes.push(u8::try_from(name.len()).unwrap());
        header_bytes.extend_from_slice(name.as_bytes());
        header_bytes.push(7); // string header value
        header_bytes.extend_from_slice(&u16::try_from(value.len()).unwrap().to_be_bytes());
        header_bytes.extend_from_slice(value.as_bytes());
    }
    let total_len = u32::try_from(MIN_FRAME_BYTES + header_bytes.len() + payload.len()).unwrap();
    let headers_len = u32::try_from(header_bytes.len()).unwrap();

    let mut frame = Vec::with_capacity(total_len as usize);
    frame.extend_from_slice(&total_len.to_be_bytes());
    frame.extend_from_slice(&headers_len.to_be_bytes());
    let prelude_crc = crc32_ieee(&frame[..8]);
    frame.extend_from_slice(&prelude_crc.to_be_bytes());
    frame.extend_from_slice(&header_bytes);
    frame.extend_from_slice(payload);
    let msg_crc = crc32_ieee(&frame);
    frame.extend_from_slice(&msg_crc.to_be_bytes());
    frame
}

/// Standard IEEE 802.3 CRC-32 (polynomial `0xEDB88320`).
pub(crate) fn crc32_ieee(bytes: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc32_matches_standard_check_value() {
        assert_eq!(crc32_ieee(b"123456789"), 0xCBF4_3926);
    }

    #[test]
    fn decodes_fragmented_frames_across_arbitrary_byte_boundaries() {
        let mut wire = encode_frame(
            &[(":message-type", "event"), (":event-type", "messageStart")],
            br#"{"role":"assistant"}"#,
        );
        wire.extend(encode_frame(
            &[
                (":message-type", "event"),
                (":event-type", "contentBlockDelta"),
            ],
            br#"{"delta":{"text":"hi"}}"#,
        ));

        let mut decoder = EventStreamDecoder::new(MAX_FRAME_BYTES);
        let mut decoded = Vec::new();
        for chunk in wire.chunks(3) {
            let mut slice = chunk;
            while let Some(msg) = decoder.next_message(&mut slice).unwrap() {
                decoded.push(msg);
            }
        }
        assert!(decoder.is_empty());
        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded[0].event_type.as_deref(), Some("messageStart"));
        assert_eq!(decoded[0].payload, br#"{"role":"assistant"}"#);
        assert_eq!(decoded[1].event_type.as_deref(), Some("contentBlockDelta"));
        assert_eq!(decoded[1].payload, br#"{"delta":{"text":"hi"}}"#);
    }

    #[test]
    fn rejects_corrupted_crc_and_oversized_frames() {
        let mut bad = encode_frame(&[(":event-type", "metadata")], b"{}");
        let last = bad.len() - 1;
        bad[last] ^= 0xFF;
        let mut decoder = EventStreamDecoder::new(MAX_FRAME_BYTES);
        let mut slice = bad.as_slice();
        assert_eq!(
            decoder.next_message(&mut slice),
            Err(EventStreamError::Checksum)
        );

        let frame = encode_frame(&[(":event-type", "metadata")], b"{\"usage\":{}}");
        let mut tiny = EventStreamDecoder::new(20);
        let mut slice = frame.as_slice();
        assert_eq!(
            tiny.next_message(&mut slice),
            Err(EventStreamError::FrameTooLarge)
        );
    }
}
