//! Bounded incremental server-sent-event parser (section 7).

pub(crate) const MAX_EVENT_BYTES: usize = 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SseEvent {
    pub(crate) event: Option<String>,
    pub(crate) data: String,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub(crate) enum SseError {
    #[error("provider SSE event exceeds the byte limit")]
    EventTooLarge,
    #[error("provider SSE stream contains invalid UTF-8")]
    InvalidUtf8,
}

pub(crate) struct SseParser {
    max_event_bytes: usize,
    event_bytes: usize,
    line: Vec<u8>,
    event: Option<String>,
    data: Option<String>,
    first_line: bool,
    // If the last byte was CR, an immediately following LF belongs to it.
    after_cr: bool,
    count_lf: bool,
}

impl SseParser {
    pub(crate) fn new(max_event_bytes: usize) -> Self {
        Self {
            max_event_bytes,
            event_bytes: 0,
            line: Vec::new(),
            event: None,
            data: None,
            first_line: true,
            after_cr: false,
            count_lf: false,
        }
    }

    /// Feed bytes; returns the complete events they finish, in order.
    #[cfg(test)]
    pub(crate) fn push(&mut self, bytes: &[u8]) -> Result<Vec<SseEvent>, SseError> {
        let mut bytes = bytes;
        let mut events = Vec::new();
        while let Some(event) = self.next_event(&mut bytes)? {
            events.push(event);
        }
        Ok(events)
    }

    /// Consume through the next dispatch so the caller can stop at a terminal event.
    pub(super) fn next_event(&mut self, bytes: &mut &[u8]) -> Result<Option<SseEvent>, SseError> {
        while let Some((&byte, rest)) = bytes.split_first() {
            *bytes = rest;
            if std::mem::take(&mut self.after_cr) && byte == b'\n' {
                if self.count_lf {
                    self.count_byte()?;
                }
                continue;
            }

            if matches!(byte, b'\r' | b'\n') {
                self.after_cr = byte == b'\r';
                if !self.line.is_empty() {
                    self.count_byte()?;
                }
                let event = self.finish_line()?;
                self.count_lf = self.event_bytes != 0;
                if event.is_some() {
                    return Ok(event);
                }
            } else {
                self.count_byte()?;
                self.line.push(byte);
            }
        }
        Ok(None)
    }

    fn count_byte(&mut self) -> Result<(), SseError> {
        if self.event_bytes >= self.max_event_bytes {
            return Err(SseError::EventTooLarge);
        }
        self.event_bytes += 1;
        Ok(())
    }

    fn finish_line(&mut self) -> Result<Option<SseEvent>, SseError> {
        let mut line = std::str::from_utf8(&self.line).map_err(|_| SseError::InvalidUtf8)?;
        if std::mem::take(&mut self.first_line) {
            line = line.strip_prefix('\u{feff}').unwrap_or(line);
        }
        if line.is_empty() {
            self.event_bytes = 0;
            self.line.clear();
            let event = self.event.take();
            return Ok(self.data.take().map(|data| SseEvent { event, data }));
        }

        let (field, value) = line.split_once(':').unwrap_or((line, ""));
        let value = value.strip_prefix(' ').unwrap_or(value);
        match field {
            "event" => self.event = (!value.is_empty()).then(|| value.to_owned()),
            "data" => match &mut self.data {
                Some(data) => {
                    data.push('\n');
                    data.push_str(value);
                }
                None => self.data = Some(value.to_owned()),
            },
            _ => {}
        }
        self.line.clear();
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_anthropic_events_one_byte_at_a_time() {
        let wire = concat!(
            "event: message_start\r\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_example\",\"usage\":{}}}\r\n\r\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\n",
            "data: \"delta\":{\"type\":\"text_delta\",\"text\":\"café\"}}\n\n",
            "event: message_stop\rdata: {\"type\":\"message_stop\"}\r\r",
        );
        let mut parser = SseParser::new(MAX_EVENT_BYTES);
        let mut events = Vec::new();
        for byte in wire.as_bytes() {
            events.extend(parser.push(std::slice::from_ref(byte)).unwrap());
        }
        assert_eq!(
            events,
            [
                SseEvent {
                    event: Some("message_start".into()),
                    data: r#"{"type":"message_start","message":{"id":"msg_example","usage":{}}}"#
                        .into(),
                },
                SseEvent {
                    event: Some("content_block_delta".into()),
                    data: concat!(
                        "{\"type\":\"content_block_delta\",\"index\":0,\n",
                        "\"delta\":{\"type\":\"text_delta\",\"text\":\"café\"}}",
                    )
                    .into(),
                },
                SseEvent {
                    event: Some("message_stop".into()),
                    data: r#"{"type":"message_stop"}"#.into(),
                },
            ]
        );
    }

    #[test]
    fn ignores_comments_unknown_fields_and_events_without_data() {
        let mut parser = SseParser::new(MAX_EVENT_BYTES);
        let events = parser
            .push(b": heartbeat\nevent: unused\nid: ignored\n\ndata:  one\n: comment\ndata\n\n")
            .unwrap();
        assert_eq!(
            events,
            [SseEvent {
                event: None,
                data: " one\n".into(),
            }]
        );
    }

    #[test]
    fn bounds_unterminated_lines_and_counts_ignored_fields() {
        let mut parser = SseParser::new(8);
        assert!(parser.push(b"data: 12").unwrap().is_empty());
        assert_eq!(parser.push(b"3"), Err(SseError::EventTooLarge));

        let mut parser = SseParser::new(8);
        assert!(parser.push(b":12345\r").unwrap().is_empty());
        assert!(parser.push(b"\n").unwrap().is_empty());
        assert_eq!(parser.push(b"x"), Err(SseError::EventTooLarge));
    }

    #[test]
    fn accepts_the_exact_limit_and_resets_it_on_dispatch() {
        let mut parser = SseParser::new(8);
        let events = parser.push(b"data:1\r\n\r\ndata:2\r\n\r\n").unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].data, "1");
        assert_eq!(events[1].data, "2");
    }

    #[test]
    fn rejects_invalid_utf8() {
        let mut parser = SseParser::new(MAX_EVENT_BYTES);
        assert_eq!(parser.push(b"data: \xff\n\n"), Err(SseError::InvalidUtf8));
    }
}
