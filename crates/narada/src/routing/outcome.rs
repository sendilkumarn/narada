//! Classification of attempt outcomes (section 6).

use axum::http::StatusCode;

use crate::transport::TransportError;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    Final,
    Retryable,
}

pub(crate) fn classify_status(status: StatusCode) -> Outcome {
    match status.as_u16() {
        429 | 500 | 502 | 503 | 504 | 529 => Outcome::Retryable,
        _ => Outcome::Final,
    }
}

pub(crate) fn classify_transport(error: &TransportError) -> Outcome {
    match error {
        TransportError::Connect | TransportError::Timeout | TransportError::Protocol => {
            Outcome::Retryable
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_listed_statuses_are_retryable() {
        for code in 100..=999 {
            let expected = if [429, 500, 502, 503, 504, 529].contains(&code) {
                Outcome::Retryable
            } else {
                Outcome::Final
            };
            assert_eq!(
                classify_status(StatusCode::from_u16(code).unwrap()),
                expected
            );
        }
    }

    #[test]
    fn all_transport_errors_are_retryable() {
        for error in [
            TransportError::Connect,
            TransportError::Timeout,
            TransportError::Protocol,
        ] {
            assert_eq!(classify_transport(&error), Outcome::Retryable);
        }
    }
}
