//! Virtual key hashing and the in-memory key store.
//!
//! Keys are stored only as SHA-256 digests of the full key string and are
//! looked up by the digest of the presented token.

use std::{collections::HashMap, sync::Arc, time::SystemTime};

use ring::digest::SHA256;

use super::{policy::Policy, principal::Principal};

/// A SHA-256 digest of a key.
pub(crate) type Digest = [u8; 32];

/// Returns the SHA-256 digest of `key`.
pub(crate) fn digest(key: &[u8]) -> Digest {
    let mut output = [0; 32];
    output.copy_from_slice(ring::digest::digest(&SHA256, key).as_ref());
    output
}

/// Formats a digest as 64 lowercase hexadecimal characters.
pub(crate) fn to_hex(digest: &Digest) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut hex = String::with_capacity(64);
    for byte in digest {
        hex.push(char::from(HEX[usize::from(byte >> 4)]));
        hex.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    hex
}

/// Parses exactly 64 lowercase hexadecimal characters.
pub(crate) fn parse_hex(hex: &str) -> Option<Digest> {
    fn nibble(byte: u8) -> Option<u8> {
        match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            _ => None,
        }
    }

    let bytes = hex.as_bytes();
    if bytes.len() != 64 {
        return None;
    }
    let mut output = [0; 32];
    for (slot, pair) in output.iter_mut().zip(bytes.chunks_exact(2)) {
        let [high, low] = pair else {
            return None;
        };
        *slot = (nibble(*high)? << 4) | nibble(*low)?;
    }
    Some(output)
}

/// A configured virtual key, identified publicly by `id`.
pub(crate) struct VirtualKey {
    pub(crate) id: String,
    pub(crate) organization: String,
    pub(crate) team: String,
    pub(crate) digest: Digest,
    pub(crate) expires_at: Option<SystemTime>,
    pub(crate) disabled: bool,
    pub(crate) policy: Policy,
}

struct Entry {
    principal: Principal,
    expires_at: Option<SystemTime>,
    disabled: bool,
}

impl Entry {
    fn is_active_at(&self, now: SystemTime) -> bool {
        !self.disabled && self.expires_at.is_none_or(|expires_at| now < expires_at)
    }
}

/// Virtual keys indexed by digest.
#[derive(Default)]
pub(crate) struct KeyStore {
    entries: HashMap<Digest, Entry>,
}

impl KeyStore {
    /// Builds the store. Configuration guarantees unique digests; if a digest
    /// repeats, the first key wins.
    pub(crate) fn new(keys: Vec<VirtualKey>) -> Self {
        let mut organizations: HashMap<String, Arc<str>> = HashMap::new();
        let mut teams: HashMap<(String, String), Arc<str>> = HashMap::new();
        let mut entries = HashMap::with_capacity(keys.len());
        for key in keys {
            let organization = Arc::clone(
                organizations
                    .entry(key.organization.clone())
                    .or_insert_with(|| Arc::from(key.organization.as_str())),
            );
            let team = Arc::clone(
                teams
                    .entry((key.organization, key.team.clone()))
                    .or_insert_with(|| Arc::from(key.team.as_str())),
            );
            let principal =
                Principal::virtual_key(Arc::from(key.id), organization, team, Arc::new(key.policy));
            entries.entry(key.digest).or_insert(Entry {
                principal,
                expires_at: key.expires_at,
                disabled: key.disabled,
            });
        }
        Self { entries }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    /// Counts keys that are disabled or expired at `now`.
    pub(crate) fn inactive_at(&self, now: SystemTime) -> usize {
        self.entries
            .values()
            .filter(|entry| !entry.is_active_at(now))
            .count()
    }

    /// Whether any key's effective policy restricts models.
    pub(crate) fn restricts_models(&self) -> bool {
        self.entries
            .values()
            .any(|entry| entry.principal.policy().restricts_models())
    }

    /// Returns the key's principal if `token` matches an enabled key that has
    /// not expired. A key expires when `expires_at` is at or before `now`.
    pub(crate) fn authenticate(&self, token: &[u8], now: SystemTime) -> Option<Principal> {
        self.entries
            .get(&digest(token))
            .filter(|entry| entry.is_active_at(now))
            .map(|entry| entry.principal.clone())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::{
        access::policy::{ModelPattern, Rules},
        providers::capabilities::Operation,
    };

    const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    const ABC_SHA256: &str = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";

    fn key(id: &str, token: &str) -> VirtualKey {
        VirtualKey {
            id: id.to_owned(),
            organization: "acme".to_owned(),
            team: "search".to_owned(),
            digest: digest(token.as_bytes()),
            expires_at: None,
            disabled: false,
            policy: Policy::unrestricted(),
        }
    }

    fn at(seconds: u64) -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_secs(seconds)
    }

    #[test]
    fn digest_matches_known_sha256_vectors() {
        assert_eq!(to_hex(&digest(b"")), EMPTY_SHA256);
        assert_eq!(to_hex(&digest(b"abc")), ABC_SHA256);
    }

    #[test]
    fn hex_round_trips_and_rejects_invalid_text() {
        let parsed = parse_hex(ABC_SHA256).unwrap();
        assert_eq!(parsed, digest(b"abc"));
        assert_eq!(to_hex(&parsed), ABC_SHA256);

        let uppercase = ABC_SHA256.to_ascii_uppercase();
        let short = &ABC_SHA256[..63];
        let long = format!("{ABC_SHA256}0");
        let non_hex = format!("{}g", &ABC_SHA256[..63]);
        let multibyte = format!("{}\u{e9}", &ABC_SHA256[..62]);
        for invalid in [
            uppercase.as_str(),
            short,
            long.as_str(),
            non_hex.as_str(),
            multibyte.as_str(),
            "",
        ] {
            assert_eq!(parse_hex(invalid), None, "{invalid:?}");
        }
    }

    #[test]
    fn authenticate_returns_the_principal_of_a_known_key() {
        let mut restricted = key("search-prod", "placeholder-key-one");
        restricted.policy = Policy::new(vec![Rules {
            routes: Some(vec![Operation::Messages]),
            models: Some(vec![ModelPattern::parse("fast").unwrap()]),
        }]);
        let store = KeyStore::new(vec![restricted, key("other", "placeholder-key-two")]);
        assert_eq!(store.len(), 2);
        assert!(!store.is_empty());
        assert!(store.restricts_models());

        let principal = store.authenticate(b"placeholder-key-one", at(0)).unwrap();
        assert_eq!(principal.key_id(), "search-prod");
        assert_eq!(principal.organization(), Some("acme"));
        assert_eq!(principal.team(), Some("search"));
        assert!(!principal.policy().allows_route(Operation::ChatCompletions));
        assert!(principal.policy().allows_model(Some("fast")));

        let other = store.authenticate(b"placeholder-key-two", at(0)).unwrap();
        assert_eq!(other.key_id(), "other");
        assert!(!other.policy().restricts_models());
    }

    #[test]
    fn unknown_keys_do_not_authenticate() {
        let store = KeyStore::new(vec![key("search-prod", "placeholder-key-one")]);
        assert!(
            store
                .authenticate(b"placeholder-key-unknown", at(0))
                .is_none()
        );
        assert!(store.authenticate(b"", at(0)).is_none());

        let empty = KeyStore::new(Vec::new());
        assert!(empty.is_empty());
        assert_eq!(empty.len(), 0);
        assert!(!empty.restricts_models());
        assert!(empty.authenticate(b"placeholder-key-one", at(0)).is_none());
    }

    #[test]
    fn a_key_expires_at_the_exact_instant() {
        let mut expiring = key("expiring", "placeholder-key-one");
        expiring.expires_at = Some(at(100));
        let store = KeyStore::new(vec![expiring]);

        let just_before = at(100) - Duration::from_nanos(1);
        assert!(
            store
                .authenticate(b"placeholder-key-one", just_before)
                .is_some()
        );
        assert_eq!(store.inactive_at(just_before), 0);
        assert!(
            store
                .authenticate(b"placeholder-key-one", at(100))
                .is_none()
        );
        assert_eq!(store.inactive_at(at(100)), 1);
        assert!(
            store
                .authenticate(b"placeholder-key-one", at(101))
                .is_none()
        );
    }

    #[test]
    fn disabled_keys_do_not_authenticate() {
        let mut disabled = key("disabled", "placeholder-key-one");
        disabled.disabled = true;
        let mut future = key("future", "placeholder-key-two");
        future.expires_at = Some(at(1_000));
        let store = KeyStore::new(vec![
            disabled,
            future,
            key("active", "placeholder-key-three"),
        ]);

        assert!(store.authenticate(b"placeholder-key-one", at(0)).is_none());
        assert!(store.authenticate(b"placeholder-key-two", at(0)).is_some());
        assert!(
            store
                .authenticate(b"placeholder-key-three", at(0))
                .is_some()
        );
        assert_eq!(store.inactive_at(at(0)), 1);
        assert_eq!(store.inactive_at(at(1_000)), 2);
    }
}
