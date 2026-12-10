//! Catalog spec types: the unvalidated form shared by the TOML file, database
//! rows, and management API bodies. Field names are the TOML names. Values
//! that need path-named errors (enumerations, decimals, date-times, and
//! integers with bounds) stay raw here and are checked by `validate`.

use std::{fmt, time::SystemTime};

use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{self, MapAccess, Visitor, value::MapAccessDeserializer},
};

use super::time;
use crate::config::Secret;

/// The whole catalog: organizations with their teams and keys, model
/// aliases, and pricing. Sections are optional.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct CatalogSpec {
    pub(crate) organizations: Vec<OrganizationSpec>,
    pub(crate) models: Vec<ModelSpec>,
    pub(crate) pricing: Vec<PricingSpec>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OrganizationSpec {
    pub(crate) id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) routes: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) models: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) limits: Option<LimitsSpec>,
    #[serde(default)]
    pub(crate) teams: Vec<TeamSpec>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TeamSpec {
    pub(crate) id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) routes: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) models: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) limits: Option<LimitsSpec>,
    #[serde(default)]
    pub(crate) keys: Vec<KeySpec>,
}

/// A virtual key. The hash is derived from key material, so debug output
/// omits it.
#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct KeySpec {
    pub(crate) id: String,
    pub(crate) sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) expires_at: Option<Timestamp>,
    #[serde(default)]
    pub(crate) disabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) routes: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) models: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) limits: Option<LimitsSpec>,
}

impl fmt::Debug for KeySpec {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("KeySpec")
            .field("id", &self.id)
            .field("sha256", &"<redacted>")
            .field("expires_at", &self.expires_at)
            .field("disabled", &self.disabled)
            .field("routes", &self.routes)
            .field("models", &self.models)
            .field("limits", &self.limits)
            .finish()
    }
}

/// The prefix of generated virtual keys, as `narada keys generate` writes them.
const GENERATED_KEY_PREFIX: &str = "nk_";

/// A key creation body: a [`KeySpec`] whose `sha256` may be omitted, in which
/// case Narada generates the key.
#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NewKeySpec {
    pub(crate) id: String,
    #[serde(default)]
    pub(crate) sha256: Option<String>,
    #[serde(default)]
    pub(crate) expires_at: Option<Timestamp>,
    #[serde(default)]
    pub(crate) disabled: bool,
    #[serde(default)]
    pub(crate) routes: Option<Vec<String>>,
    #[serde(default)]
    pub(crate) models: Option<Vec<String>>,
    #[serde(default)]
    pub(crate) limits: Option<LimitsSpec>,
}

impl fmt::Debug for NewKeySpec {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("NewKeySpec")
            .field("id", &self.id)
            .field("sha256", &self.sha256.as_ref().map(|_| "<redacted>"))
            .field("expires_at", &self.expires_at)
            .field("disabled", &self.disabled)
            .field("routes", &self.routes)
            .field("models", &self.models)
            .field("limits", &self.limits)
            .finish()
    }
}

impl NewKeySpec {
    /// Returns the key spec to validate. Without a `sha256`, generates the key
    /// `nk_` followed by the hex of `random` (32 bytes from the OS random
    /// source), uses its hash, and returns the key to show once.
    pub(crate) fn into_key_spec(self, random: &[u8; 32]) -> (KeySpec, Option<Secret>) {
        let (sha256, key) = match self.sha256 {
            Some(sha256) => (sha256, None),
            None => {
                let key = format!(
                    "{GENERATED_KEY_PREFIX}{}",
                    crate::access::keys::to_hex(random)
                );
                let sha256 =
                    crate::access::keys::to_hex(&crate::access::keys::digest(key.as_bytes()));
                (sha256, Some(Secret::new(key)))
            }
        };
        (
            KeySpec {
                id: self.id,
                sha256,
                expires_at: self.expires_at,
                disabled: self.disabled,
                routes: self.routes,
                models: self.models,
                limits: self.limits,
            },
            key,
        )
    }
}

/// A `limits` table of an organization, team, or key. Every field is optional.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LimitsSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) requests_per_minute: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) tokens_per_minute: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) max_concurrent_requests: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) budget_usd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) budget_period: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) token_quota: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) token_quota_period: Option<String>,
}

/// A model alias and its deployments.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ModelSpec {
    pub(crate) name: String,
    #[serde(default)]
    pub(crate) deployments: Vec<DeploymentSpec>,
    /// `priority` when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) strategy: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) rules: Vec<RuleSpec>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DeploymentSpec {
    pub(crate) provider: String,
    pub(crate) model: String,
    #[serde(default)]
    pub(crate) priority: i64,
    #[serde(default = "default_deployment_weight")]
    pub(crate) weight: i64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) tags: Vec<String>,
}

/// A routing rule of a model alias.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RuleSpec {
    #[serde(default)]
    pub(crate) when: WhenSpec,
    #[serde(default)]
    pub(crate) require_tags: Vec<String>,
}

/// The conditions of a routing rule; every present one must match.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WhenSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) organization: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) team: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) key_id: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) header: Option<HeaderConditionSpec>,
}

/// A request header condition: `name` starts with `x-narada-route-`.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct HeaderConditionSpec {
    pub(crate) name: String,
    pub(crate) values: Vec<String>,
}

fn default_deployment_weight() -> i64 {
    1
}

/// One versioned price entry, in USD per million tokens.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PricingSpec {
    pub(crate) provider: String,
    pub(crate) model: String,
    pub(crate) effective_from: Timestamp,
    pub(crate) input_per_million: String,
    pub(crate) output_per_million: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) cache_read_per_million: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) cache_write_per_million: Option<String>,
}

/// A partial update of an organization or team. Present fields replace the
/// stored ones; `null` clears an optional field. The id may be repeated but
/// never changed.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LevelPatch {
    #[serde(default)]
    pub(crate) id: Option<String>,
    #[serde(default, deserialize_with = "present")]
    pub(crate) routes: Option<Option<Vec<String>>>,
    #[serde(default, deserialize_with = "present")]
    pub(crate) models: Option<Option<Vec<String>>>,
    #[serde(default, deserialize_with = "present")]
    pub(crate) limits: Option<Option<LimitsSpec>>,
}

impl LevelPatch {
    /// The names of the fields present, for the audit log.
    pub(crate) fn field_names(&self) -> Vec<&'static str> {
        [
            ("routes", self.routes.is_some()),
            ("models", self.models.is_some()),
            ("limits", self.limits.is_some()),
        ]
        .into_iter()
        .filter_map(|(name, present)| present.then_some(name))
        .collect()
    }
}

/// A partial update of a virtual key, like [`LevelPatch`]. The id and hash
/// are immutable; rotate a key by creating another.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct KeyPatch {
    #[serde(default)]
    pub(crate) id: Option<String>,
    #[serde(default, deserialize_with = "present")]
    pub(crate) expires_at: Option<Option<Timestamp>>,
    #[serde(default)]
    pub(crate) disabled: Option<bool>,
    #[serde(default, deserialize_with = "present")]
    pub(crate) routes: Option<Option<Vec<String>>>,
    #[serde(default, deserialize_with = "present")]
    pub(crate) models: Option<Option<Vec<String>>>,
    #[serde(default, deserialize_with = "present")]
    pub(crate) limits: Option<Option<LimitsSpec>>,
}

impl KeyPatch {
    /// The names of the fields present, for the audit log.
    pub(crate) fn field_names(&self) -> Vec<&'static str> {
        [
            ("expires_at", self.expires_at.is_some()),
            ("disabled", self.disabled.is_some()),
            ("routes", self.routes.is_some()),
            ("models", self.models.is_some()),
            ("limits", self.limits.is_some()),
        ]
        .into_iter()
        .filter_map(|(name, present)| present.then_some(name))
        .collect()
    }
}

/// Distinguishes a present field, including `null`, from an absent one.
fn present<'de, T: Deserialize<'de>, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Option<T>>, D::Error> {
    Option::<T>::deserialize(deserializer).map(Some)
}

/// An instant as written in the source: a TOML date-time or a string.
/// Validation accepts offset date-times at or after the Unix epoch, so text
/// that is not one is kept and reported with its path. Serializes as RFC 3339
/// in UTC with `Z` when valid, and as written otherwise.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Timestamp(String);

impl Timestamp {
    pub(crate) fn from_system_time(time: SystemTime) -> Self {
        Self(time::format_rfc3339(time))
    }

    /// The instant, or `None` unless it is an offset date-time at or after
    /// the Unix epoch.
    pub(crate) fn to_system_time(&self) -> Option<SystemTime> {
        time::parse_offset_date_time(&self.0)
    }
}

impl From<&str> for Timestamp {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

impl Serialize for Timestamp {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.to_system_time() {
            Some(time) => serializer.serialize_str(&time::format_rfc3339(time)),
            None => serializer.serialize_str(&self.0),
        }
    }
}

impl<'de> Deserialize<'de> for Timestamp {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct TimestampVisitor;

        impl<'de> Visitor<'de> for TimestampVisitor {
            type Value = Timestamp;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("an offset date-time or an RFC 3339 string")
            }

            fn visit_str<E: de::Error>(self, value: &str) -> Result<Timestamp, E> {
                Ok(Timestamp(value.to_owned()))
            }

            // TOML presents its date-times as a map that its own type reads.
            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Timestamp, A::Error> {
                toml::value::Datetime::deserialize(MapAccessDeserializer::new(map))
                    .map(|datetime| Timestamp(datetime.to_string()))
            }
        }

        deserializer.deserialize_any(TimestampVisitor)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[derive(Debug, Deserialize)]
    struct Holder {
        at: Timestamp,
    }

    #[test]
    fn timestamps_read_toml_date_times_and_strings_and_write_utc() {
        for input in [
            "at = 2026-12-10T08:15:30+05:45",
            "at = '2026-12-10T08:15:30+05:45'",
            "at = 2026-12-10T02:30:30Z",
        ] {
            let holder: Holder = toml::from_str(input).unwrap();
            assert_eq!(
                serde_json::to_value(&holder.at).unwrap(),
                json!("2026-12-10T02:30:30Z"),
                "{input}"
            );
        }
        let holder: Holder =
            serde_json::from_value(json!({"at": "2026-12-10T08:15:30+05:45"})).unwrap();
        assert_eq!(
            serde_json::to_value(&holder.at).unwrap(),
            json!("2026-12-10T02:30:30Z")
        );

        // Local forms and other text are kept for a path-named error.
        for (input, kept) in [
            ("at = 2031-04-05T06:07:08", "2031-04-05T06:07:08"),
            ("at = 2031-04-05", "2031-04-05"),
            ("at = 'tomorrow'", "tomorrow"),
        ] {
            let holder: Holder = toml::from_str(input).unwrap();
            assert_eq!(holder.at.to_system_time(), None);
            assert_eq!(serde_json::to_value(&holder.at).unwrap(), json!(kept));
        }

        for input in ["at = 1", "at = true", "at = [2026-01-01T00:00:00Z]"] {
            assert!(toml::from_str::<Holder>(input).is_err(), "{input}");
        }
        for input in [json!({"at": 1}), json!({"at": null}), json!({"at": {}})] {
            assert!(serde_json::from_value::<Holder>(input).is_err());
        }
    }

    #[test]
    fn patches_distinguish_absent_null_and_present_fields() {
        let patch: LevelPatch = serde_json::from_value(json!({})).unwrap();
        assert_eq!(patch, LevelPatch::default());
        assert!(patch.field_names().is_empty());

        let patch: LevelPatch =
            serde_json::from_value(json!({"routes": null, "models": ["m"], "id": "org"})).unwrap();
        assert_eq!(patch.id.as_deref(), Some("org"));
        assert_eq!(patch.routes, Some(None));
        assert_eq!(patch.models, Some(Some(vec!["m".to_owned()])));
        assert_eq!(patch.limits, None);
        assert_eq!(patch.field_names(), ["routes", "models"]);

        let patch: KeyPatch = serde_json::from_value(json!({
            "expires_at": null,
            "disabled": true,
            "limits": {"requests_per_minute": 5},
        }))
        .unwrap();
        assert_eq!(patch.expires_at, Some(None));
        assert_eq!(patch.disabled, Some(true));
        assert_eq!(
            patch.limits,
            Some(Some(LimitsSpec {
                requests_per_minute: Some(5),
                ..LimitsSpec::default()
            }))
        );
        assert_eq!(patch.field_names(), ["expires_at", "disabled", "limits"]);

        for body in [
            json!({"teams": []}),
            json!({"sha256": "00"}),
            json!({"extra": 1}),
        ] {
            assert!(serde_json::from_value::<KeyPatch>(body.clone()).is_err());
            assert!(serde_json::from_value::<LevelPatch>(body).is_err());
        }
    }

    #[test]
    fn new_keys_generate_material_only_without_a_hash() {
        let random = [0xab; 32];
        let given = NewKeySpec {
            id: "k".to_owned(),
            sha256: Some("0".repeat(64)),
            expires_at: None,
            disabled: false,
            routes: None,
            models: None,
            limits: None,
        };
        let (spec, key) = given.clone().into_key_spec(&random);
        assert!(key.is_none());
        assert_eq!(spec.sha256, "0".repeat(64));

        let (spec, key) = NewKeySpec {
            sha256: None,
            ..given
        }
        .into_key_spec(&random);
        let key = key.unwrap();
        assert_eq!(key.expose(), format!("nk_{}", "ab".repeat(32)));
        assert_eq!(
            spec.sha256,
            crate::access::keys::to_hex(&crate::access::keys::digest(key.expose().as_bytes()))
        );
        assert!(!format!("{spec:?}").contains(&spec.sha256));
    }

    #[test]
    fn new_key_bodies_parse_with_and_without_a_hash() {
        let body: NewKeySpec = serde_json::from_value(json!({"id": "k"})).unwrap();
        assert!(body.sha256.is_none());
        let body: NewKeySpec =
            serde_json::from_value(json!({"id": "k", "sha256": "feedface"})).unwrap();
        assert!(!format!("{body:?}").contains("feedface"));
        assert!(serde_json::from_value::<NewKeySpec>(json!({"id": "k", "x": 1})).is_err());
    }
}
