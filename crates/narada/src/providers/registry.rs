//! The provider registry (Milestone 12): the providers a configuration
//! defines, by name. The built-in `openai` and `anthropic` come first, then
//! the custom providers of `[providers.custom.<name>]`, which are
//! configuration only and never stored in the database.

use std::{
    collections::HashSet,
    sync::{Arc, Mutex, OnceLock, PoisonError},
};

use super::capabilities::{Dialect, Provider};

/// The most custom providers in a configuration.
pub(crate) const MAX_CUSTOM_PROVIDERS: usize = 64;

/// The providers of one configuration, in order: built-ins, then custom
/// providers. Names are unique.
#[derive(Clone, Debug)]
pub(crate) struct Registry(Arc<[Provider]>);

impl Default for Registry {
    /// The built-in providers only.
    fn default() -> Self {
        Self(Arc::from(Provider::BUILT_IN.as_slice()))
    }
}

impl Registry {
    /// The built-ins followed by the custom providers `(name, dialect)`.
    /// Callers validate the names with [`valid_custom_name`] and keep them
    /// unique.
    pub(crate) fn with_custom<'a>(custom: impl IntoIterator<Item = (&'a str, Dialect)>) -> Self {
        let providers: Vec<_> = Provider::BUILT_IN
            .into_iter()
            .chain(
                custom
                    .into_iter()
                    .map(|(name, dialect)| Provider::custom(intern(name), dialect)),
            )
            .collect();
        Self(Arc::from(providers))
    }

    /// The provider named `name`, if configured.
    pub(crate) fn get(&self, name: &str) -> Option<Provider> {
        self.0
            .iter()
            .copied()
            .find(|provider| provider.name() == name)
    }

    /// Every provider, built-ins first.
    pub(crate) fn iter(&self) -> impl Iterator<Item = Provider> + '_ {
        self.0.iter().copied()
    }

    /// The custom providers, in configuration order.
    pub(crate) fn custom(&self) -> impl Iterator<Item = Provider> + '_ {
        self.iter().filter(|provider| !provider.is_built_in())
    }
}

/// Whether `name` may name a custom provider: 1 to 32 characters from
/// `a-z`, `0-9`, and `_`, starting with a letter, and not a built-in name.
pub(crate) fn valid_custom_name(name: &str) -> bool {
    (1..=32).contains(&name.len())
        && name.as_bytes()[0].is_ascii_lowercase()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
        && !Provider::BUILT_IN
            .iter()
            .any(|provider| provider.name() == name)
}

/// The environment variable of a custom provider's credential.
pub(crate) fn credential_env(name: &str) -> &'static str {
    intern(&format!(
        "NARADA_PROVIDER_{}_API_KEY",
        name.to_ascii_uppercase()
    ))
}

/// The environment variable of a custom provider's base URL override.
pub(crate) fn base_url_env(name: &str) -> &'static str {
    intern(&format!(
        "NARADA_PROVIDER_{}_BASE_URL",
        name.to_ascii_uppercase()
    ))
}

/// The environment variable of a custom provider's AWS region override.
pub(crate) fn region_env(name: &str) -> &'static str {
    intern(&format!(
        "NARADA_PROVIDER_{}_REGION",
        name.to_ascii_uppercase()
    ))
}

/// The environment variable of a custom provider's AWS access key ID (`aws-sigv4`).
pub(crate) fn aws_access_key_env(name: &str) -> &'static str {
    intern(&format!(
        "NARADA_PROVIDER_{}_ACCESS_KEY_ID",
        name.to_ascii_uppercase()
    ))
}

/// The environment variable of a custom provider's AWS secret access key (`aws-sigv4`).
pub(crate) fn aws_secret_key_env(name: &str) -> &'static str {
    intern(&format!(
        "NARADA_PROVIDER_{}_SECRET_ACCESS_KEY",
        name.to_ascii_uppercase()
    ))
}

/// The environment variable of a custom provider's optional AWS session token (`aws-sigv4`).
pub(crate) fn aws_session_token_env(name: &str) -> &'static str {
    intern(&format!(
        "NARADA_PROVIDER_{}_SESSION_TOKEN",
        name.to_ascii_uppercase()
    ))
}

/// Returns a `'static` copy of `value`, shared by equal values.
///
/// Custom provider names and the setting names derived from them are
/// labels and error fields for the life of the process. Each distinct value
/// is allocated once, so loading a configuration again does not grow
/// memory; configurations hold at most [`MAX_CUSTOM_PROVIDERS`] names.
pub(crate) fn intern(value: &str) -> &'static str {
    static INTERNED: OnceLock<Mutex<HashSet<&'static str>>> = OnceLock::new();
    let mut interned = INTERNED
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    if let Some(existing) = interned.get(value) {
        return existing;
    }
    let leaked: &'static str = Box::leak(value.to_owned().into_boxed_str());
    interned.insert(leaked);
    leaked
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_lists_built_ins_first_and_finds_by_name() {
        let registry =
            Registry::with_custom([("groq", Dialect::OpenAi), ("relay", Dialect::Anthropic)]);
        let names: Vec<_> = registry.iter().map(Provider::name).collect();
        assert_eq!(names, ["openai", "anthropic", "groq", "relay"]);
        assert_eq!(registry.get("openai"), Some(Provider::OpenAi));
        let relay = registry.get("relay").unwrap();
        assert_eq!(relay.dialect(), Dialect::Anthropic);
        assert!(!relay.is_built_in());
        assert_eq!(registry.get("missing"), None);
        assert_eq!(registry.custom().count(), 2);
        assert_eq!(Registry::default().custom().count(), 0);
        assert!(Registry::default().get("groq").is_none());
    }

    #[test]
    fn custom_names_follow_the_grammar_and_exclude_built_ins() {
        for valid in ["g", "groq", "a1_b2", &"a".repeat(32)] {
            assert!(valid_custom_name(valid), "{valid}");
        }
        for invalid in [
            "",
            "openai",
            "anthropic",
            "1abc",
            "_abc",
            "Groq",
            "gr-oq",
            "gr oq",
            &"a".repeat(33),
        ] {
            assert!(!valid_custom_name(invalid), "{invalid}");
        }
    }

    #[test]
    fn interning_shares_one_copy_and_credential_names_are_uppercased() {
        let first = intern("interned_test");
        let second = intern(&String::from("interned_test"));
        assert!(std::ptr::eq(first, second));
        assert_eq!(
            credential_env("my_groq2"),
            "NARADA_PROVIDER_MY_GROQ2_API_KEY"
        );
    }
}
