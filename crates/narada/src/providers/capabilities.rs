/// The protocol a provider speaks: it selects the protocol module, the
/// native route, and the capabilities.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Dialect {
    OpenAi,
    Anthropic,
    Gemini,
    Bedrock,
}

impl Dialect {
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::OpenAi => "openai",
            Self::Anthropic => "anthropic",
            Self::Gemini => "gemini",
            Self::Bedrock => "bedrock",
        }
    }

    pub(crate) const fn capabilities(self) -> &'static Capabilities {
        match self {
            Self::OpenAi => &OPENAI_CAPABILITIES,
            Self::Anthropic => &ANTHROPIC_CAPABILITIES,
            Self::Gemini => &GEMINI_CAPABILITIES,
            Self::Bedrock => &BEDROCK_CAPABILITIES,
        }
    }
}

/// A configured provider: the built-in `openai` or `anthropic`, or a custom
/// provider (Milestone 12) with its name and dialect. Names are unique in a
/// configuration, and custom names are interned (see
/// [`super::registry`]), so the identity is cheap to copy and compare.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Provider {
    name: &'static str,
    dialect: Dialect,
}

#[allow(non_upper_case_globals)]
impl Provider {
    /// The built-in OpenAI provider. Named like a variant so that the
    /// built-ins read as before custom providers existed.
    pub(crate) const OpenAi: Self = Self {
        name: "openai",
        dialect: Dialect::OpenAi,
    };
    /// The built-in Anthropic provider.
    pub(crate) const Anthropic: Self = Self {
        name: "anthropic",
        dialect: Dialect::Anthropic,
    };
}

impl Provider {
    /// The built-in providers, in their fixed order.
    pub(crate) const BUILT_IN: [Self; 2] = [Self::OpenAi, Self::Anthropic];

    /// A custom provider; `name` comes from the registry's interner.
    pub(super) const fn custom(name: &'static str, dialect: Dialect) -> Self {
        Self { name, dialect }
    }

    pub(crate) const fn name(self) -> &'static str {
        self.name
    }

    pub(crate) const fn dialect(self) -> Dialect {
        self.dialect
    }

    pub(crate) fn is_built_in(self) -> bool {
        Self::BUILT_IN.contains(&self)
    }

    pub(crate) const fn capabilities(self) -> &'static Capabilities {
        self.dialect.capabilities()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Operation {
    ChatCompletions,
    Messages,
    Embeddings,
    Responses,
}

impl Operation {
    pub(crate) const fn path(self) -> &'static str {
        match self {
            Self::ChatCompletions => "/v1/chat/completions",
            Self::Messages => "/v1/messages",
            Self::Embeddings => "/v1/embeddings",
            Self::Responses => "/v1/responses",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum Feature {
    Streaming,
    ToolUse,
    ImageInput,
    DocumentInput,
    StructuredOutput,
    Reasoning,
}

#[derive(Debug)]
pub(crate) struct Capabilities {
    pub(crate) operations: &'static [Operation],
    pub(crate) features: &'static [Feature],
}

impl Capabilities {
    pub(crate) fn supports_operation(&self, op: Operation) -> bool {
        self.operations.contains(&op)
    }

    pub(crate) fn supports_feature(&self, feature: Feature) -> bool {
        self.features.contains(&feature)
    }
}

const ALL_FEATURES: &[Feature] = &[
    Feature::Streaming,
    Feature::ToolUse,
    Feature::ImageInput,
    Feature::DocumentInput,
    Feature::StructuredOutput,
    Feature::Reasoning,
];

const OPENAI_CAPABILITIES: Capabilities = Capabilities {
    operations: &[
        Operation::ChatCompletions,
        Operation::Embeddings,
        Operation::Responses,
    ],
    features: ALL_FEATURES,
};

const ANTHROPIC_CAPABILITIES: Capabilities = Capabilities {
    operations: &[Operation::Messages],
    features: ALL_FEATURES,
};

const GEMINI_CAPABILITIES: Capabilities = Capabilities {
    operations: &[],
    features: ALL_FEATURES,
};

const BEDROCK_CAPABILITIES: Capabilities = Capabilities {
    operations: &[],
    features: ALL_FEATURES,
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn providers_have_stable_names_and_operation_paths() {
        assert_eq!(Provider::OpenAi.name(), "openai");
        assert_eq!(Provider::Anthropic.name(), "anthropic");
        assert_eq!(Operation::ChatCompletions.path(), "/v1/chat/completions");
        assert_eq!(Operation::Messages.path(), "/v1/messages");
        assert_eq!(Operation::Embeddings.path(), "/v1/embeddings");
        assert_eq!(Operation::Responses.path(), "/v1/responses");
    }

    #[test]
    fn providers_declare_their_native_operation_and_all_six_features() {
        let features = [
            Feature::Streaming,
            Feature::ToolUse,
            Feature::ImageInput,
            Feature::DocumentInput,
            Feature::StructuredOutput,
            Feature::Reasoning,
        ];
        for (provider, native, other) in [
            (
                Provider::OpenAi,
                &[
                    Operation::ChatCompletions,
                    Operation::Embeddings,
                    Operation::Responses,
                ][..],
                Operation::Messages,
            ),
            (
                Provider::Anthropic,
                &[Operation::Messages][..],
                Operation::ChatCompletions,
            ),
        ] {
            let capabilities = provider.capabilities();
            assert_eq!(capabilities.operations, native);
            for &op in native {
                assert!(capabilities.supports_operation(op));
            }
            assert!(!capabilities.supports_operation(other));
            assert_eq!(capabilities.features.len(), features.len());
            for feature in features {
                assert!(capabilities.supports_feature(feature));
            }
        }
    }
}
