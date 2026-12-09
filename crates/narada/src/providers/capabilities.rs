#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Provider {
    OpenAi,
    Anthropic,
}

impl Provider {
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::OpenAi => "openai",
            Self::Anthropic => "anthropic",
        }
    }

    pub(crate) const fn capabilities(self) -> &'static Capabilities {
        match self {
            Self::OpenAi => &OPENAI_CAPABILITIES,
            Self::Anthropic => &ANTHROPIC_CAPABILITIES,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Operation {
    ChatCompletions,
    Messages,
}

impl Operation {
    pub(crate) const fn path(self) -> &'static str {
        match self {
            Self::ChatCompletions => "/v1/chat/completions",
            Self::Messages => "/v1/messages",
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
    #[allow(dead_code)] // Feature validation is deferred until Milestone 4.
    pub(crate) features: &'static [Feature],
}

#[allow(dead_code)] // Capability validation is deferred until Milestone 4.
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
    operations: &[Operation::ChatCompletions],
    features: ALL_FEATURES,
};

const ANTHROPIC_CAPABILITIES: Capabilities = Capabilities {
    operations: &[Operation::Messages],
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
                Operation::ChatCompletions,
                Operation::Messages,
            ),
            (
                Provider::Anthropic,
                Operation::Messages,
                Operation::ChatCompletions,
            ),
        ] {
            let capabilities = provider.capabilities();
            assert_eq!(capabilities.operations, [native]);
            assert!(capabilities.supports_operation(native));
            assert!(!capabilities.supports_operation(other));
            assert_eq!(capabilities.features.len(), features.len());
            for feature in features {
                assert!(capabilities.supports_feature(feature));
            }
        }
    }
}
