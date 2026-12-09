//! Provider-neutral representation of a chat exchange.
//!
//! Codecs in sibling modules convert between provider wire formats and these
//! types. Nothing here names a provider field or performs I/O.

use std::collections::BTreeSet;

use serde_json::{Map, Value};

use crate::providers::capabilities::Feature;

/// A validated chat request, ready to be encoded for a provider.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ChatRequest {
    /// Provider model identifier, without any Narada selector prefix.
    pub(crate) model: String,
    /// System instructions in their original order.
    pub(crate) system: Vec<String>,
    /// Conversation turns. Adjacent turns never share a role, and the first
    /// turn is from the user.
    pub(crate) messages: Vec<Message>,
    pub(crate) max_tokens: u32,
    pub(crate) temperature: Option<f64>,
    pub(crate) top_p: Option<f64>,
    pub(crate) stop_sequences: Vec<String>,
    pub(crate) stream: bool,
    /// Report usage at the end of a stream.
    pub(crate) include_usage: bool,
    pub(crate) tools: Vec<Tool>,
    pub(crate) tool_choice: Option<ToolChoice>,
    /// `Some(false)` asks the model for at most one tool call per turn.
    pub(crate) parallel_tool_calls: Option<bool>,
    /// Opaque end-user identifier supplied by the client.
    pub(crate) user: Option<String>,
    /// Features the request uses, for capability validation.
    pub(crate) features: BTreeSet<Feature>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Role {
    User,
    Assistant,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Message {
    pub(crate) role: Role,
    pub(crate) content: Vec<Part>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Part {
    Text(String),
    Image(Image),
    /// A tool invocation made by the assistant.
    ToolCall {
        id: String,
        name: String,
        arguments: Map<String, Value>,
    },
    /// The result of a tool invocation, supplied by the user side.
    ToolResult {
        call_id: String,
        content: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Image {
    Base64 { media_type: String, data: String },
    Url(String),
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Tool {
    pub(crate) name: String,
    pub(crate) description: Option<String>,
    /// JSON Schema for the tool's input object.
    pub(crate) parameters: Value,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ToolChoice {
    Auto,
    None,
    Required,
    Named(String),
}

/// A complete, non-streamed model response.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ChatResponse {
    /// Provider response identifier.
    pub(crate) id: String,
    pub(crate) output: Vec<OutputPart>,
    pub(crate) stop_reason: Option<StopReason>,
    pub(crate) usage: Usage,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum OutputPart {
    Text(String),
    /// `arguments` is the serialized JSON input object.
    ToolCall {
        id: String,
        name: String,
        arguments: String,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StopReason {
    /// The model finished its turn, or the provider paused a long turn.
    EndTurn,
    StopSequence,
    MaxTokens,
    ToolUse,
    Refusal,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Usage {
    pub(crate) input_tokens: u64,
    pub(crate) output_tokens: u64,
    pub(crate) cache_read_input_tokens: u64,
    pub(crate) cache_creation_input_tokens: u64,
}

/// One translated streaming event, in provider order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum StreamEvent {
    /// The response began. `usage` holds the counts known so far.
    Start {
        id: String,
        usage: Usage,
    },
    TextDelta(String),
    /// A tool call began. `index` counts tool calls from 0 in this response.
    ToolCallStart {
        index: u32,
        id: String,
        name: String,
    },
    /// A fragment of a tool call's serialized JSON arguments.
    ToolCallDelta {
        index: u32,
        arguments: String,
    },
    /// The model stopped. `usage` holds the final cumulative counts.
    Stop {
        reason: Option<StopReason>,
        usage: Usage,
    },
    /// The provider completed the stream normally.
    End,
    /// The provider reported an error inside the stream.
    Error(ProviderError),
}

/// An error reported by the provider, either as a response or a stream event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProviderError {
    /// Provider error type, for example `overloaded_error`.
    pub(crate) kind: String,
    /// Provider error message, passed to the client unchanged.
    pub(crate) message: String,
}
