//! Anthropic Messages request encoding (section 6).

use serde_json::{Value, json};

use crate::translate::ir::{ChatRequest, Image, Message, Part, Role, Tool, ToolChoice};

/// Encode an IR request as an Anthropic Messages JSON body.
pub(crate) fn encode(request: &ChatRequest) -> Vec<u8> {
    let messages: Vec<_> = request.messages.iter().map(encode_message).collect();
    let mut body = json!({
        "model": request.model,
        "max_tokens": request.max_tokens,
        "messages": messages,
    });

    if request.system.iter().any(|text| !text.is_empty()) {
        let system: Vec<_> = request
            .system
            .iter()
            .filter(|text| !text.is_empty())
            .map(|text| text_block(text))
            .collect();
        body["system"] = json!(system);
    }
    if let Some(temperature) = request.temperature {
        body["temperature"] = json!(temperature);
    }
    if let Some(top_p) = request.top_p {
        body["top_p"] = json!(top_p);
    }
    if !request.stop_sequences.is_empty() {
        body["stop_sequences"] = json!(request.stop_sequences);
    }
    if request.stream {
        body["stream"] = json!(true);
    }
    if !request.tools.is_empty() {
        let tools: Vec<_> = request.tools.iter().map(encode_tool).collect();
        body["tools"] = json!(tools);
    }
    let disable_parallel = request.parallel_tool_calls == Some(false);
    if let Some(choice) = request
        .tool_choice
        .as_ref()
        .or(disable_parallel.then_some(&ToolChoice::Auto))
    {
        let mut encoded = match choice {
            ToolChoice::Auto => json!({"type": "auto"}),
            ToolChoice::None => json!({"type": "none"}),
            ToolChoice::Required => json!({"type": "any"}),
            ToolChoice::Named(name) => json!({"type": "tool", "name": name}),
        };
        if disable_parallel && *choice != ToolChoice::None {
            encoded["disable_parallel_tool_use"] = json!(true);
        }
        body["tool_choice"] = encoded;
    }
    if let Some(user) = &request.user {
        body["metadata"] = json!({"user_id": user});
    }

    body.to_string().into_bytes()
}

fn encode_message(message: &Message) -> Value {
    let role = match message.role {
        Role::User => "user",
        Role::Assistant => "assistant",
    };
    // Anthropic rejects empty text blocks, which OpenAI clients commonly send
    // as `"content": ""` next to `tool_calls`.
    let content: Vec<_> = message
        .content
        .iter()
        .filter(|part| !matches!(part, Part::Text(text) if text.is_empty()))
        .map(encode_part)
        .collect();
    json!({"role": role, "content": content})
}

fn text_block(text: &str) -> Value {
    json!({"type": "text", "text": text})
}

fn encode_part(part: &Part) -> Value {
    match part {
        Part::Text(text) => text_block(text),
        Part::Image(image) => {
            let source = match image {
                Image::Base64 { media_type, data } => {
                    json!({"type": "base64", "media_type": media_type, "data": data})
                }
                Image::Url(url) => json!({"type": "url", "url": url}),
            };
            json!({"type": "image", "source": source})
        }
        Part::ToolCall {
            id,
            name,
            arguments,
        } => json!({"type": "tool_use", "id": id, "name": name, "input": arguments}),
        Part::ToolResult { call_id, content } => {
            json!({"type": "tool_result", "tool_use_id": call_id, "content": content})
        }
    }
}

fn encode_tool(tool: &Tool) -> Value {
    let mut encoded = json!({"name": tool.name, "input_schema": tool.parameters});
    if let Some(description) = &tool.description {
        encoded["description"] = json!(description);
    }
    encoded
}

#[cfg(test)]
mod tests {
    use crate::{providers::capabilities::Provider, translate::openai::request::decode};

    use super::*;

    fn translate(input: Value) -> Value {
        let request = decode(
            input.to_string().as_bytes(),
            4096,
            Provider::Anthropic.capabilities(),
        )
        .unwrap();
        serde_json::from_slice(&encode(&request)).unwrap()
    }

    #[test]
    fn encodes_text_with_defaults_and_omits_absent_options() {
        assert_eq!(
            translate(json!({
                "model": "anthropic/example",
                "messages": [{"role": "user", "content": "Hello"}],
                "stream": false,
                "stop": [],
                "tools": [],
                "parallel_tool_calls": true,
                "n": 1,
                "logprobs": false,
                "presence_penalty": 0.0,
                "frequency_penalty": 0,
                "response_format": {"type": "text"},
                "modalities": ["text"],
                "store": false
            })),
            json!({
                "model": "example",
                "max_tokens": 4096,
                "messages": [{"role": "user", "content": [{"type": "text", "text": "Hello"}]}]
            })
        );
    }

    #[test]
    fn hoists_instructions_merges_turns_and_maps_generation_options() {
        assert_eq!(
            translate(json!({
                "model": "anthropic/example",
                "max_completion_tokens": 80,
                "max_tokens": 100,
                "temperature": 0.0,
                "top_p": 1.0,
                "stop": ["end", "stop", "done", "finish"],
                "stream": true,
                "stream_options": {"include_usage": true},
                "user": "example-user",
                "messages": [
                    {"role": "system", "content": "Be concise"},
                    {"role": "user", "content": "Hello"},
                    {"role": "developer", "content": [
                        {"type": "text", "text": "Be clear"},
                        {"type": "text", "text": "Use plain language"}
                    ]},
                    {"role": "user", "content": "How are you?"},
                    {"role": "assistant", "content": "Well"},
                    {"role": "assistant", "content": [{"type": "text", "text": "Thanks"}]},
                    {"role": "user", "content": "Glad to hear it"},
                    {"role": "system", "content": "Stay on topic"}
                ]
            })),
            json!({
                "model": "example",
                "max_tokens": 80,
                "temperature": 0.0,
                "top_p": 1.0,
                "stop_sequences": ["end", "stop", "done", "finish"],
                "stream": true,
                "metadata": {"user_id": "example-user"},
                "system": [
                    {"type": "text", "text": "Be concise"},
                    {"type": "text", "text": "Be clear"},
                    {"type": "text", "text": "Use plain language"},
                    {"type": "text", "text": "Stay on topic"}
                ],
                "messages": [
                    {"role": "user", "content": [
                        {"type": "text", "text": "Hello"},
                        {"type": "text", "text": "How are you?"}
                    ]},
                    {"role": "assistant", "content": [
                        {"type": "text", "text": "Well"},
                        {"type": "text", "text": "Thanks"}
                    ]},
                    {"role": "user", "content": [{"type": "text", "text": "Glad to hear it"}]}
                ]
            })
        );
    }

    #[test]
    fn encodes_base64_and_remote_images_in_order() {
        let mut input = vec![json!({"type": "text", "text": "Describe these"})];
        let mut output = vec![json!({"type": "text", "text": "Describe these"})];
        for media_type in ["image/jpeg", "image/png", "image/gif", "image/webp"] {
            input.push(json!({
                "type": "image_url",
                "image_url": {"url": format!("data:{media_type};base64,AA=="), "detail": "low"}
            }));
            output.push(json!({
                "type": "image",
                "source": {"type": "base64", "media_type": media_type, "data": "AA=="}
            }));
        }
        for url in [
            "https://example.test/one.png",
            "http://example.test/two.png?v=2",
        ] {
            input.push(json!({"type": "image_url", "image_url": {"url": url}}));
            output.push(json!({"type": "image", "source": {"type": "url", "url": url}}));
        }
        assert_eq!(
            translate(json!({
                "model": "anthropic/example",
                "messages": [{"role": "user", "content": input}]
            })),
            json!({
                "model": "example",
                "max_tokens": 4096,
                "messages": [{"role": "user", "content": output}]
            })
        );
    }

    #[test]
    fn maps_tool_definitions_choices_and_parallel_flag() {
        let named = json!({"type": "function", "function": {"name": "another-tool"}});
        for (choice, parallel, expected_choice) in [
            (json!("auto"), json!(true), json!({"type": "auto"})),
            (json!("none"), json!(false), json!({"type": "none"})),
            (
                json!("required"),
                json!(false),
                json!({"type": "any", "disable_parallel_tool_use": true}),
            ),
            (
                named,
                Value::Null,
                json!({"type": "tool", "name": "another-tool"}),
            ),
            (
                Value::Null,
                json!(false),
                json!({"type": "auto", "disable_parallel_tool_use": true}),
            ),
        ] {
            let input_schema = json!({"type": "object", "properties": {"x": {"type": "integer"}}});
            assert_eq!(
                translate(json!({
                    "model": "anthropic/example",
                    "messages": [{"role": "user", "content": "Use tools"}],
                    "tools": [
                        {"type": "function", "function": {"name": "simple", "strict": false}},
                        {"type": "function", "function": {
                            "name": "configured", "description": "A tool", "parameters": input_schema
                        }}
                    ],
                    "tool_choice": choice,
                    "parallel_tool_calls": parallel
                })),
                json!({
                    "model": "example",
                    "max_tokens": 4096,
                    "messages": [{"role": "user", "content": [{"type": "text", "text": "Use tools"}]}],
                    "tools": [
                        {"name": "simple", "input_schema": {"type": "object"}},
                        {"name": "configured", "description": "A tool", "input_schema": input_schema}
                    ],
                    "tool_choice": expected_choice
                })
            );
        }
    }

    #[test]
    fn translates_tool_call_history_and_merges_tool_results_in_order() {
        assert_eq!(
            translate(json!({
                "model": "anthropic/example",
                "max_tokens": 30,
                "stop": "END",
                "messages": [
                    {"role": "user", "content": "Use tools"},
                    {"role": "assistant", "content": null, "refusal": null, "tool_calls": [
                        {"id": "call_one", "type": "function", "function": {
                            "name": "first", "arguments": "{\"x\":3}"
                        }},
                        {"id": "call_two", "type": "function", "function": {
                            "name": "second", "arguments": "{}"
                        }}
                    ]},
                    {"role": "tool", "tool_call_id": "call_one", "content": "First result"},
                    {"role": "tool", "tool_call_id": "call_two", "content": [
                        {"type": "text", "text": "Second "},
                        {"type": "text", "text": "result"}
                    ]},
                    {"role": "user", "content": "Summarize"}
                ]
            })),
            json!({
                "model": "example",
                "max_tokens": 30,
                "stop_sequences": ["END"],
                "messages": [
                    {"role": "user", "content": [{"type": "text", "text": "Use tools"}]},
                    {"role": "assistant", "content": [
                        {"type": "tool_use", "id": "call_one", "name": "first", "input": {"x": 3}},
                        {"type": "tool_use", "id": "call_two", "name": "second", "input": {}}
                    ]},
                    {"role": "user", "content": [
                        {"type": "tool_result", "tool_use_id": "call_one", "content": "First result"},
                        {"type": "tool_result", "tool_use_id": "call_two", "content": "Second result"},
                        {"type": "text", "text": "Summarize"}
                    ]}
                ]
            })
        );
    }

    #[test]
    fn empty_text_blocks_are_omitted() {
        let body = br#"{"model":"anthropic/m","messages":[
            {"role":"system","content":""},
            {"role":"user","content":[{"type":"text","text":""},{"type":"text","text":"hi"}]},
            {"role":"assistant","content":"","tool_calls":[{"id":"call_1","type":"function","function":{"name":"f","arguments":"{}"}}]},
            {"role":"tool","tool_call_id":"call_1","content":""}
        ]}"#;
        let request = decode(body, 16, Provider::Anthropic.capabilities()).unwrap();
        let encoded: Value = serde_json::from_slice(&encode(&request)).unwrap();
        assert!(encoded.get("system").is_none());
        assert_eq!(
            encoded["messages"],
            json!([
                {"role": "user", "content": [{"type": "text", "text": "hi"}]},
                {"role": "assistant", "content": [
                    {"type": "tool_use", "id": "call_1", "name": "f", "input": {}}
                ]},
                {"role": "user", "content": [
                    {"type": "tool_result", "tool_use_id": "call_1", "content": ""}
                ]}
            ])
        );
    }
}
