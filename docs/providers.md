# Providers

Narada ships with two built-in providers (`openai` and `anthropic`) and
supports up to 64 custom providers configured under
`[providers.custom.<name>]`.

Custom providers speak a supported dialect (`openai`, `anthropic`, `gemini`, or
`bedrock`), work with model aliases, routing rules, failover, pricing, limits,
usage metering, and `GET /v1/models`, and never store credentials in TOML.

## Built-in providers

| Provider | Dialect | Default base URL | Environment variables |
| --- | --- | --- | --- |
| `openai` | `openai` | `https://api.openai.com/v1` | `NARADA_OPENAI_API_KEY`, `NARADA_OPENAI_BASE_URL` |
| `anthropic` | `anthropic` | `https://api.anthropic.com` | `NARADA_ANTHROPIC_API_KEY`, `NARADA_ANTHROPIC_BASE_URL` |

## Provider presets

Any `[providers.custom.<name>]` table can specify `preset = "<name>"` to fill
in default `dialect`, `base_url`, and `auth` settings. Any field set explicitly
in TOML overrides the preset default, and `NARADA_PROVIDER_<NAME>_BASE_URL`
overrides the base URL from the environment.

| Preset | Dialect | Default `base_url` | Default `auth` | Notes |
| --- | --- | --- | --- | --- |
| `gemini` | `openai` | `https://generativelanguage.googleapis.com/v1beta/openai` | `bearer` | Google Gemini OpenAI-compatible API |
| `gemini_native` | `gemini` | `https://generativelanguage.googleapis.com/v1beta` | `x-goog-api-key` | Google Gemini native `generateContent` / `streamGenerateContent` |
| `bedrock` | `bedrock` | `https://bedrock-runtime.<region>.amazonaws.com` | `aws-sigv4` | Amazon Bedrock Runtime `Converse` / `ConverseStream` (default `region = "us-east-1"`) |
| `qwen` | `openai` | `https://dashscope-intl.aliyuncs.com/compatible-mode/v1` | `bearer` | Alibaba Qwen (DashScope International) |
| `qwen_cn` | `openai` | `https://dashscope.aliyuncs.com/compatible-mode/v1` | `bearer` | Alibaba Qwen (DashScope China) |
| `ollama` | `openai` | `http://127.0.0.1:11434/v1` | `none` | Local Ollama server |
| `vllm` | `openai` | `http://127.0.0.1:8000/v1` | `none` | Local vLLM OpenAI-compatible server |
| `lmstudio` | `openai` | `http://127.0.0.1:1234/v1` | `none` | Local LM Studio server |
| `llamacpp` | `openai` | `http://127.0.0.1:8080/v1` | `none` | Local `llama-server` (`llama.cpp`) |
| `groq` | `openai` | `https://api.groq.com/openai/v1` | `bearer` | Groq Cloud |
| `openrouter` | `openai` | `https://openrouter.ai/api/v1` | `bearer` | OpenRouter |
| `deepseek` | `openai` | `https://api.deepseek.com/v1` | `bearer` | DeepSeek API |
| `together` | `openai` | `https://api.together.xyz/v1` | `bearer` | Together AI |
| `fireworks` | `openai` | `https://api.fireworks.ai/inference/v1` | `bearer` | Fireworks AI |

## Credentials and environment overrides

For every custom provider `<name>` (1 to 32 lowercase characters from
`a-z`, `0-9`, and `_`, starting with a letter):

- `NARADA_PROVIDER_<NAME>_API_KEY` provides the upstream credential when
  `auth` is `bearer`, `x-api-key`, or `x-goog-api-key`. Setting it when
  `auth = "none"` is a startup error so unused secrets are not silently ignored.
- For `auth = "aws-sigv4"` (Amazon Bedrock):
  - `NARADA_PROVIDER_<NAME>_ACCESS_KEY_ID` (required)
  - `NARADA_PROVIDER_<NAME>_SECRET_ACCESS_KEY` (required)
  - `NARADA_PROVIDER_<NAME>_SESSION_TOKEN` (optional, for temporary STS credentials)
  - `NARADA_PROVIDER_<NAME>_REGION` (overrides TOML `region`; for
    `preset = "bedrock"`, also updates the default `bedrock-runtime.<region>.amazonaws.com`
    base URL unless `base_url` is set explicitly)
- `NARADA_PROVIDER_<NAME>_BASE_URL` overrides `base_url` (useful for pointing
  local providers at a different loopback port or routing through an internal
  HTTPS proxy).

Base URLs for custom providers must use `https://`, or `http://` only for
loopback hosts (`localhost`, `127.0.0.0/8`, `::1`). Credentials, query strings,
and fragments in base URLs are rejected.

## Gemini and Bedrock limitations

- **Gemini thought signatures** are not carried through Chat Completions, which
  has no field for them. Gemini models that require a signature on earlier tool
  calls reject the follow-up request with the tool's result. Use
  `preset = "gemini"` (Google's OpenAI-compatible endpoint) or a model without
  that requirement for multi-turn tool use.
- **Gemini tool schemas** are sent as `parametersJsonSchema`.
- **Bedrock images** must be base64 data URLs. Image URLs are rejected with
  `400 unsupported_feature`: Converse does not fetch them, and neither does
  Narada.
- **Bedrock credentials** are static for the life of the process; see
  [SECURITY.md](../SECURITY.md#current-limitations). A long-lived IAM key or a
  Bedrock API key (`auth = "bearer"`) avoids expiry.

## Examples

### Local Ollama + cloud failover to Qwen and Gemini

```toml
[providers.custom.ollama]
preset = "ollama"

[providers.custom.qwen]
preset = "qwen"

[providers.custom.gemini]
preset = "gemini"

[[models]]
name = "general"
strategy = "priority"

[[models.deployments]]
provider = "ollama"
model = "qwen2.5:14b"
priority = 0

[[models.deployments]]
provider = "qwen"
model = "qwen-plus"
priority = 1

[[models.deployments]]
provider = "gemini"
model = "gemini-2.5-flash"
priority = 2
```

Set the cloud credentials in the environment (Ollama uses `auth = "none"`):

```bash
export NARADA_GATEWAY_API_KEYS="replace-with-gateway-key"
export NARADA_PROVIDER_QWEN_API_KEY="replace-with-dashscope-key"
export NARADA_PROVIDER_GEMINI_API_KEY="replace-with-gemini-key"
narada serve --config narada.toml
```

### Overriding preset defaults

For example, running vLLM on a custom loopback port with Bearer auth enabled:

```toml
[providers.custom.local_vllm]
preset = "vllm"
base_url = "http://127.0.0.1:8088/v1"
auth = "bearer"
```

Then supply `NARADA_PROVIDER_LOCAL_VLLM_API_KEY`.

### Native Gemini and Amazon Bedrock failover

```toml
[providers.custom.gemini_native]
preset = "gemini_native"

[providers.custom.bedrock]
preset = "bedrock"
region = "us-east-1"

[[models]]
name = "multicloud"
strategy = "priority"

[[models.deployments]]
provider = "gemini_native"
model = "gemini-2.5-flash"
priority = 0

[[models.deployments]]
provider = "bedrock"
model = "anthropic.claude-3-5-sonnet-20241022-v2:0"
priority = 1
```

Supply credentials via environment variables:

```bash
export NARADA_GATEWAY_API_KEYS="replace-with-gateway-key"
export NARADA_PROVIDER_GEMINI_NATIVE_API_KEY="replace-with-gemini-key"
export NARADA_PROVIDER_BEDROCK_ACCESS_KEY_ID="replace-with-aws-access-key-id"
export NARADA_PROVIDER_BEDROCK_SECRET_ACCESS_KEY="replace-with-aws-secret-key"
# Optional for temporary credentials:
# export NARADA_PROVIDER_BEDROCK_SESSION_TOKEN="replace-with-session-token"
narada serve --config narada.toml
```

### Custom provider without a preset

When connecting to an internal or unlisted OpenAI- or Anthropic-compatible
endpoint, set `dialect`, `base_url`, and `auth` explicitly:

```toml
[providers.custom.internal_llm]
dialect = "openai"
base_url = "https://llm.internal.example/v1"
auth = "bearer"
headers = { "x-team" = "platform" }
```
