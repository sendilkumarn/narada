use std::{
    path::Path,
    time::{Duration, Instant},
};

use axum::body::to_bytes;
use serde_json::{Value, json};

use super::{testing::*, *};
use crate::{
    config::FailurePolicy,
    observability::metrics::{self, Metrics},
};

const BODY: &str = r#"{"model":"fast","messages":[{"role":"user","content":"body-sentinel"}]}"#;
const ALLOW: &str = r#"{"action":"allow"}"#;

fn principal() -> Principal {
    Principal::static_key()
}

async fn request(
    plugins: &Arc<Plugins>,
    operation: Operation,
    body: &str,
) -> Result<(Bytes, ResponseHooks), Response> {
    on_request(
        Some(plugins),
        operation,
        &principal(),
        Bytes::from(body.to_owned()),
        |model| model == "fast",
    )
    .await
}

async fn error(response: Response) -> (u16, Value) {
    let status = response.status().as_u16();
    let body = to_bytes(response.into_body(), 4096).await.unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

fn calls(metrics: &Metrics, plugin: &str, hook: &str, result: &str) -> Option<String> {
    metrics::value(
        &metrics.render(|_| 0),
        &format!(
            "narada_plugin_calls_total{{plugin=\"{plugin}\",hook=\"{hook}\",result=\"{result}\"}}"
        ),
    )
}

/// A request hook that replaces the body with its whole input document.
fn echo_input() -> String {
    let prefix = br#"{"action":"replace","body":"#;
    module(
        1,
        &[(0, prefix)],
        Some(&format!(
            r#"(local $out i32)
    (memory.copy (i32.const {start}) (local.get $ptr) (local.get $len))
    (local.set $out (i32.add (i32.const {start}) (local.get $len)))
    (i32.store8 (local.get $out) (i32.const 125))
    (i64.extend_i32_u (i32.add (local.get $len) (i32.const {extra})))"#,
            start = prefix.len(),
            extra = prefix.len() + 1,
        )),
        None,
    )
}

#[tokio::test]
async fn the_abi_passes_the_documented_input_and_reads_the_output() {
    let file = ModuleFile::new(&echo_input());
    let metrics = Metrics::default();
    let plugins = load_plugins(&[config("echo", &file.path, true, false)], &metrics);
    let (body, _) = request(&plugins, Operation::Messages, BODY).await.unwrap();
    let input: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        input,
        json!({
            "route": "messages",
            "alias": "fast",
            "model": "fast",
            "principal": {"organization": null, "team": null, "key_id": "static"},
            "body": serde_json::from_str::<Value>(BODY).unwrap(),
        })
    );
    assert_eq!(
        calls(&metrics, "echo", "request", "replace").as_deref(),
        Some("1")
    );
}

#[tokio::test]
async fn each_action_applies_in_configuration_order() {
    let replaced = r#"{"model":"other","messages":[]}"#;
    let replace = format!(r#"{{"action":"replace","body":{replaced}}}"#);
    let deny = r#"{"action":"deny","status":451,"code":"pii_found","message":"Remove PII"}"#;
    let allow = ModuleFile::new(&fixed(Some(ALLOW), Some(ALLOW)));
    let replacing = ModuleFile::new(&fixed(Some(&replace), Some(&replace)));
    let denying = ModuleFile::new(&fixed(Some(deny), Some(deny)));
    let echo = ModuleFile::new(&echo_input());
    let metrics = Metrics::default();

    // Allow keeps the body; replace swaps it for later plugins and the route.
    let plugins = load_plugins(
        &[
            config("allow", &allow.path, true, true),
            config("replace", &replacing.path, true, false),
            config("echo", &echo.path, true, false),
        ],
        &metrics,
    );
    let (body, hooks) = request(&plugins, Operation::ChatCompletions, BODY)
        .await
        .unwrap();
    let echoed: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(echoed["route"], "chat_completions");
    assert_eq!(echoed["model"], "other");
    assert_eq!(echoed["alias"], Value::Null);
    assert_eq!(
        echoed["body"],
        serde_json::from_str::<Value>(replaced).unwrap()
    );
    let response = Bytes::from_static(br#"{"id":"r"}"#);
    assert_eq!(
        hooks
            .on_response(Provider::OpenAi, 200, &response)
            .await
            .unwrap(),
        None
    );

    // Deny renders the plugin's status and message in the route's format,
    // and later plugins do not run.
    let plugins = load_plugins(
        &[
            config("first", &allow.path, true, true),
            config("deny", &denying.path, true, true),
            config("never", &replacing.path, true, true),
        ],
        &metrics,
    );
    let rejected = request(&plugins, Operation::ChatCompletions, BODY)
        .await
        .unwrap_err();
    assert_eq!(
        error(rejected).await,
        (
            451,
            json!({"error": {"code": "pii_found", "message": "Remove PII"}})
        )
    );
    let rejected = request(&plugins, Operation::Messages, BODY)
        .await
        .unwrap_err();
    assert_eq!(
        error(rejected).await,
        (
            451,
            json!({"type": "error", "error": {"type": "invalid_request_error", "message": "Remove PII"}})
        )
    );
    assert_eq!(
        calls(&metrics, "never", "request", "allow").as_deref(),
        Some("0")
    );
    assert_eq!(
        calls(&metrics, "deny", "request", "deny").as_deref(),
        Some("2")
    );

    // Response hooks: replace, then deny.
    let plugins = load_plugins(
        &[config("replace-response", &replacing.path, false, true)],
        &metrics,
    );
    let (_, hooks) = request(&plugins, Operation::Messages, BODY).await.unwrap();
    assert_eq!(
        hooks
            .on_response(Provider::Anthropic, 200, &response)
            .await
            .unwrap(),
        Some(Bytes::from(replaced))
    );
    let plugins = load_plugins(
        &[config("deny-response", &denying.path, false, true)],
        &metrics,
    );
    let (_, hooks) = request(&plugins, Operation::Messages, BODY).await.unwrap();
    let rejected = hooks
        .on_response(Provider::Anthropic, 200, &response)
        .await
        .unwrap_err();
    assert_eq!(error(rejected).await.0, 451);
    // Bodies that are not JSON objects skip response hooks.
    for skipped in [&b"text"[..], b"[1]"] {
        assert_eq!(
            hooks
                .on_response(Provider::Anthropic, 200, &Bytes::copy_from_slice(skipped))
                .await
                .unwrap(),
            None
        );
    }
}

#[tokio::test]
async fn request_hooks_refuse_bodies_that_are_not_json_objects() {
    let file = ModuleFile::new(&fixed(Some(ALLOW), None));
    let metrics = Metrics::default();
    let plugins = load_plugins(&[config("p", &file.path, true, false)], &metrics);
    for body in ["", "[]", "{broken", "\"text\""] {
        let (status, value) = error(
            request(&plugins, Operation::Messages, body)
                .await
                .unwrap_err(),
        )
        .await;
        // The route's dialect layer renders gateway errors for Messages.
        assert_eq!(
            (status, &value["error"]["code"]),
            (400, &json!("invalid_request"))
        );
        let (status, value) = error(
            request(&plugins, Operation::ChatCompletions, body)
                .await
                .unwrap_err(),
        )
        .await;
        assert_eq!(
            (status, &value["error"]["code"]),
            (400, &json!("invalid_request"))
        );
    }
    assert_eq!(
        calls(&metrics, "p", "request", "allow").as_deref(),
        Some("0")
    );
}

#[tokio::test]
async fn a_replaced_request_over_the_body_limit_is_rejected() {
    let big = format!(
        r#"{{"action":"replace","body":{{"pad":"{}"}}}}"#,
        "x".repeat(4096)
    );
    let file = ModuleFile::new(&module(
        1,
        &[(16384, big.as_bytes())],
        Some(&format!("(i64.const {})", packed(16384, big.len()))),
        None,
    ));
    let plugins = load_plugins(&[config("p", &file.path, true, false)], &Metrics::default());
    let (status, value) = error(
        request(&plugins, Operation::ChatCompletions, BODY)
            .await
            .unwrap_err(),
    )
    .await;
    assert_eq!(
        (status, &value["error"]["code"]),
        (413, &json!("request_body_too_large"))
    );
}

struct Failure {
    kind: &'static str,
    wat: String,
    fuel: u64,
    max_memory_bytes: usize,
    timeout: Duration,
}

/// A failing module per failure kind, with the limits that trigger it.
fn failures() -> Vec<Failure> {
    let hook = |body: &str| module(1, &[(0, b"not json")], Some(body), Some(body));
    let failure = |kind, wat| Failure {
        kind,
        wat,
        fuel: 10_000_000,
        max_memory_bytes: 16 * 1024 * 1024,
        timeout: Duration::from_secs(5),
    };
    vec![
        failure("trap", hook("unreachable")),
        Failure {
            fuel: 1_000,
            ..failure("fuel", hook("(loop br 0) (i64.const 0)"))
        },
        Failure {
            fuel: 10_000_000_000,
            timeout: Duration::from_millis(20),
            ..failure("timeout", hook("(loop br 0) (i64.const 0)"))
        },
        Failure {
            max_memory_bytes: 65_536,
            ..failure(
                "memory",
                hook("(drop (memory.grow (i32.const 4))) (i64.const 0)"),
            )
        },
        // The initial memory already exceeds the limit.
        Failure {
            max_memory_bytes: 65_536,
            ..failure(
                "memory",
                module(2, &[], Some("(i64.const 0)"), Some("(i64.const 0)")),
            )
        },
        failure(
            "invalid_output",
            hook(&format!("(i64.const {})", packed(0, 8))),
        ),
        failure(
            "invalid_output",
            hook(&format!("(i64.const {})", packed(0xffff_0000, 8))),
        ),
        failure("output_too_large", hook("(i64.const 0xffffffff)")),
    ]
}

fn failing_config(
    name: &str,
    path: &Path,
    failure: &Failure,
    policy: FailurePolicy,
) -> PluginConfig {
    PluginConfig {
        failure: policy,
        fuel: failure.fuel,
        max_memory_bytes: failure.max_memory_bytes,
        timeout: failure.timeout,
        ..config(name, path, true, true)
    }
}

#[tokio::test]
async fn every_failure_kind_follows_the_failure_policy() {
    for failure in failures() {
        let kind = failure.kind;
        let file = ModuleFile::new(&failure.wat);
        for policy in [FailurePolicy::Deny, FailurePolicy::Allow] {
            let metrics = Metrics::default();
            let plugins = load_plugins(
                &[failing_config("failing", &file.path, &failure, policy)],
                &metrics,
            );
            let started = Instant::now();
            let result = request(&plugins, Operation::ChatCompletions, BODY).await;
            assert!(started.elapsed() < Duration::from_secs(3), "{kind}");
            match (policy, result) {
                (FailurePolicy::Deny, Err(response)) => {
                    assert_eq!(
                        error(response).await,
                        (
                            502,
                            json!({"error": {"code": "plugin_failed", "message": "A policy plugin failed"}})
                        ),
                        "{kind}"
                    );
                    // Response hooks fail the same way.
                    let mut config = failing_config("response", &file.path, &failure, policy);
                    config.request = false;
                    let plugins = load_plugins(&[config], &metrics);
                    let (_, hooks) = request(&plugins, Operation::Messages, BODY).await.unwrap();
                    let response = hooks
                        .on_response(Provider::Anthropic, 200, &Bytes::from_static(b"{}"))
                        .await
                        .unwrap_err();
                    assert_eq!(
                        error(response).await,
                        (
                            502,
                            json!({"error": {"code": "plugin_failed", "message": "A policy plugin failed"}})
                        ),
                        "{kind}"
                    );
                    assert_eq!(
                        calls(&metrics, "failing", "request", kind).as_deref(),
                        Some("1"),
                        "{kind}"
                    );
                    assert_eq!(
                        calls(&metrics, "response", "response", kind).as_deref(),
                        Some("1"),
                        "{kind}"
                    );
                }
                (FailurePolicy::Allow, Ok((body, hooks))) => {
                    // Skipped: the body is unchanged and response hooks pass.
                    assert_eq!(body, BODY, "{kind}");
                    assert_eq!(
                        hooks
                            .on_response(Provider::OpenAi, 200, &Bytes::from_static(b"{}"))
                            .await
                            .unwrap(),
                        None
                    );
                    for hook in ["request", "response"] {
                        assert_eq!(
                            calls(&metrics, "failing", hook, kind).as_deref(),
                            Some("1"),
                            "{kind}"
                        );
                    }
                }
                (policy, _) => panic!("{kind} under {policy:?}"),
            }
        }
    }
}

#[tokio::test]
async fn calls_share_no_state() {
    let deny = r#"{"action":"deny","status":409,"code":"state","message":"State leaked"}"#;
    // Denies when a global or memory written by an earlier call survives.
    let wat = module(
        1,
        &[(0, ALLOW.as_bytes()), (1024, deny.as_bytes())],
        Some(&format!(
            r#"(if (i32.or (global.get $calls) (i32.load8_u (i32.const 3000)))
      (then (return (i64.const {deny}))))
    (global.set $calls (i32.const 1))
    (i32.store8 (i32.const 3000) (i32.const 1))
    (i64.const {allow})"#,
            deny = packed(1024, deny.len()),
            allow = packed(0, ALLOW.len()),
        )),
        None,
    );
    let wat = format!(
        "{} (global $calls (mut i32) (i32.const 0)))",
        wat.strip_suffix(')').unwrap()
    );
    let file = ModuleFile::new(&wat);
    let metrics = Metrics::default();
    let plugins = load_plugins(&[config("stateless", &file.path, true, false)], &metrics);
    for _ in 0..3 {
        request(&plugins, Operation::Messages, BODY).await.unwrap();
    }
    assert_eq!(
        calls(&metrics, "stateless", "request", "allow").as_deref(),
        Some("3")
    );
}

#[tokio::test]
async fn modules_with_imports_or_missing_exports_or_a_wrong_pin_fail_to_load() {
    let complete = fixed(Some(ALLOW), Some(ALLOW));
    let importing = complete.replacen(
        "(module",
        r#"(module (import "env" "clock" (func $clock (result i64)))"#,
        1,
    );
    let request_only = fixed(Some(ALLOW), None);
    let no_alloc = complete.replace("\"narada_alloc\"", "\"other_alloc\"");
    let no_memory = complete.replace("(export \"memory\")", "");
    let wrong_signature = r#"(module (memory (export "memory") 1)
        (func (export "narada_alloc") (param i32) (result i32) (local.get 0))
        (func (export "narada_on_request") (param i32 i32) (result i32) (i32.const 0)))"#;
    let metrics = Metrics::default();
    for (wat, response, expected) in [
        (importing.as_str(), false, "must not import anything"),
        (request_only.as_str(), true, "narada_on_response"),
        (no_alloc.as_str(), false, "narada_alloc"),
        (no_memory.as_str(), false, "memory"),
        (wrong_signature, false, "narada_on_request"),
    ] {
        let file = ModuleFile::new(wat);
        let config = config("named-plugin", &file.path, true, response);
        let error = super::load(&[config], 4096, &metrics)
            .err()
            .unwrap()
            .to_string();
        assert!(error.starts_with("plugin named-plugin "), "{error}");
        assert!(error.contains(expected), "{error}");
    }

    let garbage = ModuleFile::binary(b"\0asm-not-a-module");
    let config_for = |path: &Path| config("named-plugin", path, true, false);
    let error = super::load(&[config_for(&garbage.path)], 4096, &metrics)
        .err()
        .unwrap();
    assert!(error.to_string().contains("plugin named-plugin"), "{error}");
    let missing = config_for(Path::new("/nonexistent/narada.wasm"));
    let error = super::load(&[missing], 4096, &metrics).err().unwrap();
    assert!(error.to_string().contains("plugin named-plugin"), "{error}");
    assert!(!error.to_string().contains("/nonexistent"), "{error}");

    let file = ModuleFile::new(&complete);
    let bytes = std::fs::read(&file.path).unwrap();
    let digest = ring::digest::digest(&ring::digest::SHA256, &bytes);
    let mut pinned = config("pinned", &file.path, true, true);
    pinned.sha256 = Some(digest.as_ref().try_into().unwrap());
    super::load(std::slice::from_ref(&pinned), 4096, &metrics)
        .unwrap()
        .unwrap();
    pinned.sha256 = Some([0; 32]);
    let error = super::load(&[pinned], 4096, &metrics).err().unwrap();
    assert_eq!(
        error.to_string(),
        "plugin pinned does not match its sha256 pin"
    );
}

#[tokio::test]
async fn calls_log_the_plugin_and_failure_kind_without_bodies() {
    use tracing::instrument::WithSubscriber;

    if !crate::test_logs::is_isolated_child(
        "plugins::tests::calls_log_the_plugin_and_failure_kind_without_bodies",
    ) {
        return;
    }
    let log = crate::test_logs::LogBuffer::default();
    let trap = ModuleFile::new(&module(1, &[], Some("unreachable"), None));
    let deny = r#"{"action":"deny","status":403,"code":"denied","message":"message-sentinel"}"#;
    let denying = ModuleFile::new(&fixed(Some(deny), None));
    async {
        let mut skipped = config("trapping", &trap.path, true, false);
        skipped.failure = FailurePolicy::Allow;
        let plugins = load_plugins(
            &[skipped, config("denying", &denying.path, true, false)],
            &Metrics::default(),
        );
        request(&plugins, Operation::Messages, BODY)
            .await
            .unwrap_err();
    }
    .with_subscriber(log.subscriber())
    .await;
    let text = log.text();
    let events: Vec<Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let failure = events
        .iter()
        .find(|event| event["fields"]["message"] == "Plugin call failed")
        .unwrap();
    assert_eq!(failure["level"], "WARN");
    assert_eq!(failure["fields"]["plugin"], "trapping");
    assert_eq!(failure["fields"]["hook"], "request");
    assert_eq!(failure["fields"]["failure"], "trap");
    assert!(events.iter().any(|event| {
        event["fields"]["message"] == "Plugin denied the exchange"
            && event["fields"]["plugin"] == "denying"
            && event["fields"]["status"] == 403
    }));
    for secret in ["body-sentinel", "message-sentinel", "fast"] {
        assert!(!text.contains(secret), "{secret} in {text}");
    }
}

#[tokio::test]
async fn whole_call_deadline_covers_semaphore_wait_and_execution() {
    let looping = ModuleFile::new(&module(1, &[], Some("(loop br 0) (i64.const 0)"), None));
    let mut plugin = config("slow", &looping.path, true, false);
    plugin.fuel = 10_000_000_000;
    plugin.timeout = Duration::from_millis(400);
    let metrics = Metrics::default();
    let plugins = load_plugins(&[plugin], &metrics);

    // Hold every execution slot for 250ms, then release them while a looping
    // call is waiting. One shared 400ms deadline leaves ~150ms for execution,
    // whereas separate wait and execution budgets would run for ~650ms.
    let permits = u32::try_from(plugins.slots().available_permits()).unwrap();
    let held = Arc::clone(plugins.slots())
        .acquire_many_owned(permits)
        .await
        .unwrap();
    let releaser = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(250)).await;
        drop(held);
    });

    let started = Instant::now();
    let response = request(&plugins, Operation::ChatCompletions, BODY)
        .await
        .unwrap_err();
    let elapsed = started.elapsed();
    releaser.await.unwrap();

    assert_eq!(error(response).await.0, 502);
    assert_eq!(
        calls(&metrics, "slow", "request", "timeout").as_deref(),
        Some("1")
    );
    assert!(
        elapsed >= Duration::from_millis(300) && elapsed < Duration::from_millis(620),
        "expected shared ~400ms deadline, got {elapsed:?}"
    );
}

#[test]
fn looping_hook_is_still_interrupted_during_runtime_shutdown() {
    let looping = ModuleFile::new(&module(1, &[], Some("(loop br 0) (i64.const 0)"), None));
    let mut plugin = config("looping", &looping.path, true, false);
    plugin.fuel = 10_000_000_000;
    plugin.timeout = Duration::from_millis(50);

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let metrics = Metrics::default();
    let plugins = load_plugins(&[plugin], &metrics);
    let total_permits = plugins.slots().available_permits();

    runtime.block_on(async {
        let running = Arc::clone(&plugins);
        tokio::spawn(async move {
            let _ = request(&running, Operation::ChatCompletions, BODY).await;
        });
        let wait_until = Instant::now() + Duration::from_secs(2);
        while plugins.slots().available_permits() == total_permits {
            assert!(Instant::now() < wait_until, "hook never acquired a slot");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    });

    // Drop Plugins and shut down the Tokio runtime while the blocking Wasm
    // call is still running; the dedicated OS epoch ticker must still fire.
    drop(plugins);
    let started = Instant::now();
    drop(runtime);
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "runtime shutdown waited {:?} for looping hook",
        started.elapsed()
    );
}
