//! Validates deployment and observability assets against Narada's real config
//! parser and exported Prometheus metric families.

use std::{collections::HashSet, fs, path::Path, process::Command};

use serde_json::Value;

fn repo_root() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
}

/// Extracts every `narada_*` metric family name referenced in `text`, stripping
/// Prometheus histogram suffixes (`_bucket`, `_sum`, `_count`).
fn referenced_metrics(text: &str) -> HashSet<String> {
    let mut metrics = HashSet::new();
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if text[i..].starts_with("narada_") {
            let start = i;
            i += "narada_".len();
            while i < bytes.len()
                && (bytes[i].is_ascii_lowercase() || bytes[i].is_ascii_digit() || bytes[i] == b'_')
            {
                i += 1;
            }
            let raw = &text[start..i];
            let family = raw
                .strip_suffix("_bucket")
                .or_else(|| raw.strip_suffix("_sum"))
                .or_else(|| raw.strip_suffix("_count"))
                .unwrap_or(raw);
            metrics.insert(family.to_owned());
        } else {
            i += 1;
        }
    }
    metrics
}

fn known_exported_metrics() -> HashSet<String> {
    // Read metric family declarations directly from metrics.rs so alerts and
    // dashboards cannot drift from exported metric names.
    let src =
        fs::read_to_string(repo_root().join("crates/narada/src/observability/metrics.rs")).unwrap();
    let mut known = HashSet::new();
    for line in src.lines() {
        let trimmed = line.trim().trim_matches(|c| c == '"' || c == ',');
        if trimmed.starts_with("narada_")
            && trimmed
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        {
            known.insert(trimmed.to_owned());
        }
    }
    known
}

#[test]
fn observability_alerts_and_dashboard_reference_only_exported_metrics() {
    let known = known_exported_metrics();
    assert!(!known.is_empty());

    let alerts = fs::read_to_string(repo_root().join("deploy/observability/alerts.yaml")).unwrap();
    let alert_metrics = referenced_metrics(&alerts);
    assert!(!alert_metrics.is_empty());
    for metric in &alert_metrics {
        assert!(
            known.contains(metric),
            "alerts.yaml references unknown metric {metric}"
        );
    }

    let dashboard_text =
        fs::read_to_string(repo_root().join("deploy/observability/grafana-dashboard.json"))
            .unwrap();
    let dashboard: Value = serde_json::from_str(&dashboard_text).expect("valid Grafana JSON");
    assert!(
        dashboard["panels"]
            .as_array()
            .is_some_and(|panels| !panels.is_empty())
    );
    let dashboard_metrics = referenced_metrics(&dashboard_text);
    assert!(!dashboard_metrics.is_empty());
    for metric in &dashboard_metrics {
        assert!(
            known.contains(metric),
            "grafana-dashboard.json references unknown metric {metric}"
        );
    }
}

#[test]
fn kubernetes_configmap_toml_is_accepted_by_narada() {
    let configmap =
        fs::read_to_string(repo_root().join("deploy/kubernetes/configmap.yaml")).unwrap();
    let (_, embedded) = configmap
        .split_once("narada.toml: |\n")
        .expect("embedded narada.toml in configmap.yaml");
    let toml: String = embedded
        .lines()
        .map(|line| line.strip_prefix("    ").unwrap_or(line))
        .collect::<Vec<_>>()
        .join("\n");

    let dir = std::env::temp_dir().join(format!("narada-k8s-cfg-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&dir).unwrap();
    let cfg_path = dir.join("narada.toml");
    fs::write(&cfg_path, toml).unwrap();

    // Validate the embedded Kubernetes config with a placeholder postgres URL
    // and admin key using `narada --version`? No: `narada serve` validates full
    // config before binding; pass an invalid bind port? Better: `narada db import`
    // parses and validates the entire config file cleanly offline! Wait:
    // `narada db import` requires a catalog, so it fails with a catalog error
    // ONLY AFTER config parsing & validation succeed.
    let output = Command::new(env!("CARGO_BIN_EXE_narada"))
        .args(["db", "import", "--config"])
        .arg(&cfg_path)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env(
            "NARADA_STORAGE_POSTGRES_URL",
            "postgres://narada:placeholder@127.0.0.1:5432/narada",
        )
        .env(
            "NARADA_ADMIN_KEYS",
            "ops:0000000000000000000000000000000000000000000000000000000000000001",
        )
        .output()
        .unwrap();
    let _ = fs::remove_dir_all(&dir);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("has no organizations, models, or pricing to import"),
        "Kubernetes configmap TOML failed validation: {stderr}"
    );
}

#[test]
fn openapi_spec_documents_every_admin_route() {
    let admin_src = fs::read_to_string(repo_root().join("crates/narada/src/admin/mod.rs")).unwrap();
    let openapi = fs::read_to_string(repo_root().join("docs/openapi.yaml")).unwrap();

    assert!(openapi.starts_with("openapi: 3.1.0\n"));

    let mut routes = HashSet::new();
    for line in admin_src.lines() {
        let trimmed = line.trim();
        for needle in ["\"/admin/v1/", "\"/metrics\""] {
            if let Some(start) = trimmed.find(needle) {
                let rest = &trimmed[start + 1..];
                if let Some(end) = rest.find('"') {
                    routes.insert(rest[..end].to_owned());
                }
            }
        }
    }
    assert!(!routes.is_empty(), "expected admin routes in admin/mod.rs");
    for route in &routes {
        let expected_key = format!("  {route}:");
        assert!(
            openapi.lines().any(|line| line == expected_key),
            "docs/openapi.yaml is missing admin route {route}"
        );
    }
}

#[test]
fn helm_chart_assets_and_default_config_are_valid() {
    let chart_dir = repo_root().join("deploy/helm/narada");
    let chart_yaml = fs::read_to_string(chart_dir.join("Chart.yaml")).unwrap();
    assert!(chart_yaml.contains("apiVersion: v2"));
    assert!(chart_yaml.contains("name: narada"));

    for template in [
        "_helpers.tpl",
        "configmap.yaml",
        "deployment.yaml",
        "service.yaml",
        "pdb.yaml",
        "hpa.yaml",
        "ingress.yaml",
        "serviceaccount.yaml",
        "servicemonitor.yaml",
        "NOTES.txt",
    ] {
        let text = fs::read_to_string(chart_dir.join("templates").join(template))
            .unwrap_or_else(|e| panic!("missing Helm template {template}: {e}"));
        let opens = text.matches("{{").count();
        let closes = text.matches("}}").count();
        assert_eq!(
            opens, closes,
            "unbalanced template delimiters in {template}: {opens} opens vs {closes} closes"
        );
    }

    // Extract the embedded default `config: |` TOML from values.yaml and verify
    // Narada's real config parser accepts it cleanly.
    let values = fs::read_to_string(chart_dir.join("values.yaml")).unwrap();
    let (_, embedded) = values
        .split_once("config: |\n")
        .expect("embedded config in values.yaml");
    let toml: String = embedded
        .lines()
        .map(|line| line.strip_prefix("  ").unwrap_or(line))
        .collect::<Vec<_>>()
        .join("\n");

    let dir = std::env::temp_dir().join(format!("narada-helm-cfg-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&dir).unwrap();
    let cfg_path = dir.join("narada.toml");
    fs::write(&cfg_path, toml).unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_narada"))
        .args(["db", "import", "--config"])
        .arg(&cfg_path)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env(
            "NARADA_STORAGE_POSTGRES_URL",
            "postgres://narada:placeholder@127.0.0.1:5432/narada",
        )
        .env(
            "NARADA_ADMIN_KEYS",
            "ops:0000000000000000000000000000000000000000000000000000000000000001",
        )
        .output()
        .unwrap();
    let _ = fs::remove_dir_all(&dir);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("has no organizations, models, or pricing to import"),
        "Helm values.yaml TOML failed validation: {stderr}"
    );
}
