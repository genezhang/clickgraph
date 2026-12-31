//! `cg schema export` / `cg schema import` against a wiremock stand-in
//! for the ClickGraph server: request shapes, sorted bundle output,
//! per-schema failure reporting, dry-run, and loud errors (never a
//! silently truncated/skipped bundle).

use std::io::Write;

use assert_cmd::Command;
use predicates::prelude::*;
use serde_json::{json, Value};
use tempfile::NamedTempFile;
use wiremock::matchers::{body_partial_json, method, path};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

const ALPHA_YAML: &str = "name: alpha\ngraph_schema:\n  nodes: []\n";
const BETA_YAML: &str = "name: beta\ngraph_schema:\n  nodes: []\n";

fn cg() -> Command {
    Command::cargo_bin("cg").expect("cg binary")
}

fn bundle_file(schemas: Value) -> NamedTempFile {
    let mut f = NamedTempFile::new().expect("tempfile");
    let text = json!({ "format_version": 1, "schemas": schemas }).to_string();
    f.write_all(text.as_bytes()).expect("write");
    f.flush().expect("flush");
    f
}

async fn mock_two_schemas(server: &MockServer) {
    Mock::given(method("GET"))
        .and(path("/schemas"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "schemas": [
                { "name": "beta", "node_count": 0, "relationship_count": 0 },
                { "name": "alpha", "node_count": 0, "relationship_count": 0 }
            ]
        })))
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/schemas/alpha"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "schema_name": "alpha", "config_content": ALPHA_YAML
        })))
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/schemas/beta"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "schema_name": "beta", "config_content": BETA_YAML
        })))
        .mount(server)
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn export_writes_sorted_bundle() {
    let server = MockServer::start().await;
    mock_two_schemas(&server).await;
    let out = NamedTempFile::new().expect("tempfile out");
    let out_path = out.path().to_path_buf();
    // Start from a guarantee the export (re)writes the file.
    std::fs::write(&out_path, "stale").unwrap();

    cg().args(["--server", &server.uri(), "schema", "export"])
        .arg(&out_path)
        .assert()
        .success();

    let text = std::fs::read_to_string(&out_path).unwrap();
    let bundle: Value = serde_json::from_str(&text).expect("bundle is JSON");
    assert_eq!(bundle["format_version"], json!(1));
    let schemas = bundle["schemas"].as_array().expect("schemas array");
    let names: Vec<&str> = schemas
        .iter()
        .map(|s| s["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, vec!["alpha", "beta"], "sorted by name: {names:?}");
    assert_eq!(schemas[0]["config"], json!(ALPHA_YAML));
    assert_eq!(schemas[1]["config"], json!(BETA_YAML));
}

#[tokio::test(flavor = "multi_thread")]
async fn export_without_config_content_fails_loudly_and_writes_nothing() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/schemas"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "schemas": [{ "name": "alpha", "node_count": 0, "relationship_count": 0 }]
        })))
        .mount(&server)
        .await;
    // No config_content: an older server — export must refuse, not skip.
    Mock::given(method("GET"))
        .and(path("/schemas/alpha"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "schema_name": "alpha", "node_types": 0
        })))
        .mount(&server)
        .await;

    let dir = tempfile::tempdir().unwrap();
    let out_path = dir.path().join("bundle.json");
    cg().args(["--server", &server.uri(), "schema", "export"])
        .arg(&out_path)
        .assert()
        .failure()
        .stderr(predicate::str::contains("config_content"));
    assert!(!out_path.exists(), "no partial bundle left behind");
}

#[tokio::test(flavor = "multi_thread")]
async fn import_posts_each_schema() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/schemas/load"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "message": "ok" })))
        .mount(&server)
        .await;
    let file = bundle_file(json!([
        { "name": "alpha", "config": ALPHA_YAML },
        { "name": "beta", "config": BETA_YAML }
    ]));

    cg().args(["--server", &server.uri(), "schema", "import"])
        .arg(file.path())
        .assert()
        .success()
        .stdout(predicate::str::contains("alpha"))
        .stdout(predicate::str::contains("beta"));

    let received = server.received_requests().await.unwrap();
    let requests: Vec<&Request> = received
        .iter()
        .filter(|r| r.method == wiremock::http::Method::POST)
        .collect();
    assert_eq!(requests.len(), 2, "one POST per schema");
    let bodies: Vec<Value> = requests
        .iter()
        .map(|r| serde_json::from_slice(&r.body).unwrap())
        .collect();
    assert!(bodies.contains(&json!({ "schema_name": "alpha", "config_content": ALPHA_YAML })));
    assert!(bodies.contains(&json!({ "schema_name": "beta", "config_content": BETA_YAML })));
}

#[tokio::test(flavor = "multi_thread")]
async fn import_failure_reports_each_schema_and_exits_nonzero() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/schemas/load"))
        .and(body_partial_json(json!({ "schema_name": "beta" })))
        .respond_with(ResponseTemplate::new(500).set_body_json(json!({ "error": "boom" })))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/schemas/load"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "message": "ok" })))
        .mount(&server)
        .await;
    let file = bundle_file(json!([
        { "name": "alpha", "config": ALPHA_YAML },
        { "name": "beta", "config": BETA_YAML }
    ]));

    cg().args(["--server", &server.uri(), "schema", "import"])
        .arg(file.path())
        .assert()
        .failure();

    let received = server.received_requests().await.unwrap();
    let posts = received
        .iter()
        .filter(|r| r.method == wiremock::http::Method::POST)
        .count();
    assert_eq!(posts, 2, "every schema is attempted despite the failure");
}

#[tokio::test(flavor = "multi_thread")]
async fn import_dry_run_posts_nothing() {
    let server = MockServer::start().await;
    let file = bundle_file(json!([{ "name": "alpha", "config": ALPHA_YAML }]));

    cg().args(["--server", &server.uri(), "schema", "import", "--dry-run"])
        .arg(file.path())
        .assert()
        .success()
        .stdout(predicate::str::contains("alpha"));

    let received = server.received_requests().await.unwrap_or_default();
    assert!(received.is_empty(), "dry-run must not call the server");
}

#[tokio::test(flavor = "multi_thread")]
async fn import_rejects_unknown_format_version_without_posting() {
    let server = MockServer::start().await;
    let mut f = NamedTempFile::new().unwrap();
    f.write_all(
        json!({ "format_version": 99, "schemas": [{ "name": "a", "config": "x" }] })
            .to_string()
            .as_bytes(),
    )
    .unwrap();
    f.flush().unwrap();

    cg().args(["--server", &server.uri(), "schema", "import"])
        .arg(f.path())
        .assert()
        .failure()
        .stderr(predicate::str::contains("format_version"));

    let received = server.received_requests().await.unwrap_or_default();
    assert!(received.is_empty(), "rejected bundle posts nothing");
}
