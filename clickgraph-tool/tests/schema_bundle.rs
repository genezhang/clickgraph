//! `cg schema export` / `cg schema import` against a wiremock stand-in
//! for the ClickGraph server: request shapes, sorted bundle output,
//! per-schema failure reporting, dry-run, and loud errors (never a
//! silently truncated/skipped bundle).

use std::io::Write;

use assert_cmd::Command;
use predicates::prelude::*;
use serde_json::{json, Value};
use tempfile::NamedTempFile;
use wiremock::matchers::{body_partial_json, header, method, path, query_param};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

fn tiny_yaml(name: &str) -> String {
    format!(
        "name: {name}\n\
         graph_schema:\n\
         \x20 nodes:\n\
         \x20   - label: Doc\n\
         \x20     database: mutation_tests\n\
         \x20     table: it_dummy_table\n\
         \x20     node_id: id\n\
         \x20     property_mappings:\n\
         \x20       id: id\n\
         \x20 edges: []"
    )
}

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

/// A schema's `source:` can hold credentials: a new bundle is its owner's.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_new_bundle_is_readable_by_its_owner_only() {
    use std::os::unix::fs::PermissionsExt as _;
    let server = MockServer::start().await;
    mock_two_schemas(&server).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let out_path = dir.path().join("bundle.json");

    cg().args(["--server", &server.uri(), "schema", "export"])
        .arg(&out_path)
        .assert()
        .success();

    let mode = std::fs::metadata(&out_path).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600, "{mode:o}");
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
    let file = bundle_file(json!([{ "name": "alpha", "config": tiny_yaml("alpha") }]));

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

/// `default` is only an alias for the source server's config-file
/// schema; exporting it would silently retarget the target server's
/// unqualified queries. Export leaves it out unless asked.
async fn mock_alpha_and_default(server: &MockServer) {
    Mock::given(method("GET"))
        .and(path("/schemas"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "schemas": [
                { "name": "default", "node_count": 0, "relationship_count": 0 },
                { "name": "alpha", "node_count": 0, "relationship_count": 0 }
            ]
        })))
        .mount(server)
        .await;
    for (name, yaml) in [("alpha", ALPHA_YAML), ("default", ALPHA_YAML)] {
        Mock::given(method("GET"))
            .and(path(format!("/schemas/{name}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "schema_name": name, "config_content": yaml
            })))
            .mount(server)
            .await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn export_excludes_default_unless_include_default() {
    let server = MockServer::start().await;
    mock_alpha_and_default(&server).await;
    let dir = tempfile::tempdir().unwrap();

    let out = dir.path().join("bundle.json");
    cg().args(["--server", &server.uri(), "schema", "export"])
        .arg(&out)
        .assert()
        .success();
    let bundle: Value = serde_json::from_str(&std::fs::read_to_string(&out).unwrap()).unwrap();
    let names: Vec<&str> = bundle["schemas"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        vec!["alpha"],
        "default excluded by default: {names:?}"
    );

    let out2 = dir.path().join("bundle2.json");
    cg().args([
        "--server",
        &server.uri(),
        "schema",
        "export",
        "--include-default",
    ])
    .arg(&out2)
    .assert()
    .success();
    let bundle: Value = serde_json::from_str(&std::fs::read_to_string(&out2).unwrap()).unwrap();
    let names: Vec<&str> = bundle["schemas"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, vec!["alpha", "default"], "flag re-includes default");
}

#[tokio::test(flavor = "multi_thread")]
async fn export_aborts_while_schema_restore_in_progress() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/schemas"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "schemas": [{ "name": "alpha", "node_count": 0, "relationship_count": 0 }],
            "schema_restore": "in_progress"
        })))
        .mount(&server)
        .await;
    let dir = tempfile::tempdir().unwrap();
    let out_path = dir.path().join("bundle.json");

    cg().args(["--server", &server.uri(), "schema", "export"])
        .arg(&out_path)
        .assert()
        .failure()
        .stderr(predicate::str::contains("restore"));
    assert!(!out_path.exists(), "no partial bundle during restore");
}

#[tokio::test(flavor = "multi_thread")]
async fn export_asks_for_config_and_sends_principal() {
    let server = MockServer::start().await;
    // Both mocks REQUIRE the principal header and `?config=true`: a
    // request missing either gets no match (404) and export fails.
    Mock::given(method("GET"))
        .and(path("/schemas"))
        .and(header("x-clickgraph-principal", "alice"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "schemas": [{ "name": "alpha", "node_count": 0, "relationship_count": 0 }]
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/schemas/alpha"))
        .and(header("x-clickgraph-principal", "alice"))
        .and(query_param("config", "true"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "schema_name": "alpha", "config_content": ALPHA_YAML
        })))
        .mount(&server)
        .await;
    let dir = tempfile::tempdir().unwrap();
    let out_path = dir.path().join("bundle.json");

    cg().args([
        "--server",
        &server.uri(),
        "--principal",
        "alice",
        "schema",
        "export",
    ])
    .arg(&out_path)
    .assert()
    .success();
    assert!(out_path.exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn import_refuses_default_unless_include_default() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/schemas/load"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "message": "ok" })))
        .mount(&server)
        .await;
    let file = bundle_file(json!([
        { "name": "alpha", "config": tiny_yaml("alpha") },
        { "name": "default", "config": tiny_yaml("default") }
    ]));

    cg().args(["--server", &server.uri(), "schema", "import"])
        .arg(file.path())
        .assert()
        .failure()
        .stderr(predicate::str::contains("default"));
    let received = server.received_requests().await.unwrap_or_default();
    assert!(received.is_empty(), "refused bundle posts nothing");

    cg().args([
        "--server",
        &server.uri(),
        "schema",
        "import",
        "--include-default",
    ])
    .arg(file.path())
    .assert()
    .success();
    let received = server.received_requests().await.unwrap();
    let posts = received
        .iter()
        .filter(|r| r.method == wiremock::http::Method::POST)
        .count();
    assert_eq!(posts, 2, "flag lets default through");
}

#[tokio::test(flavor = "multi_thread")]
async fn import_dry_run_parses_each_schema_and_fails_garbage() {
    let server = MockServer::start().await;
    let file = bundle_file(json!([
        { "name": "alpha", "config": tiny_yaml("alpha") },
        { "name": "broken", "config": "this is : not [ a schema" }
    ]));

    cg().args(["--server", &server.uri(), "schema", "import", "--dry-run"])
        .arg(file.path())
        .assert()
        .failure()
        .stderr(predicate::str::contains("broken"));

    let received = server.received_requests().await.unwrap_or_default();
    assert!(received.is_empty(), "failed dry-run posts nothing");

    // The valid half alone parses clean.
    let ok_file = bundle_file(json!([{ "name": "alpha", "config": tiny_yaml("alpha") }]));
    cg().args(["--server", &server.uri(), "schema", "import", "--dry-run"])
        .arg(ok_file.path())
        .assert()
        .success();
}

#[tokio::test(flavor = "multi_thread")]
async fn import_persisted_false_is_shown_and_exits_nonzero() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/schemas/load"))
        .and(body_partial_json(json!({ "schema_name": "alpha" })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "message": "ok", "schema_name": "alpha", "persisted": false
        })))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/schemas/load"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "message": "ok", "schema_name": "beta", "persisted": true
        })))
        .mount(&server)
        .await;
    let file = bundle_file(json!([
        { "name": "alpha", "config": tiny_yaml("alpha") },
        { "name": "beta", "config": tiny_yaml("beta") }
    ]));

    cg().args(["--server", &server.uri(), "schema", "import"])
        .arg(file.path())
        .assert()
        .failure()
        .stdout(predicate::str::contains("persisted: false"));
}

#[tokio::test(flavor = "multi_thread")]
async fn import_sends_principal_from_env() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/schemas/load"))
        .and(header("x-clickgraph-principal", "alice"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "message": "ok" })))
        .mount(&server)
        .await;
    let file = bundle_file(json!([{ "name": "alpha", "config": tiny_yaml("alpha") }]));

    cg().env("CG_PRINCIPAL", "alice")
        .args(["--server", &server.uri(), "schema", "import"])
        .arg(file.path())
        .assert()
        .success();
}
