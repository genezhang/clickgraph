//! `cg schema export` / `cg schema import` — one JSON bundle holding every
//! schema registered on a running ClickGraph server, so a registry can be
//! copied to another server (or restored after a loss) with two commands.
//!
//! Drift note: the bundle contains schema TEXT only (each schema's config
//! YAML, as `config_content` on `GET /schemas/{name}`). It carries no data:
//! backing up the graph data itself stays ClickHouse's job (the tables the
//! schemas point at), exactly as with the persistent schema registry.

use std::collections::BTreeSet;

use anyhow::{anyhow, Result};
use serde::{Deserialize, Serialize};

use clickgraph::graph_catalog::config::GraphSchemaConfig;

use crate::config::CgConfig;

/// The reserved alias name: `default` in a server's schema list is the
/// config-file schema under a second name, not an independent
/// registration. Bundling it exports a copy of whichever schema the
/// source happened to default to, and importing it replaces the
/// target's default — hence excluded/refused unless `--include-default`.
pub const DEFAULT_SCHEMA_NAME: &str = "default";

/// HTTP header an RBAC-enabled server reads the caller's principal
/// from (the gateway-header convention; see `docs/configuration.md`).
pub const PRINCIPAL_HEADER: &str = "X-ClickGraph-Principal";

pub const BUNDLE_FORMAT_VERSION: u32 = 1;
/// Hard cap on schemas in one bundle — past it, export/import fail loudly
/// rather than truncating silently.
pub const MAX_SCHEMAS: usize = 1000;
/// Hard cap on a bundle's total schema bytes (sum of names + configs), and
/// on the bundle file read at import. Past it, fail loudly.
pub const MAX_BUNDLE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BundleSchema {
    pub name: String,
    pub config: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaBundle {
    pub format_version: u32,
    pub schemas: Vec<BundleSchema>,
}

/// The caps and shape rules every bundle (built or read) must satisfy.
/// Loud errors naming the broken rule — never a silent truncation.
pub fn validate_bundle(bundle: &SchemaBundle) -> Result<()> {
    if bundle.format_version != BUNDLE_FORMAT_VERSION {
        return Err(anyhow!(
            "unsupported bundle format_version {} (expected {})",
            bundle.format_version,
            BUNDLE_FORMAT_VERSION
        ));
    }
    if bundle.schemas.len() > MAX_SCHEMAS {
        return Err(anyhow!(
            "bundle holds {} schemas, over the cap of {MAX_SCHEMAS}",
            bundle.schemas.len()
        ));
    }
    let mut seen = BTreeSet::new();
    let mut total_bytes = 0usize;
    for schema in &bundle.schemas {
        if schema.name.trim().is_empty() {
            return Err(anyhow!("bundle schema with an empty name"));
        }
        if schema.config.trim().is_empty() {
            return Err(anyhow!(
                "bundle schema '{}' has an empty config",
                schema.name
            ));
        }
        if !seen.insert(schema.name.as_str()) {
            return Err(anyhow!("bundle holds schema '{}' twice", schema.name));
        }
        total_bytes += schema.name.len() + schema.config.len();
        if total_bytes > MAX_BUNDLE_BYTES {
            return Err(anyhow!(
                "bundle schema bytes exceed the {MAX_BUNDLE_BYTES}-byte cap (already {total_bytes})"
            ));
        }
    }
    Ok(())
}

/// Serialize deterministically: schemas sorted by name, pretty JSON.
pub fn serialize_bundle(bundle: &SchemaBundle) -> Result<String> {
    let mut sorted = bundle.clone();
    sorted.schemas.sort_by(|a, b| a.name.cmp(&b.name));
    let text = serde_json::to_string_pretty(&sorted)?;
    if text.len() > MAX_BUNDLE_BYTES {
        return Err(anyhow!(
            "serialized bundle is {} bytes, over the {MAX_BUNDLE_BYTES}-byte cap",
            text.len()
        ));
    }
    Ok(text)
}

/// The `default`-alias policy for import: a bundle carrying `default`
/// is refused unless the caller opted in with `--include-default`.
fn check_default_policy(bundle: &SchemaBundle, include_default: bool) -> Result<()> {
    if !include_default && bundle.schemas.iter().any(|s| s.name == DEFAULT_SCHEMA_NAME) {
        return Err(anyhow!(
            "bundle contains a '{DEFAULT_SCHEMA_NAME}' schema (the alias of a server's \
             config-file schema); refusing to import it — pass --include-default to \
             replace this server's default schema deliberately"
        ));
    }
    Ok(())
}

/// Parse + validate one schema's config text exactly as
/// `cg schema validate` does (full `GraphSchemaConfig` parse, structural
/// validation, declared-only build) but from a string and without a
/// ClickHouse connection — the dry-run check. Errors name the schema.
fn parse_schema_config(name: &str, config: &str) -> Result<()> {
    let parsed = GraphSchemaConfig::from_yaml_str(config)
        .map_err(|e| anyhow!("schema '{name}': YAML parse error: {e}"))?;
    parsed
        .validate()
        .map_err(|e| anyhow!("schema '{name}': schema validation failed: {e}"))?;
    parsed
        .to_graph_schema_declared_only()
        .map_err(|e| anyhow!("schema '{name}': schema build error: {e}"))?;
    Ok(())
}

/// Client carrying the principal header when one is configured
/// (`--principal` / `CG_PRINCIPAL` / `[server] principal`).
fn http_client(cfg: &CgConfig) -> Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder();
    if let Some(principal) = cfg.principal.as_deref() {
        let value = reqwest::header::HeaderValue::from_str(principal).map_err(|e| {
            anyhow!("invalid --principal {principal:?} for the {PRINCIPAL_HEADER} header: {e}")
        })?;
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(PRINCIPAL_HEADER, value);
        builder = builder.default_headers(headers);
    }
    builder
        .build()
        .map_err(|e| anyhow!("failed to build HTTP client: {e}"))
}

fn server_base(cfg: &CgConfig) -> Result<String> {
    let url = cfg
        .server_url
        .clone()
        .ok_or_else(|| anyhow!("No ClickGraph server URL. Use --server <url> or set CG_SERVER."))?;
    Ok(url.trim_end_matches('/').to_string())
}

fn schema_url(base: &str, name: &str) -> Result<reqwest::Url> {
    let mut url = reqwest::Url::parse(&format!("{base}/schemas"))
        .map_err(|e| anyhow!("invalid server URL '{base}': {e}"))?;
    url.path_segments_mut()
        .map_err(|_| anyhow!("server URL cannot take a path segment: {base}"))?
        .push(name);
    Ok(url)
}

/// `cg schema export <file> [--include-default]` — fetch every
/// registered schema's config from the server and write one sorted
/// bundle. The `default` alias is skipped unless `--include-default`.
/// Fails (writing nothing) while the server reports a background
/// schema restore (`schema_restore: in_progress` — the list is then
/// partial), if any schema's GET carries no `config_content` (a
/// pre-bundle server), or a cap is exceeded. Config text is asked for
/// explicitly (`?config=true`, admin-tier on an RBAC server) because
/// the default read-tier GET is config-free.
pub async fn run_export(out_path: &str, include_default: bool, cfg: &CgConfig) -> Result<()> {
    let base = server_base(cfg)?;
    let client = http_client(cfg)?;

    let list_url = format!("{base}/schemas");
    let list: serde_json::Value = client
        .get(&list_url)
        .send()
        .await
        .map_err(|e| anyhow!("GET {list_url} failed: {e}"))?
        .error_for_status()
        .map_err(|e| anyhow!("GET {list_url} failed: {e}"))?
        .json()
        .await
        .map_err(|e| anyhow!("GET {list_url}: invalid JSON: {e}"))?;
    // Boot replay (#1674): while the restore runs, the list is whatever
    // has been replayed so far — exporting now writes a partial bundle.
    if list["schema_restore"].as_str() == Some("in_progress") {
        return Err(anyhow!(
            "GET {list_url}: server reports \"schema_restore\": \"in_progress\"; \
             refusing to export a partial bundle — retry once the restore \
             completes (poll GET /ready)"
        ));
    }
    let entries = list["schemas"]
        .as_array()
        .ok_or_else(|| anyhow!("GET {list_url}: response has no 'schemas' array"))?;
    let mut names: Vec<String> = Vec::with_capacity(entries.len());
    for entry in entries {
        let name = entry["name"]
            .as_str()
            .ok_or_else(|| anyhow!("GET {list_url}: schema entry without a name"))?;
        names.push(name.to_string());
    }
    if !include_default && names.iter().any(|n| n == DEFAULT_SCHEMA_NAME) {
        println!(
            "Skipping '{DEFAULT_SCHEMA_NAME}' (alias of the config-file schema); \
             pass --include-default to bundle it."
        );
        names.retain(|n| n != DEFAULT_SCHEMA_NAME);
    }

    let mut schemas = Vec::with_capacity(names.len());
    for name in &names {
        let mut url = schema_url(&base, name)?;
        url.query_pairs_mut().append_pair("config", "true");
        let detail: serde_json::Value = client
            .get(url.clone())
            .send()
            .await
            .map_err(|e| anyhow!("GET {url} failed: {e}"))?
            .error_for_status()
            .map_err(|e| anyhow!("GET {url} failed: {e}"))?
            .json()
            .await
            .map_err(|e| anyhow!("GET {url}: invalid JSON: {e}"))?;
        let config = detail["config_content"].as_str().ok_or_else(|| {
            anyhow!(
                "GET {url}: schema '{name}' carries no 'config_content' \
                 (server predates schema bundles?); refusing to export a partial bundle"
            )
        })?;
        schemas.push(BundleSchema {
            name: name.clone(),
            config: config.to_string(),
        });
    }

    let bundle = SchemaBundle {
        format_version: BUNDLE_FORMAT_VERSION,
        schemas,
    };
    validate_bundle(&bundle)?;
    let text = serialize_bundle(&bundle)?;
    write_private(out_path, &text)
        .map_err(|e| anyhow!("failed to write bundle '{out_path}': {e}"))?;
    println!(
        "Exported {} schema(s) from {base} to {out_path}.",
        bundle.schemas.len()
    );
    Ok(())
}

/// `cg schema import <file> [--dry-run] [--include-default]` — validate
/// the bundle (shape/caps, the `default` policy, and under `--dry-run`
/// a full local parse of every schema), then POST each schema to
/// `/schemas/load` sequentially, reporting ok/fail per schema and
/// exiting non-zero if any failed — including a schema the server
/// accepted in memory but reported `persisted: false` (with persistence
/// on, that schema would not survive a restart). `--dry-run` posts
/// nothing and never calls the server.
pub async fn run_import(
    path: &str,
    dry_run: bool,
    include_default: bool,
    cfg: &CgConfig,
) -> Result<()> {
    let text = read_bundle_file(path)?;
    let bundle: SchemaBundle = serde_json::from_str(&text)
        .map_err(|e| anyhow!("bundle '{path}' is not valid bundle JSON: {e}"))?;
    validate_bundle(&bundle)?;
    check_default_policy(&bundle, include_default)?;

    if dry_run {
        let mut failures: Vec<String> = Vec::new();
        for schema in &bundle.schemas {
            match parse_schema_config(&schema.name, &schema.config) {
                Ok(()) => println!(
                    "would load '{}' ({} bytes)",
                    schema.name,
                    schema.config.len()
                ),
                Err(e) => {
                    eprintln!("FAIL '{e}'");
                    failures.push(schema.name.clone());
                }
            }
        }
        if failures.is_empty() {
            println!(
                "Dry run: {} schema(s) in '{}' are valid; nothing was loaded.",
                bundle.schemas.len(),
                path
            );
            return Ok(());
        }
        return Err(anyhow!(
            "dry run rejected {} of {} schema(s): {}",
            failures.len(),
            bundle.schemas.len(),
            failures.join(", ")
        ));
    }

    let base = server_base(cfg)?;
    let client = http_client(cfg)?;
    let load_url = format!("{base}/schemas/load");
    let mut failed: Vec<String> = Vec::new();
    for schema in &bundle.schemas {
        let body = serde_json::json!({
            "schema_name": schema.name,
            "config_content": schema.config,
        });
        match client.post(&load_url).json(&body).send().await {
            Ok(resp) if resp.status().is_success() => {
                // With persistence on the load answer carries
                // `persisted: bool`: a 2xx with `persisted: false` means
                // the schema is live in memory but was NOT stored — show
                // it and fail the import, never a bare `ok`.
                let text = resp.text().await.unwrap_or_default();
                let answer: serde_json::Value =
                    serde_json::from_str(&text).unwrap_or(serde_json::Value::Null);
                match answer["persisted"].as_bool() {
                    Some(false) => {
                        println!(
                            "FAIL '{}': server reported persisted: false \
                             (loaded in memory only, not stored)",
                            schema.name
                        );
                        failed.push(schema.name.clone());
                    }
                    Some(true) => {
                        if answer["restorable"].as_bool() == Some(false) {
                            println!("ok '{}' (persisted: true, restorable: false)", schema.name);
                        } else {
                            println!("ok '{}' (persisted: true)", schema.name);
                        }
                    }
                    None => println!("ok '{}'", schema.name),
                }
            }
            Ok(resp) => {
                let status = resp.status();
                let detail = resp.text().await.unwrap_or_default();
                println!("FAIL '{}' (HTTP {status}): {detail}", schema.name);
                failed.push(schema.name.clone());
            }
            Err(e) => {
                println!("FAIL '{}': {e}", schema.name);
                failed.push(schema.name.clone());
            }
        }
    }
    if failed.is_empty() {
        println!("Imported {} schema(s) into {base}.", bundle.schemas.len());
        Ok(())
    } else {
        Err(anyhow!(
            "import failed for {} of {} schema(s): {}",
            failed.len(),
            bundle.schemas.len(),
            failed.join(", ")
        ))
    }
}

/// Write the bundle readable by its owner only, as the audit file is: a
/// schema's `source:` can hold credentials. A file already there keeps its
/// own permissions.
fn write_private(path: &str, text: &str) -> std::io::Result<()> {
    use std::io::Write as _;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(0o600);
    }
    options.open(path)?.write_all(text.as_bytes())
}

/// Read a bundle file under the byte cap (checked on metadata before the
/// read, so an oversized file is refused without being loaded whole).
fn read_bundle_file(path: &str) -> Result<String> {
    let len = std::fs::metadata(path)
        .map_err(|e| anyhow!("cannot read bundle '{path}': {e}"))?
        .len();
    if len as usize > MAX_BUNDLE_BYTES {
        return Err(anyhow!(
            "bundle '{path}' is {len} bytes, over the {MAX_BUNDLE_BYTES}-byte cap"
        ));
    }
    std::fs::read_to_string(path).map_err(|e| anyhow!("cannot read bundle '{path}': {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema(name: &str, config: &str) -> BundleSchema {
        BundleSchema {
            name: name.to_string(),
            config: config.to_string(),
        }
    }

    fn bundle(schemas: Vec<BundleSchema>) -> SchemaBundle {
        SchemaBundle {
            format_version: BUNDLE_FORMAT_VERSION,
            schemas,
        }
    }

    #[test]
    fn valid_bundle_passes() {
        let b = bundle(vec![schema("a", "name: a\n"), schema("b", "name: b\n")]);
        assert!(validate_bundle(&b).is_ok());
    }

    #[test]
    fn wrong_version_is_loud() {
        let mut b = bundle(vec![schema("a", "x")]);
        b.format_version = 99;
        let e = validate_bundle(&b).unwrap_err().to_string();
        assert!(e.contains("format_version"), "{e}");
    }

    #[test]
    fn schema_count_cap_is_loud() {
        let many: Vec<BundleSchema> = (0..=MAX_SCHEMAS)
            .map(|i| schema(&format!("s{i}"), "x"))
            .collect();
        let e = validate_bundle(&bundle(many)).unwrap_err().to_string();
        assert!(e.contains("cap"), "{e}");
    }

    #[test]
    fn total_bytes_cap_is_loud() {
        let big = "x".repeat(MAX_BUNDLE_BYTES);
        let e = validate_bundle(&bundle(vec![schema("a", &big)]))
            .unwrap_err()
            .to_string();
        assert!(e.contains("cap"), "{e}");
    }

    #[test]
    fn empty_name_config_and_duplicate_are_loud() {
        for (b, needle) in [
            (bundle(vec![schema(" ", "x")]), "empty name"),
            (bundle(vec![schema("a", " ")]), "empty config"),
            (bundle(vec![schema("a", "x"), schema("a", "y")]), "twice"),
        ] {
            let e = validate_bundle(&b).unwrap_err().to_string();
            assert!(e.contains(needle), "{e}");
        }
    }

    const TINY_YAML: &str = "name: t\ngraph_schema:\n  nodes:\n  - label: Doc\n    database: mutation_tests\n    table: it_dummy_table\n    node_id: id\n    property_mappings:\n      id: id\n  edges: []\n";

    #[test]
    fn dry_run_parse_accepts_valid_and_rejects_garbage() {
        assert!(parse_schema_config("t", TINY_YAML).is_ok());
        let e = parse_schema_config("broken", "this is : not [ a schema")
            .unwrap_err()
            .to_string();
        assert!(e.contains("broken"), "{e}");
        // Structurally invalid (no nodes) parses as YAML but fails validate.
        let e = parse_schema_config("empty", "name: empty\ngraph_schema:\n  nodes: []\n")
            .unwrap_err()
            .to_string();
        assert!(e.contains("empty"), "{e}");
    }

    #[test]
    fn default_policy_refuses_unless_opted_in() {
        let b = bundle(vec![schema("alpha", "x"), schema("default", "y")]);
        let e = check_default_policy(&b, false).unwrap_err().to_string();
        assert!(
            e.contains("default") && e.contains("--include-default"),
            "{e}"
        );
        assert!(check_default_policy(&b, true).is_ok());
        let b = bundle(vec![schema("alpha", "x")]);
        assert!(check_default_policy(&b, false).is_ok());
    }

    #[test]
    fn serialize_sorts_by_name_and_round_trips() {
        let b = bundle(vec![
            schema("beta", "name: beta\n"),
            schema("alpha", "name: alpha\n"),
        ]);
        let text = serialize_bundle(&b).unwrap();
        let parsed: SchemaBundle = serde_json::from_str(&text).unwrap();
        let names: Vec<&str> = parsed.schemas.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(names, vec!["alpha", "beta"]);
        // Deterministic: serializing again yields the same bytes.
        assert_eq!(serialize_bundle(&parsed).unwrap(), text);
    }
}
