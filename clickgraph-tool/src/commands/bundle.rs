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

use crate::config::CgConfig;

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

/// `cg schema export <file>` — fetch every registered schema's config from
/// the server and write one sorted bundle. Fails (writing nothing) if any
/// schema's GET carries no `config_content` (a pre-bundle server) or a cap
/// is exceeded.
pub async fn run_export(out_path: &str, cfg: &CgConfig) -> Result<()> {
    let base = server_base(cfg)?;
    let client = reqwest::Client::new();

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

    let mut schemas = Vec::with_capacity(names.len());
    for name in &names {
        let url = schema_url(&base, name)?;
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
    std::fs::write(out_path, text)
        .map_err(|e| anyhow!("failed to write bundle '{out_path}': {e}"))?;
    println!(
        "Exported {} schema(s) from {base} to {out_path}.",
        bundle.schemas.len()
    );
    Ok(())
}

/// `cg schema import <file> [--dry-run]` — validate the bundle, then POST
/// each schema to `/schemas/load` sequentially, reporting ok/fail per
/// schema and exiting non-zero if any failed. `--dry-run` validates and
/// lists what would load, posting nothing.
pub async fn run_import(path: &str, dry_run: bool, cfg: &CgConfig) -> Result<()> {
    let text = read_bundle_file(path)?;
    let bundle: SchemaBundle = serde_json::from_str(&text)
        .map_err(|e| anyhow!("bundle '{path}' is not valid bundle JSON: {e}"))?;
    validate_bundle(&bundle)?;

    if dry_run {
        for schema in &bundle.schemas {
            println!(
                "would load '{}' ({} bytes)",
                schema.name,
                schema.config.len()
            );
        }
        println!(
            "Dry run: {} schema(s) in '{}' are valid; nothing was loaded.",
            bundle.schemas.len(),
            path
        );
        return Ok(());
    }

    let base = server_base(cfg)?;
    let client = reqwest::Client::new();
    let load_url = format!("{base}/schemas/load");
    let mut failed: Vec<String> = Vec::new();
    for schema in &bundle.schemas {
        let body = serde_json::json!({
            "schema_name": schema.name,
            "config_content": schema.config,
        });
        match client.post(&load_url).json(&body).send().await {
            Ok(resp) if resp.status().is_success() => {
                println!("ok '{}'", schema.name);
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
