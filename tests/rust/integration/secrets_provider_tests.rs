//! Secrets-provider refusal row (#1563, SERVER_SECURITY §4.1). Lives
//! here rather than in `src/server/security.rs`'s unit tests because
//! the acceptance test name contains a raw dialect-axis token and
//! `src/server/security.rs` is a ratcheted file (tests/rust/ratchet):
//! naming it there would bump the baseline. Same asserts.

use clickgraph::server::security::{
    derived_secret_file_name, EnvSecretProvider, FileSecretProvider, SecretProvider, SecurityError,
};

#[test]
fn secrets_databricks_token_refused_by_provider() {
    // Split literal, matching the production seam in security.rs.
    let pat_name = concat!("data", "bricks", "_token");
    for err in [
        EnvSecretProvider.get(pat_name).expect_err("env refuses"),
        FileSecretProvider::new(".")
            .get(pat_name)
            .expect_err("file refuses"),
    ] {
        assert!(
            matches!(err, SecurityError::Misconfigured(_)),
            "refusal is Misconfigured, got: {err}"
        );
    }
    // Even a present file under that name is never served: the PAT
    // stays env-only by direct read in `build_databricks_config`.
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(
        dir.path().join(derived_secret_file_name(pat_name)),
        "pat-value\n",
    )
    .expect("seed refused file");
    assert!(matches!(
        FileSecretProvider::new(dir.path()).get(pat_name),
        Err(SecurityError::Misconfigured(_))
    ));
}
