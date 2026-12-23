// SPDX-License-Identifier: Apache-2.0
use std::fs;

use tempfile::tempdir;

use super::{api_index, production_url, require_credentials};

#[test]
fn credentials_are_accepted_only_when_both_are_set() {
  assert_eq!(require_credentials(Some("t"), Some("a")), Ok(()));
  assert_eq!(require_credentials(None, Some("a")), Err("docs-deploy: missing CLOUDFLARE_API_TOKEN".into()));
  assert_eq!(require_credentials(Some("t"), None), Err("docs-deploy: missing CLOUDFLARE_ACCOUNT_ID".into()));
  assert_eq!(
    require_credentials(None, None),
    Err("docs-deploy: missing CLOUDFLARE_API_TOKEN and CLOUDFLARE_ACCOUNT_ID".into())
  );
}

#[test]
fn an_empty_credential_is_missing_because_actions_passes_unset_values_as_empty() {
  assert_eq!(require_credentials(Some(""), Some("a")), Err("docs-deploy: missing CLOUDFLARE_API_TOKEN".into()));
  assert_eq!(require_credentials(Some("t"), Some(" ")), Err("docs-deploy: missing CLOUDFLARE_ACCOUNT_ID".into()));
}

#[test]
fn only_a_production_deployment_is_a_success() {
  let entry = |environment: &str| {
    format!(
      "{{\"type\":\"pages-deploy\",\"url\":\"deployment-url\"}}\n{{\"type\":\"pages-deploy-detailed\",\"environment\":{environment},\"url\":\"deployment-url\"}}\n"
    )
  };
  assert_eq!(production_url(&entry("\"production\"")), Ok("deployment-url".into()));
  assert!(production_url(&entry("\"preview\"")).unwrap_err().contains("went to preview, not production"));
  assert!(production_url(&entry("null")).unwrap_err().contains("went to an unknown environment"));
  assert_eq!(production_url(""), Err("docs-deploy: Wrangler reported no deployment".into()));
  assert!(production_url("{\n").unwrap_err().starts_with("docs-deploy: unreadable Wrangler output: "));
}

#[test]
fn api_index_lists_every_crate_and_drops_the_cargo_lock() {
  let doc = tempdir().unwrap();
  for name in ["fraktor_stream", "fraktor_actor"] {
    fs::create_dir(doc.path().join(name)).unwrap();
    fs::write(doc.path().join(name).join("all.html"), "").unwrap();
  }
  fs::create_dir(doc.path().join("static.files")).unwrap();
  fs::write(doc.path().join(".lock"), "").unwrap();

  api_index(doc.path()).unwrap();
  api_index(doc.path()).unwrap();

  let page = fs::read_to_string(doc.path().join("index.html")).unwrap();
  let links: Vec<&str> = page.lines().filter(|line| line.contains("<li>")).map(str::trim).collect();
  assert_eq!(links, [
    r#"<li><a href="fraktor_actor/index.html"><code>fraktor_actor</code></a></li>"#,
    r#"<li><a href="fraktor_stream/index.html"><code>fraktor_stream</code></a></li>"#,
  ]);
  assert!(!doc.path().join(".lock").exists());
}

#[test]
fn api_index_refuses_a_directory_without_crates() {
  let doc = tempdir().unwrap();
  assert!(api_index(doc.path()).unwrap_err().ends_with("documents no crate"));
  assert!(!doc.path().join("index.html").exists());
}
