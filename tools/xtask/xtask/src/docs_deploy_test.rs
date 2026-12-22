// SPDX-License-Identifier: Apache-2.0
use std::fs;

use tempfile::tempdir;

use super::{api_index, production_url, project_state, require_credentials, ProjectState};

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
fn a_project_is_missing_only_in_a_well_formed_list() {
  let project = |name: &str| format!(r#"[{{"Project Name":"other"}},{{"Project Name":"{name}","Git Provider":"No"}}]"#);
  assert_eq!(project_state(&project("fraktor-docs")), Ok(ProjectState::Exists));
  assert_eq!(project_state(&project("fraktor-docs-old")), Ok(ProjectState::Missing));
  assert_eq!(project_state("[]"), Ok(ProjectState::Missing));
  for unreadable in ["", "Authentication error", r#"{"errors":[]}"#, r#"[{"name":"other"}]"#] {
    let error = project_state(unreadable).unwrap_err();
    assert!(error.starts_with("docs-deploy: cannot tell whether fraktor-docs exists"), "{unreadable}: {error}");
  }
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
