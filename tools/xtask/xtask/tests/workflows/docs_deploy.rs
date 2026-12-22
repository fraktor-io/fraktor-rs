// SPDX-License-Identifier: Apache-2.0
//! Runs `xtask docs-deploy publish` against a stand-in Wrangler, without credentials or a network
//! (#2229).

use std::{
  fs,
  path::Path,
  process::{Command, Output},
};

use serde_json::{from_str, json, Value};
use tempfile::{tempdir, TempDir};

const WRANGLER: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/docs-deploy-stub/wrangler");
const COMMIT: &str = "0123456789abcdef0123456789abcdef01234567";
const EXISTING: &str = r#"[{"Project Name":"fraktor-docs"}]"#;
const PRODUCTION: &str = r#"{"type":"pages-deploy-detailed","environment":"production","url":"deployment-url"}"#;
const PREVIEW: &str = r#"{"type":"pages-deploy-detailed","environment":"preview","url":"deployment-url"}"#;

struct Site(TempDir);

impl Site {
  fn new() -> Self {
    let root = tempdir().unwrap();
    for page in ["index.html", "ja/index.html", "api/index.html"] {
      let path = root.path().join("site").join(page);
      fs::create_dir_all(path.parent().unwrap()).unwrap();
      fs::write(path, "").unwrap();
    }
    Self(root)
  }

  fn publish(&self, env: &[(&str, &str)]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_xtask"))
      .args(["docs-deploy", "publish"])
      .arg(self.0.path().join("site"))
      .args([WRANGLER, COMMIT])
      .env_remove("CLOUDFLARE_API_TOKEN")
      .env_remove("CLOUDFLARE_ACCOUNT_ID")
      .env("FAKE_CALLS", self.0.path().join("calls"))
      .env("FAKE_LIST", EXISTING)
      .env("FAKE_DEPLOYMENT", PRODUCTION)
      .envs(env.iter().copied())
      .output()
      .unwrap()
  }

  fn publish_with_credentials(&self, env: &[(&str, &str)]) -> Output {
    self.publish(&[&[("CLOUDFLARE_API_TOKEN", "fake-token"), ("CLOUDFLARE_ACCOUNT_ID", "fake-account")], env].concat())
  }

  fn calls(&self) -> Vec<String> {
    let calls = fs::read_to_string(self.0.path().join("calls")).unwrap_or_default();
    calls.lines().map(str::to_string).collect()
  }

  fn deploy_call(&self) -> String {
    format!(
      "pages deploy {} --project-name=fraktor-docs --branch=main --commit-hash={COMMIT} --commit-message=Deploy \
       {COMMIT} --commit-dirty=false",
      self.0.path().join("site").display()
    )
  }
}

fn failure(output: &Output) -> String {
  assert_eq!(output.status.code(), Some(1), "{output:?}");
  String::from_utf8(output.stderr.clone()).unwrap()
}

#[test]
fn an_existing_project_is_deployed_without_being_created() {
  let site = Site::new();
  let output = site.publish_with_credentials(&[]);
  assert!(output.status.success(), "{output:?}");
  assert_eq!(site.calls(), ["pages project list --json".to_string(), site.deploy_call()]);
  assert!(!format!("{output:?}").contains("fake-token"));
}

#[test]
fn a_missing_project_is_created_with_main_as_production_branch_first() {
  let site = Site::new();
  let output = site.publish_with_credentials(&[("FAKE_LIST", "[]")]);
  assert!(output.status.success(), "{output:?}");
  assert_eq!(site.calls(), [
    "pages project list --json".to_string(),
    "pages project create fraktor-docs --production-branch=main".to_string(),
    site.deploy_call(),
  ]);
}

#[test]
fn a_failed_or_unreadable_lookup_neither_creates_nor_deploys() {
  for lookup in [&[("FAKE_LIST", "[]"), ("FAKE_LIST_STATUS", "1")][..], &[("FAKE_LIST", "Authentication error")][..]] {
    let site = Site::new();
    let error = failure(&site.publish_with_credentials(lookup));
    assert!(error.contains("cannot tell whether fraktor-docs exists"), "{error}");
    assert_eq!(site.calls(), ["pages project list --json"]);
  }
}

#[test]
fn a_missing_credential_fails_before_wrangler_starts() {
  let token = ("CLOUDFLARE_API_TOKEN", "fake-token");
  let account = ("CLOUDFLARE_ACCOUNT_ID", "fake-account");
  for (env, missing) in [
    (&[token][..], "missing CLOUDFLARE_ACCOUNT_ID"),
    (&[account][..], "missing CLOUDFLARE_API_TOKEN\n"),
    (&[("CLOUDFLARE_API_TOKEN", ""), account][..], "missing CLOUDFLARE_API_TOKEN\n"),
    (&[][..], "missing CLOUDFLARE_API_TOKEN and CLOUDFLARE_ACCOUNT_ID"),
  ] {
    let site = Site::new();
    let error = failure(&site.publish(env));
    assert!(error.contains(missing), "{error}");
    assert!(site.calls().is_empty());
  }
}

#[test]
fn a_failed_creation_stops_before_the_deployment() {
  let site = Site::new();
  let error = failure(&site.publish_with_credentials(&[("FAKE_LIST", "[]"), ("FAKE_CREATE_STATUS", "1")]));
  assert!(error.contains("wrangler pages project create fraktor-docs"), "{error}");
  assert_eq!(site.calls().len(), 2);
}

#[test]
fn a_failed_or_preview_deployment_is_a_failure() {
  let site = Site::new();
  let error = failure(&site.publish_with_credentials(&[("FAKE_DEPLOY_STATUS", "1")]));
  assert!(error.contains("wrangler pages deploy"), "{error}");
  let error = failure(&site.publish_with_credentials(&[("FAKE_DEPLOYMENT", PREVIEW)]));
  assert!(error.contains("went to preview, not production"), "{error}");
}

#[test]
fn an_incomplete_site_is_not_uploaded() {
  let site = Site::new();
  fs::remove_file(site.0.path().join("site/api/index.html")).unwrap();
  let error = failure(&site.publish_with_credentials(&[]));
  assert!(error.contains("has no api/index.html"), "{error}");
  assert!(site.calls().is_empty());
}

/// Why the empty `sharp` no longer stands in for the real one, whose libvips is LGPL.
fn sharp_fault(stand_in: &Value, lock: &Value) -> Option<String> {
  let packages = lock["packages"].as_object().unwrap();
  if let Some(name) = packages.keys().find(|name| name.contains("@img/")) {
    return Some(format!("the lock file contains {name}"));
  }
  let required = &packages["node_modules/miniflare"]["dependencies"]["sharp"];
  (stand_in["version"] != *required)
    .then(|| format!("no-sharp has version {}, but Miniflare requires {required}", stand_in["version"]))
}

#[test]
fn the_empty_sharp_has_the_version_that_miniflare_requires() {
  // A pull request that changes only `website/` is docs-only and does not run this test. The
  // scheduled run on `main` does (#2241).
  let deploy = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../website/deploy");
  let read = |file: &str| -> Value { from_str(&fs::read_to_string(deploy.join(file)).unwrap()).unwrap() };
  let (stand_in, lock) = (read("no-sharp/package.json"), read("package-lock.json"));
  assert_eq!(sharp_fault(&stand_in, &lock), None);

  let old = json!({"version": "0.0.1"});
  assert!(sharp_fault(&old, &lock).unwrap().starts_with("no-sharp has version \"0.0.1\", but Miniflare requires"));
  let mut real = lock.clone();
  real["packages"]["node_modules/@img/sharp-linux-x64"] = json!({});
  let error = sharp_fault(&stand_in, &real);
  assert_eq!(error.as_deref(), Some("the lock file contains node_modules/@img/sharp-linux-x64"));
}
