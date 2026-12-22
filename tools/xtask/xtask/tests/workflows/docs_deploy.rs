// SPDX-License-Identifier: Apache-2.0
//! Runs `xtask docs-deploy publish` against a stand-in Wrangler, without credentials or a network
//! (#2229).

use std::{
  fs,
  path::Path,
  process::{Command, Output},
};

use tempfile::{tempdir, TempDir};

const WRANGLER: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/docs-deploy-stub/wrangler");
const CARGO: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/docs-deploy-stub/cargo");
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

fn api_docs(root: &Path, status: &str) -> Output {
  Command::new(env!("CARGO_BIN_EXE_xtask"))
    .args(["docs-deploy", "api-docs"])
    .current_dir(root)
    .env("CARGO", CARGO)
    .env("CARGO_TARGET_DIR", root.join("elsewhere"))
    .env("RUSTDOCFLAGS", "--cap-lints warn")
    .env("FAKE_CALLS", root.join("calls"))
    .env("FAKE_DOC_STATUS", status)
    .output()
    .unwrap()
}

#[test]
fn the_api_reference_is_built_with_every_warning_as_an_error() {
  let root = tempdir().unwrap();
  let output = api_docs(root.path(), "0");
  assert!(output.status.success(), "{output:?}");
  assert_eq!(
    fs::read_to_string(root.path().join("calls")).unwrap(),
    "RUSTDOCFLAGS=-D warnings doc --locked --workspace --exclude fraktor-examples --exclude fraktor-testkit-pbt --lib \
     --no-deps --features fraktor-actor/tokio,fraktor-actor/tracing,fraktor-remote/tokio,fraktor-persistence/tokio,\
     fraktor-edge/client,fraktor-edge/gateway,fraktor-actor-adaptor-embassy/embassy-time --target-dir target\n"
  );
  assert!(fs::read_to_string(root.path().join("target/doc/index.html")).unwrap().contains("fake_crate"));
}

#[test]
fn a_failed_cargo_doc_fails_and_writes_no_crate_list() {
  let root = tempdir().unwrap();
  let error = failure(&api_docs(root.path(), "101"));
  assert!(error.contains("docs-deploy: cargo doc failed: exit status: 101"), "{error}");
  assert!(!root.path().join("target/doc/index.html").exists());
}
