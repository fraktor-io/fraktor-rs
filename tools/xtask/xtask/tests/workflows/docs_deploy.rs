// SPDX-License-Identifier: Apache-2.0
//! Runs `xtask docs-deploy publish` against a stand-in Wrangler, without credentials or a network
//! (#2229).

use std::{
  fs,
  os::unix::fs::symlink,
  path::Path,
  process::{Command, Output},
};

use tempfile::{tempdir, TempDir};

const WRANGLER: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/docs-deploy-stub/wrangler");
const COMMIT: &str = "0123456789abcdef0123456789abcdef01234567";
const PAGES: [&str; 4] = ["index.html", "ja/index.html", "api/index.html", "404.html"];
const PRODUCTION: &str = r#"{"type":"pages-deploy-detailed","environment":"production","url":"deployment-url"}"#;
const PREVIEW: &str = r#"{"type":"pages-deploy-detailed","environment":"preview","url":"deployment-url"}"#;

struct Site(TempDir);

impl Site {
  fn new() -> Self {
    let root = tempdir().unwrap();
    for page in PAGES {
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

  /// The directory in which Wrangler ran, its entries, the program with the metrics setting, and
  /// the commit that the site named at that time.
  fn context(&self) -> Vec<String> {
    let context = fs::read_to_string(self.0.path().join("calls.context")).unwrap();
    context.lines().map(str::to_string).collect()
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
fn a_site_is_deployed_with_its_commit_and_nothing_else_is_called() {
  let site = Site::new();
  let output = site.publish_with_credentials(&[]);
  assert!(output.status.success(), "{output:?}");
  assert_eq!(site.calls(), [site.deploy_call()], "the project must be neither looked up nor created");
  let marker = format!("commit={COMMIT}");
  assert_eq!(site.context().last(), Some(&marker), "the site must name its commit when the upload starts");
  assert!(!format!("{output:?}").contains("fake-token"));
}

/// The workflow passes a path in `node_modules/.bin`, which is relative and a symbolic link.
#[test]
fn wrangler_runs_in_an_empty_directory_outside_the_repository() {
  let site = Site::new();
  let root = site.0.path().canonicalize().unwrap();
  symlink(WRANGLER, root.join("wrangler")).unwrap();
  let output = Command::new(env!("CARGO_BIN_EXE_xtask"))
    .args(["docs-deploy", "publish", "site", "./wrangler", COMMIT])
    .current_dir(&root)
    .env("CLOUDFLARE_API_TOKEN", "fake-token")
    .env("CLOUDFLARE_ACCOUNT_ID", "fake-account")
    .env("FAKE_CALLS", root.join("calls"))
    .env("FAKE_DEPLOYMENT", PRODUCTION)
    .output()
    .unwrap();
  assert!(output.status.success(), "{output:?}");
  assert!(site.calls()[0].starts_with(&format!("pages deploy {}/site ", root.display())), "{:?}", site.calls());

  let context = site.context();
  let [directory, program, _] = context.as_slice() else { panic!("the working directory is not empty: {context:?}") };
  let repository = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..").canonicalize().unwrap();
  assert!(!Path::new(directory).starts_with(repository), "{directory} is in the repository");
  assert!(!Path::new(directory).starts_with(&root), "{directory} is the directory of the caller");
  assert_eq!(*program, format!("program={}/wrangler metrics=false", root.display()));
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
fn a_failed_or_preview_deployment_is_a_failure() {
  let site = Site::new();
  let error = failure(&site.publish_with_credentials(&[("FAKE_DEPLOY_STATUS", "1")]));
  assert!(error.contains("wrangler pages deploy"), "{error}");
  let error = failure(&site.publish_with_credentials(&[("FAKE_DEPLOYMENT", PREVIEW)]));
  assert!(error.contains("went to preview, not production"), "{error}");
}

#[test]
fn a_deployment_without_a_readable_result_is_a_failure() {
  for (env, message) in [
    (("FAKE_NO_RESULT", "1"), "Wrangler wrote no deployment result"),
    (("FAKE_DEPLOYMENT", "not JSON"), "unreadable Wrangler output"),
    (("FAKE_DEPLOYMENT", ""), "Wrangler reported no deployment"),
  ] {
    let site = Site::new();
    let error = failure(&site.publish_with_credentials(&[env]));
    assert!(error.contains(message), "{env:?}: {error}");
    assert_eq!(site.calls().len(), 1);
  }
}

#[test]
fn an_incomplete_site_is_not_uploaded() {
  for page in PAGES {
    let site = Site::new();
    fs::remove_file(site.0.path().join("site").join(page)).unwrap();
    let error = failure(&site.publish_with_credentials(&[]));
    assert!(error.contains(&format!("has no {page}\n")), "{error}");
    assert!(site.calls().is_empty());
  }
}
