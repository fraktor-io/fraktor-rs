// SPDX-License-Identifier: Apache-2.0
//! Conditions of `.github/workflows/docs-deploy.yml` that keep the Cloudflare credentials in the
//! step that publishes the site, and keep one deployment at a time (#2241).
//!
//! The steps of `build` are free: no credential reaches that job.

use serde_json::{json, Value};

/// Finds a `secrets` or `vars` name in any key or text below `value`, and returns where it is.
///
/// The whole name counts in every spelling, because `secrets.X`, `secrets['X']`, `toJSON(secrets)`
/// and `secrets: inherit` all pass a credential on, and GitHub ignores case.
fn credential(value: &Value, path: &str) -> Option<String> {
  let named = |text: &str| {
    text
      .split(|c: char| !(c.is_ascii_alphanumeric() || matches!(c, '_' | '-')))
      .any(|word| word.eq_ignore_ascii_case("secrets") || word.eq_ignore_ascii_case("vars"))
  };
  match value {
    | Value::String(text) => named(text).then(|| path.to_string()),
    | Value::Array(items) => {
      items.iter().enumerate().find_map(|(index, item)| credential(item, &format!("{path}[{index}]")))
    },
    | Value::Object(fields) => fields.iter().find_map(|(key, field)| {
      let path = format!("{path}.{key}");
      if named(key) {
        Some(path)
      } else {
        credential(field, &path)
      }
    }),
    | _ => None,
  }
}

pub(super) fn check(doc: &Value) -> Result<(), String> {
  let fault = |reason: &str| Err(format!("docs-deploy.yml: {reason} (#2241)"));
  let mut rest = doc.clone();
  let publish = rest["jobs"]["deploy"]["steps"].as_array_mut().and_then(Vec::pop).unwrap_or_default();
  if publish
    != json!({
      "name": "Deploy the verified site to production",
      "shell": "bash",
      "env": {
        "CLOUDFLARE_API_TOKEN": "${{ secrets.CLOUDFLARE_API_TOKEN }}",
        "CLOUDFLARE_ACCOUNT_ID": "${{ vars.CLOUDFLARE_ACCOUNT_ID }}",
        "SITE": "${{ runner.temp }}/docs-site"
      },
      "run": "tools/xtask/target/debug/xtask docs-deploy publish \"$SITE\" \
              website/deploy/node_modules/.bin/wrangler \"$GITHUB_SHA\""
    })
  {
    return fault("the last step of deploy, which receives the credentials, changed");
  }
  if let Some(path) = credential(&rest, "") {
    return fault(&format!("{path} names secrets or vars outside the last step of deploy"));
  }
  let deploy = &rest["jobs"]["deploy"];
  if rest.get("defaults").is_some() || deploy.get("defaults").is_some() {
    return fault("defaults can change the shell or the directory of the last step of deploy");
  }
  // `NODE_OPTIONS` and `BASH_ENV` load other code into the process that has the credentials.
  if rest.get("env").is_some() || deploy.get("env").is_some() {
    return fault("env outside the steps reaches the last step of deploy");
  }
  if deploy.get("container").is_some() {
    return fault("a container replaces the programs that the last step of deploy runs");
  }
  // The whole step counts, because a custom `shell` can run another command for the same `run`.
  let install = json!({
    "name": "Install the pinned Wrangler",
    "run": "npm ci --ignore-scripts --prefix website/deploy"
  });
  let runs_npm = |step: &&Value| step["run"].as_str().is_some_and(|run| run.contains("npm"));
  let installs: Vec<&Value> = deploy["steps"].as_array().into_iter().flatten().filter(runs_npm).collect();
  if installs != [&install] {
    return fault("deploy must install Wrangler only with npm ci --ignore-scripts");
  }
  if deploy["environment"] != "docs-production" {
    return fault("deploy must use the environment docs-production");
  }
  let mut others = rest["jobs"].as_object().into_iter().flatten().filter(|(name, _)| *name != "deploy");
  if let Some((name, _)) = others.find(|(_, job)| job.get("environment").is_some()) {
    return fault(&format!("{name} must not use an environment"));
  }
  if deploy["concurrency"] != json!({"group": "docs-deploy-production", "queue": "max", "cancel-in-progress": false}) {
    return fault("deploy must run one deployment at a time and keep every waiting one");
  }
  Ok(())
}

#[cfg(test)]
#[path = "docs_deploy_test.rs"]
mod tests;
