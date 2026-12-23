// SPDX-License-Identifier: Apache-2.0
//! `xtask docs-deploy`: prepares the rustdoc output for `/api/` and uploads the built documentation
//! site to Cloudflare Pages through Wrangler (#2229).

use std::{
  env, fs, io,
  path::{absolute, Path},
  process::{Command, Stdio},
};

use serde::Deserialize;
use tempfile::tempdir;

const PROJECT: &str = "fraktor-docs";
const PRODUCTION_BRANCH: &str = "main";
const TOKEN: &str = "CLOUDFLARE_API_TOKEN";
const ACCOUNT: &str = "CLOUDFLARE_ACCOUNT_ID";
/// Without a top-level `404.html`, Pages answers a missing path with `/` and status 200.
const REQUIRED_PAGES: [&str; 4] = ["index.html", "ja/index.html", "api/index.html", "404.html"];
/// Names the published commit at `https://docs.fraktor.io/deployed-commit.txt` (#2241).
const COMMIT_FILE: &str = "deployed-commit.txt";
const USAGE: &str =
  "usage: docs-deploy api-index <rustdoc dir> | docs-deploy publish <site dir> <wrangler> <commit sha>";

#[derive(Deserialize)]
struct OutputEntry {
  #[serde(rename = "type")]
  kind:        String,
  environment: Option<String>,
  url:         Option<String>,
}

/// Fails unless both credentials are set, and names every missing one.
fn require_credentials(token: Option<&str>, account: Option<&str>) -> Result<(), String> {
  let missing: Vec<&str> = [(TOKEN, token), (ACCOUNT, account)]
    .into_iter()
    .filter(|(_, value)| value.is_none_or(|value| value.trim().is_empty()))
    .map(|(name, _)| name)
    .collect();
  if missing.is_empty() {
    Ok(())
  } else {
    Err(format!("docs-deploy: missing {}", missing.join(" and ")))
  }
}

/// Reads the entries that Wrangler wrote for one deployment and returns the URL of the production
/// deployment.
///
/// Wrangler also succeeds when the project has another production branch. It then publishes a
/// preview, so the environment that Cloudflare reports decides.
fn production_url(output: &str) -> Result<String, String> {
  for line in output.lines().filter(|line| !line.trim().is_empty()) {
    let entry: OutputEntry =
      serde_json::from_str(line).map_err(|err| format!("docs-deploy: unreadable Wrangler output: {err}"))?;
    if entry.kind != "pages-deploy-detailed" {
      continue;
    }
    return match entry.environment.as_deref() {
      | Some("production") => Ok(entry.url.unwrap_or_default()),
      | other => Err(format!(
        "docs-deploy: the deployment went to {}, not production; set the production branch of {PROJECT} to \
         {PRODUCTION_BRANCH}",
        other.unwrap_or("an unknown environment")
      )),
    };
  }
  Err("docs-deploy: Wrangler reported no deployment".into())
}

/// Renders the page that lists `crates`, because `cargo doc` writes none for a workspace.
fn render_index(crates: &[String]) -> String {
  let items: String =
    crates.iter().map(|name| format!("    <li><a href=\"{name}/index.html\"><code>{name}</code></a></li>\n")).collect();
  format!(
    "<!DOCTYPE html>\n<html lang=\"en\">\n<head>\n  <meta charset=\"utf-8\">\n  <meta name=\"viewport\" \
     content=\"width=device-width, initial-scale=1\">\n  <title>fraktor-rs API reference</title>\n  <style>body {{ \
     font-family: sans-serif; line-height: 1.6; margin: 2rem auto; max-width: 48rem; padding: 0 1rem; \
     }}</style>\n</head>\n<body>\n  <h1>fraktor-rs API reference</h1>\n  <p><a href=\"/\">Documentation \
     home</a></p>\n  <ul>\n{items}  </ul>\n</body>\n</html>\n"
  )
}

fn documented_crates(doc: &Path) -> io::Result<Vec<String>> {
  let mut crates = vec![];
  for entry in fs::read_dir(doc)? {
    let entry = entry?;
    if entry.path().join("all.html").is_file() {
      crates.push(entry.file_name().to_string_lossy().into_owned());
    }
  }
  crates.sort();
  Ok(crates)
}

/// Makes the output of `cargo doc` publishable: adds the crate list and removes Cargo's lock file.
fn api_index(doc: &Path) -> Result<(), String> {
  let failed = |err: io::Error| format!("docs-deploy: {}: {err}", doc.display());
  let crates = documented_crates(doc).map_err(failed)?;
  if crates.is_empty() {
    return Err(format!("docs-deploy: {} documents no crate", doc.display()));
  }
  fs::write(doc.join("index.html"), render_index(&crates)).map_err(failed)?;
  match fs::remove_file(doc.join(".lock")) {
    | Err(err) if err.kind() != io::ErrorKind::NotFound => return Err(failed(err)),
    | _ => {},
  }
  println!("docs-deploy: listed {} crates in {}", crates.len(), doc.join("index.html").display());
  Ok(())
}

/// Uploads `site` in an empty working directory outside the checkout, because Wrangler searches its
/// working directory and every parent for a configuration. Returns what Wrangler reported.
fn upload(site: &str, program: &Path, commit: &str) -> Result<String, String> {
  let failed = |err: io::Error| format!("docs-deploy: {err}");
  let scratch = tempdir().map_err(failed)?;
  let empty = scratch.path().join("empty");
  fs::create_dir(&empty).map_err(failed)?;
  let report = scratch.path().join("wrangler.ndjson");
  let status = Command::new(program)
    .args(["pages", "deploy", site])
    .args([format!("--project-name={PROJECT}"), format!("--branch={PRODUCTION_BRANCH}")])
    .args([format!("--commit-hash={commit}"), format!("--commit-message=Deploy {commit}")])
    .arg("--commit-dirty=false")
    .current_dir(&empty)
    .env("WRANGLER_OUTPUT_FILE_PATH", &report)
    .env("WRANGLER_SEND_METRICS", "false")
    .stdin(Stdio::null())
    .status()
    .map_err(|err| format!("docs-deploy: cannot start {}: {err}", program.display()))?;
  if !status.success() {
    return Err(format!("docs-deploy: wrangler pages deploy failed: {status}"));
  }
  fs::read_to_string(&report).map_err(|err| format!("docs-deploy: Wrangler wrote no deployment result: {err}"))
}

/// The Pages project must exist. Creating a missing one would lack the custom domain and still
/// report success (#2241).
fn publish(site: &Path, program: &Path, commit: &str) -> Result<(), String> {
  require_credentials(env::var(TOKEN).ok().as_deref(), env::var(ACCOUNT).ok().as_deref())?;
  for page in REQUIRED_PAGES {
    if !site.join(page).is_file() {
      return Err(format!("docs-deploy: {} has no {page}", site.display()));
    }
  }
  // Wrangler runs in another directory. `absolute` keeps the symbolic link in `node_modules/.bin`.
  let full = |path: &Path| absolute(path).map_err(|err| format!("docs-deploy: {}: {err}", path.display()));
  let (site, program) = (full(site)?, full(program)?);
  let marker = site.join(COMMIT_FILE);
  fs::write(&marker, format!("{commit}\n")).map_err(|err| format!("docs-deploy: {}: {err}", marker.display()))?;
  let site = site.to_str().ok_or("docs-deploy: the site path is not UTF-8")?;
  let url = production_url(&upload(site, &program, commit)?)?;
  println!("docs-deploy: published {commit} to production at {url}");
  Ok(())
}

pub(crate) fn execute(args: &[String]) -> Result<(), String> {
  match args {
    | [mode, doc] if mode == "api-index" => api_index(Path::new(doc)),
    | [mode, site, wrangler, commit] if mode == "publish" => publish(Path::new(site), Path::new(wrangler), commit),
    | _ => Err(USAGE.into()),
  }
}

#[cfg(test)]
#[path = "docs_deploy_test.rs"]
mod tests;
