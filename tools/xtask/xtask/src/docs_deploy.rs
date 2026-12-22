// SPDX-License-Identifier: Apache-2.0
//! `xtask docs-deploy`: prepares the rustdoc output for `/api/` and uploads the built documentation
//! site to Cloudflare Pages through Wrangler (#2229).

use std::{
  env, fs, io,
  path::{Path, PathBuf},
  process::{Command, Stdio},
};

use serde::Deserialize;
use tempfile::tempdir;

const PROJECT: &str = "fraktor-docs";
const PRODUCTION_BRANCH: &str = "main";
const TOKEN: &str = "CLOUDFLARE_API_TOKEN";
const ACCOUNT: &str = "CLOUDFLARE_ACCOUNT_ID";
/// The features whose public items the API reference shows (#2229).
const API_FEATURES: &str = "fraktor-actor/tokio,fraktor-actor/tracing,fraktor-remote/tokio,fraktor-persistence/tokio,\
                            fraktor-edge/client,fraktor-edge/gateway,fraktor-actor-adaptor-embassy/embassy-time";
const USAGE: &str = "usage: docs-deploy api-docs | docs-deploy publish <site dir> <wrangler> <commit sha>";

#[derive(Debug, PartialEq, Eq)]
enum ProjectState {
  Exists,
  Missing,
}

#[derive(Deserialize)]
struct ListedProject {
  #[serde(rename = "Project Name")]
  name: String,
}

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

/// Reads the output of `wrangler pages project list --json`.
///
/// Only a well-formed list without the project means that the project is missing.
fn project_state(listing: &str) -> Result<ProjectState, String> {
  let projects: Vec<ListedProject> = serde_json::from_str(listing)
    .map_err(|err| format!("docs-deploy: cannot tell whether {PROJECT} exists, unreadable project list: {err}"))?;
  Ok(if projects.iter().any(|project| project.name == PROJECT) { ProjectState::Exists } else { ProjectState::Missing })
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

/// Builds the API reference into `target/doc` and fails on a rustdoc warning. Pull requests and the
/// deployment run this one command, so both see the same crates and features (#2233).
fn api_docs() -> Result<(), String> {
  let cargo = env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
  let status = Command::new(cargo)
    .args(["doc", "--locked", "--workspace", "--exclude", "fraktor-examples", "--exclude", "fraktor-testkit-pbt"])
    .args(["--lib", "--no-deps", "--features", API_FEATURES, "--target-dir", "target"])
    .env("RUSTDOCFLAGS", "-D warnings")
    .status()
    .map_err(|err| format!("docs-deploy: cannot start cargo doc: {err}"))?;
  if !status.success() {
    return Err(format!("docs-deploy: cargo doc failed: {status}"));
  }
  api_index(Path::new("target/doc"))
}

struct Wrangler {
  program: PathBuf,
  output:  PathBuf,
}

impl Wrangler {
  fn command(&self, args: &[&str]) -> Command {
    let mut command = Command::new(&self.program);
    command
      .args(args)
      .env("WRANGLER_OUTPUT_FILE_PATH", &self.output)
      .env("WRANGLER_SEND_METRICS", "false")
      .stdin(Stdio::null())
      .stderr(Stdio::inherit());
    command
  }

  fn run(&self, args: &[&str]) -> Result<(), String> {
    let status = self.command(args).status().map_err(|err| self.not_started(&err))?;
    if status.success() {
      Ok(())
    } else {
      Err(format!("docs-deploy: wrangler {} failed: {status}", args.join(" ")))
    }
  }

  fn list_projects(&self) -> Result<String, String> {
    let output =
      self.command(&["pages", "project", "list", "--json"]).output().map_err(|err| self.not_started(&err))?;
    if !output.status.success() {
      return Err(format!(
        "docs-deploy: cannot tell whether {PROJECT} exists, wrangler pages project list failed: {}",
        output.status
      ));
    }
    String::from_utf8(output.stdout).map_err(|err| format!("docs-deploy: unreadable project list: {err}"))
  }

  fn not_started(&self, err: &io::Error) -> String {
    format!("docs-deploy: cannot start {}: {err}", self.program.display())
  }
}

fn publish(site: &Path, program: &Path, commit: &str) -> Result<(), String> {
  require_credentials(env::var(TOKEN).ok().as_deref(), env::var(ACCOUNT).ok().as_deref())?;
  for page in ["index.html", "ja/index.html", "api/index.html"] {
    if !site.join(page).is_file() {
      return Err(format!("docs-deploy: {} has no {page}", site.display()));
    }
  }
  let scratch = tempdir().map_err(|err| format!("docs-deploy: {err}"))?;
  let wrangler = Wrangler { program: program.to_path_buf(), output: scratch.path().join("wrangler.ndjson") };
  if project_state(&wrangler.list_projects()?)? == ProjectState::Missing {
    println!("docs-deploy: creating the Pages project {PROJECT}");
    wrangler.run(&["pages", "project", "create", PROJECT, &format!("--production-branch={PRODUCTION_BRANCH}")])?;
  }
  let site = site.to_str().ok_or("docs-deploy: the site path is not UTF-8")?;
  wrangler.run(&[
    "pages",
    "deploy",
    site,
    &format!("--project-name={PROJECT}"),
    &format!("--branch={PRODUCTION_BRANCH}"),
    &format!("--commit-hash={commit}"),
    &format!("--commit-message=Deploy {commit}"),
    "--commit-dirty=false",
  ])?;
  let entries = fs::read_to_string(&wrangler.output)
    .map_err(|err| format!("docs-deploy: Wrangler wrote no deployment result: {err}"))?;
  println!("docs-deploy: published {commit} to production at {}", production_url(&entries)?);
  Ok(())
}

pub(crate) fn execute(args: &[String]) -> Result<(), String> {
  match args {
    | [mode] if mode == "api-docs" => api_docs(),
    | [mode, site, wrangler, commit] if mode == "publish" => publish(Path::new(site), Path::new(wrangler), commit),
    | _ => Err(USAGE.into()),
  }
}

#[cfg(test)]
#[path = "docs_deploy_test.rs"]
mod tests;
