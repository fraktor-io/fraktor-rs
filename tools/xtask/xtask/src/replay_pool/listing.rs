// SPDX-License-Identifier: Apache-2.0
//! Builds the test binaries of a suite, asks each for its tests, and records them in the format of
//! `scripts/mbt_test_selection.py run`.
use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  path::{Path, PathBuf},
  process::{Command, Stdio},
};

use check_domain::replay_shards::SHARDS;
use serde::Serialize;
use serde_json::{json, Value};

use super::{
  plan::Plan,
  pool::{exit_code, Test},
  suites::Suite,
  Failure, JOB,
};

#[derive(Serialize)]
pub(super) struct Binary {
  package:    String,
  manifest:   String,
  target:     String,
  kinds:      Value,
  listed:     bool,
  mode:       &'static str,
  compiled:   Vec<String>,
  ignored:    Vec<String>,
  selected:   Vec<String>,
  #[serde(skip_serializing_if = "Option::is_none")]
  shard:      Option<[usize; 2]>,
  #[serde(skip_serializing_if = "Option::is_none")]
  shard_pool: Option<Vec<String>>,
  #[serde(skip)]
  executable: PathBuf,
  #[serde(skip)]
  directory:  PathBuf,
}

impl Binary {
  pub(super) fn selected_tests<'a>(&'a self, suite: &'a Suite) -> impl Iterator<Item = Test> + 'a {
    self.selected.iter().map(|name| Test {
      unit:       format!("{} {}", self.package, self.target),
      rerun:      format!("cargo test {} -- --ignored --exact {name}", suite.args.join(" ")),
      executable: self.executable.clone(),
      directory:  self.directory.clone(),
      name:       name.clone(),
    })
  }
}

/// Every test takes part in the numbering, so the shards together run each once.
pub(super) fn tests_of_shard(pool: &[String], shard: usize) -> Vec<String> {
  pool.iter().skip(shard - 1).step_by(SHARDS).cloned().collect()
}

pub(super) fn build_and_list(suite: &Suite, root: &Path, plan: &Plan) -> Result<Vec<Binary>, Failure> {
  let mut build = Command::new("cargo");
  build.arg("test").args(suite.args).args(suite.filter);
  // Cargo prints the compiler's messages itself, and only the artifacts go to our pipe.
  build.args(["--no-run", "--message-format=json-render-diagnostics"]).stderr(Stdio::inherit());
  let built = build.output().map_err(|error| format!("start cargo: {error}"))?;
  if !built.status.success() {
    let message = format!("`{}` does not build: {}", suite.command().join(" "), built.status);
    return Err(Failure { code: exit_code(built.status), message });
  }
  let text = String::from_utf8(built.stdout).map_err(|error| format!("read the output of cargo: {error}"))?;
  let mut binaries = Vec::new();
  for line in text.lines().filter(|line| line.starts_with('{')) {
    let message: Value = serde_json::from_str(line).map_err(|error| format!("read a message of cargo: {error}"))?;
    if message["reason"] == "compiler-artifact" && message["profile"]["test"] == true {
      if let Some(executable) = message["executable"].as_str() {
        binaries.push(list(suite, &message, executable, root, plan)?);
      }
    }
  }
  Ok(binaries)
}

fn list(suite: &Suite, message: &Value, executable: &str, root: &Path, plan: &Plan) -> Result<Binary, String> {
  let manifest = PathBuf::from(message["manifest_path"].as_str().ok_or("an artifact of cargo names no manifest")?);
  let directory = manifest.parent().ok_or("a manifest has no directory")?.to_owned();
  let target = message["target"]["name"].as_str().ok_or("an artifact of cargo names no target")?.to_owned();
  let names = |args: &[&str]| test_names(executable, &directory, args);
  let ignored = names(&["--ignored"])?;
  let filtered = names(suite.filter.as_slice())?;
  let selected: Vec<String> = filtered.into_iter().filter(|name| ignored.contains(name)).collect();
  let part = plan.part_of(suite);
  Ok(Binary {
    package: package_name(&manifest)?,
    manifest: relative(&manifest, root),
    target,
    kinds: message["target"]["kind"].clone(),
    listed: true,
    mode: "ignored",
    compiled: names(&[])?,
    ignored,
    shard: part.map(|_| [plan.shard.number, plan.shard.shards]),
    shard_pool: part.map(|_| selected.clone()),
    selected: match part {
      | Some(number) => tests_of_shard(&selected, number),
      | None => selected,
    },
    executable: executable.into(),
    directory,
  })
}

/// Fails for a binary without libtest, which cannot list its tests.
fn test_names(executable: &str, directory: &Path, args: &[&str]) -> Result<Vec<String>, String> {
  let output = Command::new(executable)
    .args(args)
    .args(["--list", "--format", "terse"])
    .current_dir(directory)
    .stderr(Stdio::inherit())
    .output()
    .map_err(|error| format!("start {executable}: {error}"))?;
  if !output.status.success() {
    return Err(format!("{executable} does not list its tests: {}", output.status));
  }
  let text = String::from_utf8(output.stdout).map_err(|error| format!("read the tests of {executable}: {error}"))?;
  let names: BTreeSet<String> =
    text.lines().filter_map(|line| line.strip_suffix(": test")).map(str::to_owned).collect();
  if names.is_empty() && args.is_empty() {
    return Err(format!("{executable} lists no test"));
  }
  Ok(names.into_iter().collect())
}

fn package_name(manifest: &Path) -> Result<String, String> {
  let label = manifest.display();
  let text = fs::read_to_string(manifest).map_err(|error| format!("read {label}: {error}"))?;
  let table: toml::Table = text.parse().map_err(|error| format!("parse {label}: {error}"))?;
  let name = table.get("package").and_then(|package| package.get("name")).and_then(toml::Value::as_str);
  name.map(str::to_owned).ok_or_else(|| format!("{label} names no package"))
}

fn relative(manifest: &Path, root: &Path) -> String {
  let resolved = |path: &Path| fs::canonicalize(path).unwrap_or_else(|_| path.to_owned());
  let manifest = resolved(manifest);
  manifest.strip_prefix(resolved(root)).unwrap_or(&manifest).to_string_lossy().into_owned()
}

pub(super) fn write_record(
  path: &Path,
  suite: &Suite,
  plan: &Plan,
  binaries: &[Binary],
  error: Option<&str>,
) -> Result<(), String> {
  let mut record =
    json!({ "job": JOB, "step": suite.step, "command": suite.command(), "error": error, "binaries": binaries });
  // The checks of a shard read which shard owns a crate from any list. On each live shard the
  // kernel suite has it. No suite runs on both cached shards, so there every list has it.
  if plan.is_cached() || plan.part_of(suite).is_some() {
    add_plan(&mut record, plan);
  }
  write(path, &record)
}

/// The record of a shard without a suite: its plan, and no test binary.
pub(super) fn write_plan(path: &Path, plan: &Plan) -> Result<(), String> {
  let mut record = json!({ "job": JOB, "step": "No suite", "command": [], "error": null, "binaries": [] });
  add_plan(&mut record, plan);
  write(path, &record)
}

fn add_plan(record: &mut Value, plan: &Plan) {
  record["shard"] = json!([plan.shard.number, plan.shard.shards]);
  record["unit_owners"] = json!(plan.unit_owners().collect::<BTreeMap<_, _>>());
}

fn write(path: &Path, record: &Value) -> Result<(), String> {
  if let Some(directory) = path.parent() {
    fs::create_dir_all(directory).map_err(|error| format!("create {}: {error}", directory.display()))?;
  }
  fs::write(path, record.to_string()).map_err(|error| format!("write {}: {error}", path.display()))
}
