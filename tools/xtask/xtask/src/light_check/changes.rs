// SPDX-License-Identifier: Apache-2.0
//! The packages a change touches, and the tests its files select in each.

use std::{
  collections::{BTreeMap, BTreeSet},
  env, fs,
  path::{Path, PathBuf},
  process::Command,
};

use serde_json::Value;
use xtask_domain::light_check::{file_role, reach, FileRole, Reach};

use crate::scope_select::committed_paths;

const ACTOR_KERNEL: &str = "fraktor-actor-kernel";
const STREAM_KERNEL: &str = "fraktor-stream-kernel";

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct Tests {
  pub(super) lib: bool,
  pub(super) bins: bool,
  pub(super) targets: BTreeSet<String>,
  /// What the `required-features` of `targets` name. Cargo refuses to run such a target without them.
  pub(super) features: BTreeSet<String>,
}

impl Tests {
  pub(super) fn is_empty(&self) -> bool {
    !self.lib && !self.bins && self.targets.is_empty()
  }
}

/// One package with changed files.
#[derive(Clone, Debug)]
pub(super) struct Package {
  pub(super) name: String,
  /// The workspace root, relative to the repository; empty for the root workspace.
  pub(super) workspace: String,
  pub(super) manifest: String,
  pub(super) tests: Tests,
}

#[derive(Debug, Default)]
pub(super) struct Changes {
  /// CI answers a pull request with this change with its documentation jobs alone.
  pub(super) docs_only: bool,
  pub(super) product: bool,
  /// A file that decides how every crate is formatted.
  pub(super) formatting: bool,
  pub(super) stream_kernel: bool,
  /// A source of `fraktor-actor-kernel`, whose unit tests run in `tools/kernel-source-tests`.
  pub(super) kernel_source: bool,
  pub(super) packages: Vec<Package>,
  /// Changed files under `tests/` that no test target owns by path.
  pub(super) unresolved: Vec<String>,
}

/// Whether CI treats the change as documentation only, as `ci.yml` asks its own selector.
pub(super) fn docs_only(root: &Path, paths: &BTreeSet<String>) -> Result<bool, String> {
  let script = "scripts/select_pr_ci_jobs.py";
  let output = Command::new("python3")
    .current_dir(root)
    .args([script, "--event", "pull_request", "--base-ref", "main", "--github-output", "", "--files"])
    .args(paths)
    .output()
    .map_err(|e| format!("{script}: {e}"))?;
  if !output.status.success() {
    return Err(format!("{script}: {}", String::from_utf8_lossy(&output.stderr).trim()));
  }
  let selection: Value = serde_json::from_slice(&output.stdout).map_err(|e| format!("{script}: {e}"))?;
  selection["docs-only"].as_bool().ok_or_else(|| format!("{script} reports no docs-only"))
}

/// Whether CI skips its fast-gates job for the commits alone or for the whole change. CI sees no
/// uncommitted or untracked file, so such a file must not hide that the commits are documentation.
pub(super) fn ci_skips_fast_gates(root: &Path, docs_only_change: bool) -> Result<bool, String> {
  if docs_only_change {
    return Ok(true);
  }
  let committed: BTreeSet<_> = committed_paths(root)?.into_iter().collect();
  Ok(!committed.is_empty() && docs_only(root, &committed)?)
}

fn metadata(root: &Path, manifest: &str) -> Result<Value, String> {
  let cargo = env::var("CARGO").unwrap_or_else(|_| "cargo".to_owned());
  let output = Command::new(cargo)
    .current_dir(root)
    .args(["metadata", "--no-deps", "--offline", "--format-version", "1", "--manifest-path", manifest])
    .output()
    .map_err(|e| format!("cargo metadata: {e}"))?;
  if !output.status.success() {
    return Err(format!("cargo metadata for {manifest}: {}", String::from_utf8_lossy(&output.stderr).trim()));
  }
  serde_json::from_slice(&output.stdout).map_err(|e| format!("cargo metadata for {manifest}: {e}"))
}

/// The manifest of the package that holds `path`: the nearest one above it, outside `tests/`,
/// whose directories hold fixtures.
fn owner(root: &Path, path: &str) -> Option<String> {
  let outside_tests = path.split_once("/tests/").map_or(path, |(package, _)| package);
  let start = if outside_tests == path { Path::new(path).parent()? } else { Path::new(outside_tests) };
  start.ancestors().filter(|dir| !dir.as_os_str().is_empty()).find_map(|dir| {
    let manifest = dir.join("Cargo.toml");
    let text = fs::read_to_string(root.join(&manifest)).ok()?;
    text.lines().any(|line| line.trim() == "[package]").then(|| manifest.to_string_lossy().into_owned())
  })
}

fn relative(root: &Path, path: &str) -> Result<String, String> {
  let path = Path::new(path).strip_prefix(root).map_err(|_| format!("{path} is outside the repository"))?;
  Ok(path.to_string_lossy().into_owned())
}

fn packages_of(meta: &Value) -> impl Iterator<Item = &Value> {
  meta["packages"].as_array().into_iter().flatten()
}

/// The targets of `package` of one of `kinds` that have tests, as `(name, source)` relative to its
/// directory. `test = false` turns the tests of a target off: those of the kernel link only through
/// `tools/kernel-source-tests`.
fn targets<'a>(package: &'a Value, dir: &Path, kinds: &[&str]) -> Vec<(&'a str, String)> {
  let targets = package["targets"].as_array().into_iter().flatten();
  targets
    .filter(|target| target["test"] != false)
    .filter(|target| {
      target["kind"].as_array().into_iter().flatten().any(|kind| kind.as_str().is_some_and(|k| kinds.contains(&k)))
    })
    .filter_map(|target| {
      let source = Path::new(target["src_path"].as_str()?).strip_prefix(dir).ok()?;
      Some((target["name"].as_str()?, source.to_string_lossy().into_owned()))
    })
    .collect()
}

fn required_features(package: &Value, test: &str) -> Vec<String> {
  let targets = package["targets"].as_array().into_iter().flatten();
  let own = targets.filter(|target| target["name"] == test && target["kind"][0] == "test");
  let features = own.flat_map(|target| target["required-features"].as_array().into_iter().flatten());
  features.filter_map(Value::as_str).map(str::to_owned).collect()
}

/// Whether a changed package is `name` or one of its workspace dependencies, at any depth.
fn depends_on_changed(meta: &Value, name: &str, changed: &BTreeSet<&str>) -> bool {
  let mut seen = BTreeSet::new();
  let mut queue = vec![name];
  while let Some(current) = queue.pop() {
    if !seen.insert(current) {
      continue;
    }
    if changed.contains(current) {
      return true;
    }
    let Some(package) = packages_of(meta).find(|package| package["name"] == current) else { continue };
    let dependencies = package["dependencies"].as_array().into_iter().flatten();
    queue.extend(dependencies.filter(|d| d["path"].is_string()).filter_map(|d| d["name"].as_str()));
  }
  false
}

/// The sources of the replays that a changed spec, fixture or registration belongs to.
fn replay_sources(root: &Path, changed: &BTreeSet<String>) -> Result<BTreeSet<String>, String> {
  let is_input = |path: &String| path.ends_with(".qnt") || path.ends_with(".json");
  if !changed.iter().any(is_input) {
    return Ok(BTreeSet::new());
  }
  let entries = fs::read_dir(root.join("mbt-replays")).map_err(|e| format!("mbt-replays: {e}"))?;
  let mut sources = BTreeSet::new();
  for entry in entries {
    let path = entry.map_err(|e| format!("mbt-replays: {e}"))?.path();
    if path.extension().is_none_or(|extension| extension != "json") {
      continue;
    }
    let text = fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
    let row: Value = serde_json::from_str(&text).map_err(|e| format!("{}: {e}", path.display()))?;
    let own = path.strip_prefix(root).is_ok_and(|own| changed.contains(own.to_string_lossy().as_ref()));
    let named = ["spec", "fixture"].iter().any(|key| row[*key].as_str().is_some_and(|path| changed.contains(path)));
    if own || named {
      sources.extend(row["source"].as_str().map(str::to_owned));
    }
  }
  Ok(sources)
}

/// Builds and settings every crate of the root workspace depends on.
fn root_input(path: &str) -> bool {
  matches!(path, "Cargo.toml" | "Cargo.lock" | "clippy.toml") || path.starts_with("rust-toolchain")
}

/// The settings, the toolchain and the workspace edition that `cargo fmt` reads. rustfmt looks for
/// its settings in every directory above a source, so they count wherever they are.
fn formatting_input(path: &str) -> bool {
  let name = path.rsplit('/').next();
  matches!(name, Some("rustfmt.toml" | ".rustfmt.toml")) || path == "Cargo.toml" || path.starts_with("rust-toolchain")
}

impl Changes {
  pub(super) fn read(root: &Path, paths: &BTreeSet<String>, docs_only: bool) -> Result<Self, String> {
    let root = &root.canonicalize().map_err(|e| format!("{}: {e}", root.display()))?;
    let mut files = paths.clone();
    files.extend(replay_sources(root, paths)?);
    let mut by_manifest: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for path in &files {
      if let Some(manifest) = owner(root, path) {
        by_manifest.entry(manifest).or_default().push(path.clone());
      }
    }
    let mut changes = Self {
      docs_only,
      product: paths.iter().any(|path| root_input(path)),
      formatting: paths.iter().any(|path| formatting_input(path)),
      ..Self::default()
    };
    let workspace = metadata(root, "Cargo.toml")?;
    for (manifest, files) in by_manifest {
      let absolute = root.join(&manifest);
      let is_it = |package: &&Value| package["manifest_path"].as_str().map(PathBuf::from).as_ref() == Some(&absolute);
      let own;
      let meta = if packages_of(&workspace).any(|package| is_it(&package)) {
        &workspace
      } else {
        own = metadata(root, &manifest)?;
        &own
      };
      let package = packages_of(meta).find(is_it).ok_or_else(|| format!("{manifest} is not in its own metadata"))?;
      let workspace_root = meta["workspace_root"].as_str().ok_or("cargo metadata names no workspace root")?;
      let dir = absolute.parent().ok_or("a manifest without a directory")?;
      changes.add(root, package, relative(root, workspace_root)?, manifest, dir, &files)?;
    }
    let names: BTreeSet<_> =
      changes.packages.iter().filter(|p| p.workspace.is_empty()).map(|p| p.name.as_str()).collect();
    let stream_kernel = changes.product || depends_on_changed(&workspace, STREAM_KERNEL, &names);
    changes.product |= !names.is_empty();
    changes.stream_kernel = stream_kernel;
    Ok(changes)
  }

  fn add(
    &mut self,
    root: &Path,
    package: &Value,
    workspace: String,
    manifest: String,
    dir: &Path,
    files: &[String],
  ) -> Result<(), String> {
    let test_targets = targets(package, dir, &["test"]);
    let tests: Vec<_> = test_targets.iter().map(|(name, source)| (*name, source.as_str())).collect();
    let lib = !targets(package, dir, &["lib", "rlib", "proc-macro", "cdylib", "staticlib"]).is_empty();
    let bins = !targets(package, dir, &["bin"]).is_empty();
    let name = package["name"].as_str().ok_or("cargo metadata names no package")?.to_owned();
    let mut selected = Tests::default();
    for file in files {
      let inside = root.join(file);
      let inside = inside.strip_prefix(dir).map_err(|_| format!("{file} is outside {manifest}"))?;
      let (role, target) = file_role(&inside.to_string_lossy(), &tests);
      self.kernel_source |= name == ACTOR_KERNEL && role == FileRole::Source;
      match reach(role, lib, bins) {
        | Reach::Target => {
          selected.features.extend(target.into_iter().flat_map(|name| required_features(package, name)));
          selected.targets.extend(target.map(str::to_owned));
        },
        | Reach::Unit { lib, bins } => {
          selected.lib |= lib;
          selected.bins |= bins;
        },
        | Reach::Unresolved => self.unresolved.push(file.clone()),
        | Reach::Nothing => {},
      }
    }
    self.packages.push(Package { name, workspace, manifest, tests: selected });
    Ok(())
  }
}

#[cfg(test)]
#[path = "changes_test.rs"]
mod tests;
