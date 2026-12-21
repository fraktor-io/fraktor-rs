// SPDX-License-Identifier: Apache-2.0
//! `xtask per-crate-check`: checks each workspace library crate in isolation (`cargo check --locked
//! -p <crate> --lib`) so missing dependency features cannot hide behind workspace feature
//! unification (#1286).

use std::{
  collections::{BTreeMap, BTreeSet, VecDeque},
  env,
  path::{Path, PathBuf},
  process::Command,
};

use serde::Deserialize;

const ROOT_MANIFEST: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../../Cargo.toml");
const LIB_KINDS: &[&str] = &["lib", "rlib", "dylib", "cdylib", "staticlib", "proc-macro"];
const USAGE: &str =
  "usage: per-crate-check [--manifest-path <Cargo.toml>] [-p|--package <crate>]... [--changed-from <git-ref>] [--list]";

#[derive(Debug, PartialEq, Eq)]
struct Options {
  manifest_path: PathBuf,
  packages:      Vec<String>,
  changed_from:  Option<String>,
  list_only:     bool,
}

#[derive(Debug, Deserialize)]
struct Metadata {
  workspace_root:    PathBuf,
  workspace_members: Vec<String>,
  packages:          Vec<PackageMetadata>,
}

#[derive(Debug, Deserialize)]
struct PackageMetadata {
  id:            String,
  name:          String,
  manifest_path: PathBuf,
  targets:       Vec<TargetMetadata>,
  dependencies:  Vec<DependencyMetadata>,
}

#[derive(Debug, Deserialize)]
struct TargetMetadata {
  kind: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct DependencyMetadata {
  name: String,
  kind: Option<String>,
}

fn parse_args(args: &[String]) -> Result<Options, String> {
  let mut options = Options {
    manifest_path: PathBuf::from(ROOT_MANIFEST),
    packages:      vec![],
    changed_from:  None,
    list_only:     false,
  };
  let mut i = 0;
  while i < args.len() {
    match args[i].as_str() {
      | "--manifest-path" => {
        i += 1;
        let path = args.get(i).ok_or_else(|| format!("per-crate-check: missing value for --manifest-path\n{USAGE}"))?;
        options.manifest_path = PathBuf::from(path);
      },
      | "-p" | "--package" => {
        i += 1;
        let pkg = args.get(i).ok_or_else(|| format!("per-crate-check: missing value for --package\n{USAGE}"))?;
        options.packages.push(pkg.clone());
      },
      | "--changed-from" => {
        i += 1;
        let base = args.get(i).ok_or_else(|| format!("per-crate-check: missing value for --changed-from\n{USAGE}"))?;
        options.changed_from = Some(base.clone());
      },
      | "--list" | "--plan" => options.list_only = true,
      | other => return Err(format!("per-crate-check: unknown argument `{other}`\n{USAGE}")),
    }
    i += 1;
  }
  Ok(options)
}

fn has_library_target(package: &PackageMetadata) -> bool {
  package.targets.iter().any(|target| target.kind.iter().any(|kind| LIB_KINDS.contains(&kind.as_str())))
}

fn workspace_library_crates(metadata: &Metadata) -> Result<Vec<&PackageMetadata>, String> {
  let member_ids: BTreeSet<&str> = metadata.workspace_members.iter().map(String::as_str).collect();
  let mut libs: Vec<&PackageMetadata> =
    metadata.packages.iter().filter(|pkg| member_ids.contains(pkg.id.as_str()) && has_library_target(pkg)).collect();
  libs.sort_by(|a, b| a.name.cmp(&b.name));
  if libs.is_empty() {
    return Err("per-crate-check: workspace has no library crates".into());
  }
  Ok(libs)
}

fn relative_package_dir(workspace_root: &Path, manifest_path: &Path) -> Option<PathBuf> {
  let dir = manifest_path.parent()?;
  dir.strip_prefix(workspace_root).ok().map(Path::to_path_buf)
}

fn is_toolchain_or_cargo_config(path: &str) -> bool {
  matches!(path, "rust-toolchain.toml" | "rust-toolchain") || path.starts_with(".cargo/")
}

fn is_workspace_wide_input(path: &str) -> bool {
  matches!(path, "Cargo.toml" | "Cargo.lock") || is_toolchain_or_cargo_config(path)
}

fn normalize_repo_path(repo_rel_path: &str, workspace_prefix: &str) -> Option<String> {
  if workspace_prefix.is_empty() {
    return Some(repo_rel_path.to_string());
  }
  let prefix =
    if workspace_prefix.ends_with('/') { workspace_prefix.to_string() } else { format!("{workspace_prefix}/") };
  if let Some(rel) = repo_rel_path.strip_prefix(&prefix) {
    return Some(rel.to_string());
  }
  let trimmed = prefix.trim_end_matches('/');
  let mut ancestors = vec![""];
  for (idx, ch) in trimmed.char_indices() {
    if ch == '/' {
      ancestors.push(&prefix[..=idx]);
    }
  }
  for ancestor in ancestors {
    if let Some(rel) = repo_rel_path.strip_prefix(ancestor) {
      if is_toolchain_or_cargo_config(rel) {
        return Some(rel.to_string());
      }
    }
  }
  None
}

fn select_changed_and_dependents(metadata: &Metadata, changed_paths: &[String]) -> Result<Vec<String>, String> {
  let libs = workspace_library_crates(metadata)?;
  let lib_names: BTreeSet<&str> = libs.iter().map(|pkg| pkg.name.as_str()).collect();
  if changed_paths.iter().any(|path| is_workspace_wide_input(path)) {
    return Ok(libs.into_iter().map(|pkg| pkg.name.clone()).collect());
  }

  let member_ids: BTreeSet<&str> = metadata.workspace_members.iter().map(String::as_str).collect();
  let members: Vec<&PackageMetadata> =
    metadata.packages.iter().filter(|pkg| member_ids.contains(pkg.id.as_str())).collect();

  let mut reverse_deps: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
  for pkg in &members {
    for dep in &pkg.dependencies {
      if matches!(dep.kind.as_deref(), None | Some("build")) {
        reverse_deps.entry(dep.name.as_str()).or_default().push(pkg.name.as_str());
      }
    }
  }

  let mut queue = VecDeque::new();
  let mut visited = BTreeSet::new();
  for pkg in &members {
    let Some(rel_dir) = relative_package_dir(&metadata.workspace_root, &pkg.manifest_path) else {
      continue;
    };
    let touched = changed_paths.iter().any(|changed| {
      let path = Path::new(changed);
      rel_dir.as_os_str().is_empty() || path.starts_with(&rel_dir)
    });
    if touched && visited.insert(pkg.name.as_str()) {
      queue.push_back(pkg.name.as_str());
    }
  }

  while let Some(current) = queue.pop_front() {
    if let Some(dependents) = reverse_deps.get(current) {
      for &dep in dependents {
        if visited.insert(dep) {
          queue.push_back(dep);
        }
      }
    }
  }

  let mut selected: Vec<String> =
    visited.into_iter().filter(|name| lib_names.contains(name)).map(str::to_string).collect();
  selected.sort();
  Ok(selected)
}

fn resolve_targets(
  metadata: &Metadata,
  options: &Options,
  changed_paths: Option<&[String]>,
) -> Result<Vec<String>, String> {
  let libs = workspace_library_crates(metadata)?;
  let lib_names: BTreeSet<&str> = libs.iter().map(|pkg| pkg.name.as_str()).collect();
  if !options.packages.is_empty() {
    let mut selected = BTreeSet::new();
    for pkg in &options.packages {
      if !lib_names.contains(pkg.as_str()) {
        return Err(format!("per-crate-check: `{pkg}` is not a workspace library crate"));
      }
      selected.insert(pkg.clone());
    }
    return Ok(selected.into_iter().collect());
  }
  if let Some(paths) = changed_paths {
    return select_changed_and_dependents(metadata, paths);
  }
  Ok(libs.into_iter().map(|pkg| pkg.name.clone()).collect())
}

fn extract_error_lines(stderr: &str) -> Vec<String> {
  let specific: Vec<String> =
    stderr.lines().map(str::trim).filter(|line| line.starts_with("error[")).map(str::to_string).collect();
  if !specific.is_empty() {
    return specific;
  }
  let generic: Vec<String> =
    stderr.lines().map(str::trim).filter(|line| line.starts_with("error:")).map(str::to_string).collect();
  if !generic.is_empty() {
    return generic;
  }
  stderr
    .lines()
    .map(str::trim)
    .find(|line| !line.is_empty())
    .map(|line| vec![line.to_string()])
    .unwrap_or_else(|| vec!["cargo check exited with non-zero status".into()])
}

fn cargo() -> Command {
  Command::new(env::var("CARGO").unwrap_or_else(|_| "cargo".into()))
}

fn load_metadata(manifest_path: &Path) -> Result<Metadata, String> {
  let output = cargo()
    .args(["metadata", "--format-version", "1", "--no-deps", "--locked", "--manifest-path"])
    .arg(manifest_path)
    .output()
    .map_err(|err| format!("per-crate-check: cannot run cargo metadata: {err}"))?;
  if !output.status.success() {
    return Err(format!("per-crate-check: cargo metadata failed: {}", String::from_utf8_lossy(&output.stderr)));
  }
  serde_json::from_slice(&output.stdout).map_err(|err| format!("per-crate-check: cannot parse cargo metadata: {err}"))
}

fn run_git_stdout(dir: &Path, args: &[&str], label: &str) -> Result<String, String> {
  let output = Command::new("git")
    .arg("-C")
    .arg(dir)
    .args(args)
    .output()
    .map_err(|err| format!("per-crate-check: cannot run {label}: {err}"))?;
  if !output.status.success() {
    return Err(format!("per-crate-check: {label} failed: {}", String::from_utf8_lossy(&output.stderr)));
  }
  String::from_utf8(output.stdout).map_err(|err| format!("per-crate-check: invalid utf-8 from {label}: {err}"))
}

fn git_changed_files(workspace_root: &Path, base_ref: &str) -> Result<Vec<String>, String> {
  let repo_root = PathBuf::from(
    run_git_stdout(workspace_root, &["rev-parse", "--show-toplevel"], "git rev-parse --show-toplevel")?
      .trim_end_matches(['\r', '\n']),
  );
  let workspace_prefix =
    run_git_stdout(workspace_root, &["rev-parse", "--show-prefix"], "git rev-parse --show-prefix")?;
  let workspace_prefix = workspace_prefix.trim_end_matches(['\r', '\n']);

  let diff_raw = run_git_stdout(
    &repo_root,
    &["diff", "--no-ext-diff", "--no-renames", "--name-only", "-z", base_ref, "--"],
    "git diff",
  )?;
  let untracked_raw =
    run_git_stdout(&repo_root, &["ls-files", "--others", "--exclude-standard", "-z"], "git ls-files")?;

  let mut normalized = BTreeSet::new();
  for raw in [&diff_raw, &untracked_raw] {
    for entry in raw.split('\0').filter(|line| !line.is_empty()) {
      if let Some(rel) = normalize_repo_path(entry, workspace_prefix) {
        normalized.insert(rel);
      }
    }
  }
  Ok(normalized.into_iter().collect())
}

fn check_single_crate(manifest_path: &Path, package: &str) -> Result<(), Vec<String>> {
  let output = cargo()
    .args(["check", "--locked", "--manifest-path"])
    .arg(manifest_path)
    .args(["-p", package, "--lib", "--color=never"])
    .output()
    .map_err(|err| vec![format!("cannot run cargo check: {err}")])?;
  if output.status.success() {
    return Ok(());
  }
  let stderr = String::from_utf8_lossy(&output.stderr);
  eprintln!("--- per-crate-check: {package} failed ---\n{stderr}");
  Err(extract_error_lines(&stderr))
}

pub(super) fn execute(args: &[String]) -> Result<(), String> {
  let options = parse_args(args)?;
  let metadata = load_metadata(&options.manifest_path)?;
  let changed = match options.changed_from.as_deref() {
    | Some(base_ref) => Some(git_changed_files(&metadata.workspace_root, base_ref)?),
    | None => None,
  };
  let targets = resolve_targets(&metadata, &options, changed.as_deref())?;
  if options.list_only {
    for pkg in &targets {
      println!("{pkg}");
    }
    return Ok(());
  }
  if targets.is_empty() {
    println!("per-crate-check: ok (0 library crates affected)");
    return Ok(());
  }

  let mut failures = Vec::new();
  for pkg in &targets {
    match check_single_crate(&options.manifest_path, pkg) {
      | Ok(()) => println!("per-crate-check: ok {pkg}"),
      | Err(errors) => {
        let summary = errors.join(" | ");
        eprintln!("per-crate-check: FAIL {pkg}: {summary}");
        failures.push(format!("{pkg}: {summary}"));
      },
    }
  }
  if failures.is_empty() {
    println!("per-crate-check: ok ({} library crates checked)", targets.len());
    Ok(())
  } else {
    Err(format!(
      "per-crate-check: {} of {} library crate(s) failed isolated check:\n  {}",
      failures.len(),
      targets.len(),
      failures.join("\n  ")
    ))
  }
}

#[cfg(test)]
#[path = "per_crate_check_test.rs"]
mod tests;
