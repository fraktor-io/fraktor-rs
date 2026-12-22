// SPDX-License-Identifier: Apache-2.0
//! Single source of truth for workspace product crate locations, backed by `cargo metadata`
//! and verified against every `Cargo.toml` under `crates/` (#2184).

use std::{
  collections::BTreeSet,
  env, fs,
  path::{Path, PathBuf},
  process::{Command, Stdio},
};

use serde_json::Value;

#[path = "workspace_crates/layout_guard.rs"]
pub mod layout_guard;

#[cfg(test)]
#[path = "workspace_crates_test.rs"]
mod tests;

/// One workspace product crate under `crates/`, resolved from `cargo metadata --no-deps`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkspaceCrate {
  pub name:    String,
  pub rel_dir: String,
}

/// Loads all workspace product crates under `crates/` via `cargo metadata --no-deps --offline`,
/// failing if any `Cargo.toml` under `crates/` is not a workspace member or if zero crates exist.
pub fn load_product_crates(root: &Path) -> Result<Vec<WorkspaceCrate>, String> {
  let manifest_path = root.join("Cargo.toml");
  if !manifest_path.is_file() {
    return Err(format!("workspace manifest not found: {}", manifest_path.display()));
  }
  let cargo = env::var("CARGO").unwrap_or_else(|_| "cargo".to_owned());
  let output = Command::new(cargo)
    .args(["metadata", "--format-version", "1", "--no-deps", "--offline", "--manifest-path"])
    .arg(&manifest_path)
    .stdin(Stdio::null())
    .output()
    .map_err(|err| format!("failed to run cargo metadata: {err}"))?;
  if !output.status.success() {
    return Err(format!(
      "cargo metadata failed for {}: {}",
      manifest_path.display(),
      String::from_utf8_lossy(&output.stderr).trim()
    ));
  }
  let value: Value =
    serde_json::from_slice(&output.stdout).map_err(|err| format!("invalid cargo metadata JSON: {err}"))?;
  let crates = parse_product_crates(&value)?;
  verify_no_unregistered_manifests(root, &crates)?;
  if crates.is_empty() {
    return Err("no workspace crates found under crates/".to_owned());
  }
  Ok(crates)
}

/// Pure parser from `cargo metadata --format-version 1 --no-deps` JSON into sorted product crates.
pub fn parse_product_crates(meta: &Value) -> Result<Vec<WorkspaceCrate>, String> {
  let ws_root_raw = meta["workspace_root"].as_str().ok_or("cargo metadata missing workspace_root")?;
  let ws_root = Path::new(ws_root_raw);
  let member_ids: BTreeSet<&str> = meta["workspace_members"]
    .as_array()
    .ok_or("cargo metadata missing workspace_members")?
    .iter()
    .map(|v| v.as_str().ok_or("cargo metadata workspace_members entry is not a string"))
    .collect::<Result<_, _>>()?;
  let packages = meta["packages"].as_array().ok_or("cargo metadata missing packages")?;

  let mut seen_names = BTreeSet::new();
  let mut seen_dirs = BTreeSet::new();
  let mut crates = Vec::new();

  for pkg in packages {
    let id = pkg["id"].as_str().ok_or("cargo metadata package missing id")?;
    if !member_ids.contains(id) {
      continue;
    }
    let name = pkg["name"].as_str().ok_or("cargo metadata package missing name")?.to_owned();
    let manifest_raw = pkg["manifest_path"].as_str().ok_or("cargo metadata package missing manifest_path")?;
    let rel_dir = normalize_member_dir(ws_root, Path::new(manifest_raw))?;
    if !seen_names.insert(name.clone()) {
      return Err(format!("duplicate workspace package name: {name}"));
    }
    if !seen_dirs.insert(rel_dir.clone()) {
      return Err(format!("duplicate workspace crate directory: {rel_dir}"));
    }
    if rel_dir == "crates" {
      return Err("workspace crate cannot live directly at crates/Cargo.toml".to_owned());
    }
    if rel_dir.starts_with("crates/") {
      crates.push(WorkspaceCrate { name, rel_dir });
    }
  }

  crates.sort_by(|a, b| a.rel_dir.cmp(&b.rel_dir).then_with(|| a.name.cmp(&b.name)));
  Ok(crates)
}

/// Returns the sorted package names of expected crates that were not visited.
pub fn missing_crates<'a>(expected: &'a [WorkspaceCrate], visited_names: &BTreeSet<String>) -> Vec<&'a str> {
  let mut missing: Vec<&'a str> =
    expected.iter().filter(|c| !visited_names.contains(&c.name)).map(|c| c.name.as_str()).collect();
  missing.sort_unstable();
  missing
}

/// Resolves a repository-relative POSIX path to its owning workspace crate (longest `rel_dir`
/// match respecting `/` path boundaries) and the non-empty remainder inside that crate.
pub fn find_crate_for_path<'a>(crates: &'a [WorkspaceCrate], path: &'a str) -> Option<(&'a WorkspaceCrate, &'a str)> {
  let normalized = path.strip_prefix("./").unwrap_or(path);
  crates
    .iter()
    .filter_map(|krate| {
      let rest = normalized.strip_prefix(&krate.rel_dir)?;
      let rest = rest.strip_prefix('/')?;
      if rest.is_empty() {
        return None;
      }
      Some((krate, rest))
    })
    .max_by_key(|(krate, _)| krate.rel_dir.len())
}

fn verify_no_unregistered_manifests(root: &Path, crates: &[WorkspaceCrate]) -> Result<(), String> {
  let crates_dir = root.join("crates");
  if !crates_dir.is_dir() {
    return Ok(());
  }
  let known_dirs: BTreeSet<&str> = crates.iter().map(|c| c.rel_dir.as_str()).collect();
  let mut known_canonical_manifests = BTreeSet::new();
  for krate in crates {
    let manifest = root.join(&krate.rel_dir).join("Cargo.toml");
    if let Ok(canon) = fs::canonicalize(&manifest) {
      known_canonical_manifests.insert(canon);
    }
  }
  let mut visited_dirs = BTreeSet::new();
  if let Ok(canon) = fs::canonicalize(&crates_dir) {
    visited_dirs.insert(canon);
  }
  let mut unregistered = Vec::new();
  collect_unregistered_manifests(
    root,
    &crates_dir,
    &known_dirs,
    &known_canonical_manifests,
    &mut visited_dirs,
    &mut unregistered,
  )?;
  if !unregistered.is_empty() {
    unregistered.sort();
    return Err(format!("unregistered crate manifest(s) under crates/: {}", unregistered.join(", ")));
  }
  Ok(())
}

fn collect_unregistered_manifests(
  root: &Path,
  dir: &Path,
  known_dirs: &BTreeSet<&str>,
  known_canonical_manifests: &BTreeSet<PathBuf>,
  visited_dirs: &mut BTreeSet<PathBuf>,
  out: &mut Vec<String>,
) -> Result<(), String> {
  let entries = fs::read_dir(dir).map_err(|err| format!("failed to read {}: {err}", dir.display()))?;
  for entry in entries {
    let entry = entry.map_err(|err| format!("failed to read entry in {}: {err}", dir.display()))?;
    let ft = entry.file_type().map_err(|err| format!("failed to inspect {}: {err}", entry.path().display()))?;
    let name = entry.file_name();
    let name_str = name.to_string_lossy();
    let path = entry.path();
    let (is_dir, is_file) = if ft.is_symlink() {
      let meta = fs::metadata(&path).map_err(|err| format!("failed to follow symlink {}: {err}", path.display()))?;
      (meta.is_dir(), meta.is_file())
    } else {
      (ft.is_dir(), ft.is_file())
    };
    if is_dir {
      // Skip only Cargo build output directories (`target`); do not skip dot-prefixed directories.
      if name_str == "target" {
        continue;
      }
      let canon = fs::canonicalize(&path).map_err(|err| format!("failed to canonicalize {}: {err}", path.display()))?;
      if visited_dirs.insert(canon) {
        collect_unregistered_manifests(root, &path, known_dirs, known_canonical_manifests, visited_dirs, out)?;
      }
    } else if is_file && name_str == "Cargo.toml" {
      let rel_dir = dir.strip_prefix(root).unwrap_or(dir).to_string_lossy().replace('\\', "/");
      let canon = fs::canonicalize(&path).map_err(|err| format!("failed to canonicalize {}: {err}", path.display()))?;
      if !known_dirs.contains(rel_dir.as_str()) && !known_canonical_manifests.contains(&canon) {
        let rel_manifest = path.strip_prefix(root).unwrap_or(&path).to_string_lossy().replace('\\', "/");
        out.push(rel_manifest);
      }
    }
  }
  Ok(())
}

fn normalize_member_dir(ws_root: &Path, manifest: &Path) -> Result<String, String> {
  let rel_manifest_path = manifest.strip_prefix(ws_root).map_err(|_| {
    format!("workspace member manifest {} is outside workspace_root {}", manifest.display(), ws_root.display())
  })?;
  let manifest_rel = sanitize_relative(rel_manifest_path)?;
  let dir_path =
    rel_manifest_path.parent().ok_or_else(|| format!("manifest {manifest_rel} has no parent directory"))?;
  if dir_path.as_os_str().is_empty() {
    Ok(".".to_owned())
  } else {
    sanitize_relative(dir_path)
  }
}

fn sanitize_relative(path: &Path) -> Result<String, String> {
  let raw = path.to_string_lossy().replace('\\', "/");
  let trimmed = raw.trim_start_matches("./").trim_end_matches('/');
  if trimmed.is_empty() || trimmed.starts_with('/') || trimmed.split('/').any(|seg| matches!(seg, "" | "." | "..")) {
    return Err(format!("invalid workspace-relative path: {raw}"));
  }
  Ok(trimmed.to_owned())
}
