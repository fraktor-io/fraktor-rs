// SPDX-License-Identifier: Apache-2.0
//! Shared crate-move detection across git `base` and the current workspace (#2184).

use std::{
  collections::{BTreeMap, BTreeSet},
  path::Path,
  process::Command,
};

use super::workspace_crates::{load_product_crates, WorkspaceCrate};

#[cfg(test)]
#[path = "crate_moves_test.rs"]
mod tests;

type CrateIndex<'a> = (BTreeMap<&'a str, &'a str>, BTreeMap<&'a str, &'a str>);

fn git_cmd(root: &Path, args: &[&str]) -> Result<std::process::Output, String> {
  Command::new("git")
    .arg("-C")
    .arg(root)
    .args(args)
    .env_remove("GIT_DIR")
    .env_remove("GIT_WORK_TREE")
    .env_remove("GIT_INDEX_FILE")
    .output()
    .map_err(|err| format!("git {}: {err}", args.join(" ")))
}

/// Read a repository-relative blob at `<base>` as raw bytes, returning `Ok(None)` if absent.
pub fn git_show_bytes(root: &Path, base: &str, rel_path: &str) -> Result<Option<Vec<u8>>, String> {
  let spec = format!("{base}:{rel_path}");
  let exists = git_cmd(root, &["cat-file", "-e", &spec])?;
  if !exists.status.success() {
    return Ok(None);
  }
  let output = git_cmd(root, &["show", &spec])?;
  if !output.status.success() {
    return Err(format!("git show {spec}: {}", String::from_utf8_lossy(&output.stderr).trim()));
  }
  Ok(Some(output.stdout))
}

/// Return the git file mode (`"100644"` / `"100755"`) of a blob at `<base>`, or `None` if absent.
pub fn git_blob_mode(root: &Path, base: &str, rel_path: &str) -> Result<Option<String>, String> {
  let output = git_cmd(root, &["ls-tree", "-z", base, "--", rel_path])?;
  if !output.status.success() {
    return Err(format!("git ls-tree -z {base} -- {rel_path}: {}", String::from_utf8_lossy(&output.stderr).trim()));
  }
  for entry in output.stdout.split(|b| *b == 0).filter(|entry| !entry.is_empty()) {
    let text = std::str::from_utf8(entry).map_err(|err| format!("git ls-tree: non-UTF-8 entry: {err}"))?;
    let Some((meta, path)) = text.split_once('\t') else {
      continue;
    };
    if path != rel_path {
      continue;
    }
    let mut parts = meta.split_whitespace();
    if let (Some(mode), Some("blob"), Some(_), None) = (parts.next(), parts.next(), parts.next(), parts.next()) {
      return Ok(Some(mode.to_owned()));
    }
  }
  Ok(None)
}

/// Parse `[package].name` from a `Cargo.toml` manifest, failing closed on invalid or missing names.
pub fn parse_manifest_package_name(toml_text: &str, label: &str) -> Result<String, String> {
  let value: toml::Value = toml::from_str(toml_text).map_err(|err| format!("parse {label}: {err}"))?;
  let name = value
    .get("package")
    .and_then(|pkg| pkg.get("name"))
    .and_then(toml::Value::as_str)
    .map(str::trim)
    .filter(|name| !name.is_empty())
    .ok_or_else(|| format!("parse {label}: missing non-empty `[package].name`"))?;
  Ok(name.to_owned())
}

/// Extract `crates/<...>/Cargo.toml` blob paths from `git ls-tree -r -z <base> -- crates` output.
pub fn parse_ls_tree_manifests(stdout: &[u8]) -> Result<Vec<String>, String> {
  let mut manifests = Vec::new();
  for entry in stdout.split(|b| *b == 0).filter(|entry| !entry.is_empty()) {
    let text = std::str::from_utf8(entry).map_err(|err| format!("git ls-tree: non-UTF-8 entry: {err}"))?;
    let Some((meta, path)) = text.split_once('\t') else {
      return Err(format!("git ls-tree: malformed entry `{text}`"));
    };
    let mut parts = meta.split_whitespace();
    let (_mode, kind, _oid) = match (parts.next(), parts.next(), parts.next(), parts.next()) {
      | (Some(m), Some(k), Some(o), None) => (m, k, o),
      | _ => return Err(format!("git ls-tree: malformed metadata `{meta}` for `{path}`")),
    };
    if kind != "blob" {
      continue;
    }
    if path == "crates/Cargo.toml" {
      return Err("base crate manifest cannot live directly at crates/Cargo.toml".to_owned());
    }
    if path.starts_with("crates/") && path.ends_with("/Cargo.toml") {
      manifests.push(path.to_owned());
    }
  }
  manifests.sort();
  Ok(manifests)
}

/// Load all crates under `crates/` at git commit `base` from `git ls-tree` and `Cargo.toml`.
pub fn load_base_crates(root: &Path, base: &str) -> Result<Vec<WorkspaceCrate>, String> {
  let output = git_cmd(root, &["ls-tree", "-r", "-z", base, "--", "crates"])?;
  if !output.status.success() {
    return Err(format!("git ls-tree -r -z {base} -- crates: {}", String::from_utf8_lossy(&output.stderr).trim()));
  }
  let manifests = parse_ls_tree_manifests(&output.stdout)?;
  let mut crates = Vec::with_capacity(manifests.len());
  for manifest_path in manifests {
    let bytes = git_show_bytes(root, base, &manifest_path)?
      .ok_or_else(|| format!("missing base crate manifest `{base}:{manifest_path}`"))?;
    let raw = String::from_utf8(bytes).map_err(|err| format!("git show {base}:{manifest_path}: non-UTF-8: {err}"))?;
    let name = parse_manifest_package_name(&raw, &format!("{base}:{manifest_path}"))?;
    let rel_dir = manifest_path
      .strip_suffix("/Cargo.toml")
      .ok_or_else(|| format!("invalid base crate manifest path `{manifest_path}`"))?
      .to_owned();
    crates.push(WorkspaceCrate { name, rel_dir });
  }
  Ok(crates)
}

fn index_crates<'a>(crates: &'a [WorkspaceCrate], side: &str) -> Result<CrateIndex<'a>, String> {
  let mut by_name = BTreeMap::new();
  let mut by_dir = BTreeMap::new();
  for item in crates {
    if !item.rel_dir.starts_with("crates/") || item.rel_dir == "crates" {
      return Err(format!("{side} crate `{}` has invalid directory `{}`", item.name, item.rel_dir));
    }
    if by_name.insert(item.name.as_str(), item.rel_dir.as_str()).is_some() {
      return Err(format!("duplicate {side} crate package name `{}`", item.name));
    }
    if by_dir.insert(item.rel_dir.as_str(), item.name.as_str()).is_some() {
      return Err(format!("duplicate {side} crate directory `{}`", item.rel_dir));
    }
  }
  Ok((by_name, by_dir))
}

fn reject_nested_dirs(dirs: impl IntoIterator<Item = impl AsRef<str>>, label: &str) -> Result<(), String> {
  let dir_set: BTreeSet<String> = dirs.into_iter().map(|d| d.as_ref().to_owned()).collect();
  for rel_dir in &dir_set {
    let mut cursor = rel_dir.as_str();
    while let Some((parent, _)) = cursor.rsplit_once('/') {
      if dir_set.contains(parent) {
        return Err(format!("ambiguous nested {label} crate directories `{parent}` and `{rel_dir}`"));
      }
      cursor = parent;
    }
  }
  Ok(())
}

/// Compute strict 1-to-1 `old_dir -> new_dir` moves for packages present on both sides at different directories.
pub fn compute_crate_moves(
  base_crates: &[WorkspaceCrate],
  head_crates: &[WorkspaceCrate],
) -> Result<BTreeMap<String, String>, String> {
  let (base_by_name, base_by_dir) = index_crates(base_crates, "base")?;
  let (head_by_name, head_by_dir) = index_crates(head_crates, "head")?;

  let mut moves = BTreeMap::new();
  let mut used_targets = BTreeSet::new();
  for (name, old_dir) in &base_by_name {
    let Some(&new_dir) = head_by_name.get(name) else {
      continue;
    };
    if *old_dir == new_dir {
      continue;
    }
    if let Some(&other) = base_by_dir.get(new_dir) {
      if other != *name {
        return Err(format!("crate move destination `{new_dir}` for `{name}` collides with base crate `{other}`"));
      }
    }
    if let Some(&other) = head_by_dir.get(old_dir) {
      if other != *name {
        return Err(format!("crate move source `{old_dir}` for `{name}` is occupied by head crate `{other}`"));
      }
    }
    if !used_targets.insert(new_dir) {
      return Err(format!("duplicate crate move destination `{new_dir}`"));
    }
    moves.insert((*old_dir).to_owned(), new_dir.to_owned());
  }

  reject_nested_dirs(moves.keys(), "source")?;
  reject_nested_dirs(moves.values(), "destination")?;
  Ok(moves)
}

/// Detect strict 1-to-1 `old_dir -> new_dir` crate moves between `base` and `head_crates`
/// (loading current workspace crates via `cargo metadata` when `head_crates` is `None`).
pub fn detect_crate_moves(
  root: &Path,
  base: &str,
  head_crates: Option<&[WorkspaceCrate]>,
) -> Result<BTreeMap<String, String>, String> {
  let base_crates = load_base_crates(root, base)?;
  if base_crates.is_empty() {
    return Ok(BTreeMap::new());
  }
  match head_crates {
    | Some(crates) => compute_crate_moves(&base_crates, crates),
    | None => {
      let loaded = load_product_crates(root)?;
      compute_crate_moves(&base_crates, &loaded)
    },
  }
}

/// Rewrite a repository-relative path across moved crates on `/` boundaries only.
pub fn rewrite_path(path: &str, moves: &BTreeMap<String, String>) -> String {
  for (old_dir, new_dir) in moves {
    if path == old_dir {
      return new_dir.clone();
    }
    if let Some(rest) = path.strip_prefix(old_dir.as_str()) {
      if rest.starts_with('/') {
        return format!("{new_dir}{rest}");
      }
    }
  }
  path.to_owned()
}
