// SPDX-License-Identifier: Apache-2.0
//! Reads the test-support declarations: a package whose manifest has
//! `[package.metadata.fraktor] role = "test-support"`, and the three facts the declaration needs
//! (docs/design/spec-kind.md section 2). Any other role value is an input error. The third fact
//! follows dependencies transitively and through `[workspace.dependencies]` renames, and reads the
//! crate's own sources for a file of a library crate.

use std::{
  collections::{BTreeMap, BTreeSet},
  path::{Path, PathBuf},
};

use spec_kind_domain::Support;
use toml::{Table, Value};

/// A declared test-support crate: its repository-relative manifest and the facts read for it.
pub struct Declaration {
  pub manifest: String,
  pub facts:    Support,
}

const NORMAL: [&str; 2] = ["dependencies", "build-dependencies"];
const ALL: [&str; 3] = ["dependencies", "build-dependencies", "dev-dependencies"];

/// The `[workspace.dependencies]` of the workspace `manifest` belongs to: that of the nearest
/// manifest at or above it with a `[workspace]` table.
fn inherited<'a>(manifest: &Path, manifests: &'a [(PathBuf, Table)]) -> Option<&'a Table> {
  manifest
    .ancestors()
    .skip(1)
    .find_map(|dir| {
      manifests
        .iter()
        .find(|(path, table)| path.parent() == Some(dir) && table.contains_key("workspace"))
        .map(|(_, table)| table)
    })?
    .get("workspace")?
    .get("dependencies")?
    .as_table()
}

/// The package names a manifest depends on in the `tables` kinds, `[target.*]` ones included. A
/// renamed dependency counts under its `package` name, and one written `workspace = true` under
/// the name its workspace's `[workspace.dependencies]` gives it.
fn dependencies(path: &Path, manifest: &Table, manifests: &[(PathBuf, Table)], tables: &[&str]) -> BTreeSet<String> {
  let mut sections: Vec<&Table> = tables.iter().filter_map(|kind| manifest.get(*kind)?.as_table()).collect();
  if let Some(targets) = manifest.get("target").and_then(Value::as_table) {
    for target in targets.values().filter_map(Value::as_table) {
      sections.extend(tables.iter().filter_map(|kind| target.get(*kind)?.as_table()));
    }
  }
  let workspace = inherited(path, manifests);
  sections
    .into_iter()
    .flat_map(|section| section.iter())
    .map(|(key, value)| {
      let entry = match value.get("workspace").and_then(Value::as_bool) {
        | Some(true) => workspace.and_then(|table| table.get(key)).unwrap_or(value),
        | _ => value,
      };
      entry.get("package").and_then(Value::as_str).unwrap_or(key).to_owned()
    })
    .collect()
}

/// Whether the support crate at `path` reaches a library crate: through its own dependencies of any
/// kind, then the normal and build dependencies of every package they name, or by compiling a
/// file of a library crate through `mod` or `#[path]`.
fn reaches_a_library(
  root: &Path,
  path: &Path,
  manifest: &Table,
  manifests: &[(PathBuf, Table)],
  libraries: &BTreeMap<String, PathBuf>,
) -> Result<bool, String> {
  let named = |table: &Table| table.get("package")?.get("name")?.as_str().map(str::to_owned);
  let mut seen = BTreeSet::new();
  let mut pending: Vec<String> = dependencies(path, manifest, manifests, &ALL).into_iter().collect();
  while let Some(next) = pending.pop() {
    if libraries.contains_key(&next) {
      return Ok(true);
    }
    if !seen.insert(next.clone()) {
      continue;
    }
    for (other, table) in manifests.iter().filter(|(_, table)| named(table).as_deref() == Some(next.as_str())) {
      pending.extend(dependencies(other, table, manifests, &NORMAL));
    }
  }
  let source = path.with_file_name("src").join("lib.rs");
  let Ok(relative) = source.strip_prefix(root) else { return Ok(false) };
  if !super::paths::is_file(&source)? {
    return Ok(false);
  }
  let reach = super::source::reach(root, &relative.display().to_string())?;
  Ok(reach.files.iter().any(|file| libraries.values().any(|dir| Path::new(file).starts_with(dir))))
}

fn role(manifest: &Table) -> Option<&Value> {
  manifest.get("package")?.get("metadata")?.get("fraktor")?.get("role")
}

/// Every declared test-support crate by package name. `manifests` holds every parsed manifest of
/// the repository with its path; `libraries` the library crates under `crates/`.
pub fn declarations(
  root: &Path,
  manifests: &[(PathBuf, Table)],
  libraries: &BTreeMap<String, PathBuf>,
) -> Result<BTreeMap<String, Declaration>, String> {
  let mut found = BTreeMap::new();
  for (path, manifest) in manifests {
    let shown = path.strip_prefix(root).unwrap_or(path).display().to_string();
    let Some(role) = role(manifest) else { continue };
    if role.as_str() != Some("test-support") {
      return Err(format!(
        "{shown}: unknown `package.metadata.fraktor.role` {role}; the only role is \"test-support\""
      ));
    }
    let Some(name) = manifest.get("package").and_then(|package| package.get("name")).and_then(Value::as_str) else {
      return Err(format!("{shown}: a role without a package name"));
    };
    let unpublished =
      manifest.get("package").and_then(|package| package.get("publish")).and_then(Value::as_bool) == Some(false);
    let dev_only =
      manifests.iter().all(|(other, table)| !dependencies(other, table, manifests, &NORMAL).contains(name));
    let no_product_dependency = !reaches_a_library(root, path, manifest, manifests, libraries)?;
    let facts = Support { unpublished, dev_only, no_product_dependency };
    found.insert(name.to_owned(), Declaration { manifest: shown, facts });
  }
  Ok(found)
}
