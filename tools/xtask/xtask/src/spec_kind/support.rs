// SPDX-License-Identifier: Apache-2.0
//! Reads the test-support declarations: a package whose manifest has
//! `[package.metadata.fraktor] role = "test-support"`, and the three facts the declaration needs
//! (docs/design/spec-kind.md section 2). Any other role value is an input error.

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

/// The package names a manifest depends on in the `tables` kinds, `[target.*]` ones included. A
/// renamed dependency counts under its `package` name.
fn dependencies(manifest: &Table, tables: &[&str]) -> BTreeSet<String> {
  let mut sections: Vec<&Table> = tables.iter().filter_map(|kind| manifest.get(*kind)?.as_table()).collect();
  if let Some(targets) = manifest.get("target").and_then(Value::as_table) {
    for target in targets.values().filter_map(Value::as_table) {
      sections.extend(tables.iter().filter_map(|kind| target.get(*kind)?.as_table()));
    }
  }
  sections
    .into_iter()
    .flat_map(|section| section.iter())
    .map(|(key, value)| value.get("package").and_then(Value::as_str).unwrap_or(key).to_owned())
    .collect()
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
    let dev_only = manifests.iter().all(|(_, other)| !dependencies(other, &NORMAL).contains(name));
    let no_product_dependency =
      dependencies(manifest, &ALL).iter().all(|dependency| !libraries.contains_key(dependency));
    let facts = Support { unpublished, dev_only, no_product_dependency };
    found.insert(name.to_owned(), Declaration { manifest: shown, facts });
  }
  Ok(found)
}
