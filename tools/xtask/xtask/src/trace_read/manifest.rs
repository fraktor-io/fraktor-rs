// SPDX-License-Identifier: Apache-2.0
//! Read the crates a target may name from its `Cargo.toml`: the dependencies, dev-dependencies and
//! target-specific dependencies under their names in code, and where each local one keeps its
//! library root (#1825).
use std::{
  collections::BTreeMap,
  fs,
  path::{Path, PathBuf},
};

use toml::{Table, Value};

/// A crate a target depends on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Dependency {
  /// A crate from a registry or a git repository, whose source the scan does not read.
  External,
  /// A crate in the workspace, by its library root file and its manifest.
  Local { root: PathBuf, manifest: PathBuf },
  /// A local crate whose manifest or library root cannot be found.
  Unknown,
}

fn read(manifest: &Path) -> Option<Table> {
  fs::read_to_string(manifest).ok()?.parse::<Table>().ok()
}

/// The library root a package declares: `[lib] path`, or `src/lib.rs`.
fn library(manifest: &Path, doc: &Table) -> Option<PathBuf> {
  let dir = manifest.parent()?;
  let path = doc.get("lib").and_then(|lib| lib.get("path")).and_then(Value::as_str).unwrap_or("src/lib.rs");
  dir.join(path).canonicalize().ok()
}

/// The library name a package declares: `[lib] name`, or the package name.
fn library_name(doc: &Table) -> Option<String> {
  let lib = doc.get("lib").and_then(|lib| lib.get("name")).and_then(Value::as_str);
  let package = doc.get("package").and_then(|package| package.get("name")).and_then(Value::as_str);
  lib.or(package).map(|name| name.replace('-', "_"))
}

/// The `[workspace]` manifest a package belongs to: its own, or the nearest one above it.
fn workspace(manifest: &Path) -> Option<(PathBuf, Table)> {
  manifest.parent()?.ancestors().find_map(|dir| {
    let candidate = dir.join("Cargo.toml");
    let doc = read(&candidate)?;
    doc.contains_key("workspace").then_some((candidate, doc))
  })
}

fn local(dir: &Path) -> Dependency {
  let manifest = dir.join("Cargo.toml");
  let Some(doc) = read(&manifest) else { return Dependency::Unknown };
  match (library(&manifest, &doc), manifest.canonicalize()) {
    | (Some(root), Ok(manifest)) => Dependency::Local { root, manifest },
    | _ => Dependency::Unknown,
  }
}

fn dependency(manifest: &Path, key: &str, spec: &Value) -> Dependency {
  let Some(dir) = manifest.parent() else { return Dependency::Unknown };
  if let Some(path) = spec.get("path").and_then(Value::as_str) {
    return local(&dir.join(path));
  }
  if spec.get("workspace").and_then(Value::as_bool) != Some(true) {
    return Dependency::External;
  }
  let Some((root, doc)) = workspace(manifest) else { return Dependency::Unknown };
  let shared = doc.get("workspace").and_then(|w| w.get("dependencies")).and_then(|deps| deps.get(key));
  match shared {
    | Some(shared) => dependency(&root, key, shared),
    | None => Dependency::Unknown,
  }
}

/// The crates `manifest` lets its targets name, by their names in code. A name declared twice in
/// different ways is `Unknown`. The package's own library is listed too; a target that is that
/// library does not name itself.
pub(super) fn dependencies(manifest: &Path) -> BTreeMap<String, Dependency> {
  let mut found = BTreeMap::new();
  let Some(doc) = read(manifest) else { return found };
  let targets = doc.get("target").and_then(Value::as_table).into_iter().flat_map(|t| t.values());
  let scopes = std::iter::once(&doc).chain(targets.filter_map(Value::as_table));
  let tables = scopes.flat_map(|table| {
    ["dependencies", "dev-dependencies"].into_iter().filter_map(|kind| table.get(kind).and_then(Value::as_table))
  });
  for (key, spec) in tables.flatten() {
    let dep = dependency(manifest, key, spec);
    let name = key.replace('-', "_");
    let merged = match (found.remove(&name), dep) {
      | (None, dep) => dep,
      | (Some(Dependency::External), Dependency::External) => Dependency::External,
      | (Some(Dependency::Local { root, manifest }), Dependency::Local { root: other, .. }) if root == other => {
        Dependency::Local { root, manifest }
      },
      | _ => Dependency::Unknown,
    };
    found.insert(name, merged);
  }
  if let (Some(name), Some(root), Ok(own)) = (library_name(&doc), library(manifest, &doc), manifest.canonicalize()) {
    found.entry(name).or_insert(Dependency::Local { root, manifest: own });
  }
  found
}
