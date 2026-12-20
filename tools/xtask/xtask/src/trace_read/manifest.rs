// SPDX-License-Identifier: Apache-2.0
//! Read the crates a target may name from its `Cargo.toml`: the dependencies, dev-dependencies and
//! target-specific dependencies under their names in code, and where each local one keeps its
//! library root (#1825).
use std::{
  collections::{BTreeMap, BTreeSet},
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

fn auto_target(doc: &Table, key: &str) -> bool {
  doc.get("package").and_then(|package| package.get(key)).and_then(Value::as_bool).unwrap_or(true)
}

fn lib_target(package: &Path, doc: &Table) -> Option<PathBuf> {
  if let Some(lib) = doc.get("lib") {
    let path = lib.get("path").and_then(Value::as_str).unwrap_or("src/lib.rs");
    return Some(package.join(path));
  }
  auto_target(doc, "autolib").then(|| package.join("src/lib.rs"))
}

/// The library root a package declares: `[lib] path`, or `src/lib.rs` unless `autolib = false`.
fn library(manifest: &Path, doc: &Table) -> Option<PathBuf> {
  lib_target(manifest.parent()?, doc)?.canonicalize().ok()
}

/// An explicit `[lib] name` declared by a package, normalized for Rust code.
fn explicit_lib_name(doc: &Table) -> Option<String> {
  doc.get("lib").and_then(|lib| lib.get("name")).and_then(Value::as_str).map(|name| name.replace('-', "_"))
}

/// The library name a package declares: `[lib] name`, or the package name.
fn library_name(doc: &Table) -> Option<String> {
  explicit_lib_name(doc).or_else(|| {
    doc.get("package").and_then(|package| package.get("name")).and_then(Value::as_str).map(|n| n.replace('-', "_"))
  })
}

/// The `[workspace]` manifest a package belongs to: its own, or the nearest one above it.
fn workspace(manifest: &Path) -> Option<(PathBuf, Table)> {
  manifest.parent()?.ancestors().find_map(|dir| {
    let candidate = dir.join("Cargo.toml");
    let doc = read(&candidate)?;
    doc.contains_key("workspace").then_some((candidate, doc))
  })
}

fn local(dir: &Path) -> (Dependency, Option<String>) {
  let manifest = dir.join("Cargo.toml");
  let Some(doc) = read(&manifest) else { return (Dependency::Unknown, None) };
  let dep = match (library(&manifest, &doc), manifest.canonicalize()) {
    | (Some(root), Ok(manifest)) => Dependency::Local { root, manifest },
    | _ => Dependency::Unknown,
  };
  (dep, explicit_lib_name(&doc))
}

fn dependency(manifest: &Path, key: &str, spec: &Value) -> (String, Dependency) {
  let renamed = spec.get("package").is_some();
  let default_name = || key.replace('-', "_");
  let Some(dir) = manifest.parent() else { return (default_name(), Dependency::Unknown) };
  if let Some(path) = spec.get("path").and_then(Value::as_str) {
    let (dep, lib_name) = local(&dir.join(path));
    let name = if renamed { default_name() } else { lib_name.unwrap_or_else(default_name) };
    return (name, dep);
  }
  if spec.get("workspace").and_then(Value::as_bool) != Some(true) {
    return (default_name(), Dependency::External);
  }
  let Some((root, doc)) = workspace(manifest) else { return (default_name(), Dependency::Unknown) };
  let shared = doc.get("workspace").and_then(|w| w.get("dependencies")).and_then(|deps| deps.get(key));
  match shared {
    | Some(shared) => {
      let (name, dep) = dependency(&root, key, shared);
      let name = if renamed { default_name() } else { name };
      (name, dep)
    },
    | None => (default_name(), Dependency::Unknown),
  }
}

fn dir_entries(dir: PathBuf) -> Vec<PathBuf> {
  let Ok(read) = fs::read_dir(&dir) else { return Vec::new() };
  let mut found: Vec<PathBuf> = read
    .filter_map(|entry| entry.ok().map(|entry| entry.path()))
    .map(|path| if path.is_dir() { path.join("main.rs") } else { path })
    .filter(|path| path.extension().is_some_and(|ext| ext == "rs"))
    .collect();
  found.sort();
  found
}

fn explicit_targets(package: &Path, doc: &Table, section: &str, dir: &str) -> Vec<PathBuf> {
  let pkg_name = doc.get("package").and_then(|p| p.get("name")).and_then(Value::as_str);
  let Some(entries) = doc.get(section).and_then(Value::as_array) else { return Vec::new() };
  let mut found = Vec::new();
  for entry in entries {
    if let Some(path) = entry.get("path").and_then(Value::as_str) {
      found.push(package.join(path));
      continue;
    }
    let Some(name) = entry.get("name").and_then(Value::as_str) else { continue };
    if section == "bin" && pkg_name == Some(name) && package.join("src/main.rs").is_file() {
      found.push(package.join("src/main.rs"));
    } else {
      let flat = package.join(dir).join(format!("{name}.rs"));
      let nested = package.join(dir).join(name).join("main.rs");
      if flat.is_file() {
        found.push(flat);
      } else if nested.is_file() {
        found.push(nested);
      }
    }
  }
  found
}

/// The crate roots a file under `package` can belong to, respecting declared Cargo targets and
/// automatic-target settings, and falling back to conventional defaults when no override applies.
pub(super) fn crate_roots(package: &Path, source: &Path) -> Vec<PathBuf> {
  let Ok(relative) = source.strip_prefix(package) else { return Vec::new() };
  let parts: Vec<_> = relative.iter().filter_map(|part| part.to_str()).collect();
  let Some(doc) = read(&package.join("Cargo.toml")) else {
    return match parts.as_slice() {
      | ["src", "bin", ..] => dir_entries(package.join("src/bin")),
      | ["src", ..] => vec![package.join("src/lib.rs"), package.join("src/main.rs")],
      | [dir @ ("tests" | "examples" | "benches"), ..] => dir_entries(package.join(dir)),
      | _ => Vec::new(),
    };
  };
  let mut found = BTreeSet::new();
  match parts.as_slice() {
    | ["src", "bin", ..] => {
      if auto_target(&doc, "autobins") {
        found.extend(dir_entries(package.join("src/bin")));
      }
      found.extend(explicit_targets(package, &doc, "bin", "src/bin"));
    },
    | ["src", ..] => {
      if let Some(lib) = lib_target(package, &doc) {
        found.insert(lib);
      }
      if auto_target(&doc, "autobins") {
        found.insert(package.join("src/main.rs"));
      }
      let src = package.join("src");
      let src_bin = src.join("bin");
      for (section, dir) in [("bin", "src/bin"), ("test", "tests"), ("example", "examples"), ("bench", "benches")] {
        for path in explicit_targets(package, &doc, section, dir) {
          if path.starts_with(&src) && !path.starts_with(&src_bin) {
            found.insert(path);
          }
        }
      }
    },
    | [dir @ ("tests" | "examples" | "benches"), ..] => {
      let (auto_key, section) = match *dir {
        | "tests" => ("autotests", "test"),
        | "examples" => ("autoexamples", "example"),
        | _ => ("autobenches", "bench"),
      };
      if auto_target(&doc, auto_key) {
        found.extend(dir_entries(package.join(dir)));
      }
      found.extend(explicit_targets(package, &doc, section, dir));
    },
    | _ => {
      if let Some(lib) = lib_target(package, &doc) {
        found.insert(lib);
      }
      for (section, dir) in [("bin", "src/bin"), ("test", "tests"), ("example", "examples"), ("bench", "benches")] {
        found.extend(explicit_targets(package, &doc, section, dir));
      }
    },
  }
  found.into_iter().collect()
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
    let (name, dep) = dependency(manifest, key, spec);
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
