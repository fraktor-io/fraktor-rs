// SPDX-License-Identifier: Apache-2.0
//! Reads the primary sources of the page. Nothing here decides which group a fact belongs to.

use std::{collections::BTreeSet, fs, path::Path};

use serde::Deserialize;
use spec_kind_domain::{Declared, Kind};

use crate::{
  domain_primitives::lean_targets::{parse_lean_target, target_owns_lean_file},
  spec_kind::header,
};

const LEDGER: &str = "ledger/nodes.yaml";
const EXAMPLES: &str = "examples/Cargo.toml";
const LEAN_TARGETS: &str = "tools/lean/targets/";
const LEAN_PRODUCT: &str = "tools/lean/product/";

#[derive(Debug, Default)]
pub(super) struct Sources {
  pub(super) crates: Vec<Crate>,
  pub(super) suites: Vec<Suite>,
  pub(super) specs: Vec<Spec>,
  pub(super) lean_targets: Vec<LeanTarget>,
  /// The directory below `examples/examples/` of every runnable example, such as `actor/typed`.
  pub(super) examples: Vec<String>,
}

/// A crate at `crates/<group>/<role>`.
#[derive(Debug)]
pub(super) struct Crate {
  pub(super) group: String,
  pub(super) role: String,
  pub(super) package: String,
}

/// A reference test suite of the specification ledger.
#[derive(Debug)]
pub(super) struct Suite {
  pub(super) module: String,
  pub(super) status: Status,
  pub(super) passing_cases: u32,
  pub(super) package: Option<String>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub(super) enum Status {
  Green,
  Red,
  Unported,
  NotBuilt,
  DoNotPort,
}

/// A Quint specification below `crates/<group>/`.
#[derive(Debug)]
pub(super) struct Spec {
  pub(super) group: String,
  pub(super) interface: bool,
}

/// A Lean target that owns proofs below `tools/lean/product/`.
#[derive(Debug)]
pub(super) struct LeanTarget {
  pub(super) name: String,
  /// The groups of the Rust files that the target verifies.
  pub(super) groups: BTreeSet<String>,
}

#[derive(Deserialize)]
struct Ledger {
  nodes: Vec<Node>,
}

#[derive(Deserialize)]
struct Node {
  kind: String,
  pekko: Origin,
  status: Status,
  cases: Option<Cases>,
  rust: Option<Port>,
}

#[derive(Deserialize)]
struct Origin {
  module: String,
}

#[derive(Deserialize)]
struct Cases {
  passing: Option<u32>,
}

#[derive(Deserialize)]
struct Port {
  #[serde(rename = "crate")]
  package: Option<String>,
}

#[derive(Deserialize)]
struct Manifest {
  package: Package,
}

#[derive(Deserialize)]
struct Package {
  name: String,
}

#[derive(Deserialize)]
struct ExamplesManifest {
  #[serde(default)]
  example: Vec<Example>,
}

#[derive(Deserialize)]
struct Example {
  path: String,
}

/// `files` holds the paths, relative to `root`, that may be read.
pub(super) fn read(root: &Path, files: &BTreeSet<String>) -> Result<Sources, String> {
  Ok(Sources {
    crates: crates(root, files)?,
    suites: suites(root)?,
    specs: specs(root, files)?,
    lean_targets: lean_targets(root, files)?,
    examples: examples(root)?,
  })
}

fn text(root: &Path, path: &str) -> Result<String, String> {
  fs::read_to_string(root.join(path)).map_err(|e| format!("{path}: {e}"))
}

fn crates(root: &Path, files: &BTreeSet<String>) -> Result<Vec<Crate>, String> {
  let mut crates = Vec::new();
  for path in files {
    let ["crates", group, role, "Cargo.toml"] = path.split('/').collect::<Vec<_>>()[..] else { continue };
    let manifest: Manifest = toml::from_str(&text(root, path)?).map_err(|e| format!("{path}: {e}"))?;
    crates.push(Crate { group: group.to_owned(), role: role.to_owned(), package: manifest.package.name });
  }
  if crates.is_empty() {
    return Err("crates/: no crate at crates/<group>/<role>/Cargo.toml".to_owned());
  }
  Ok(crates)
}

/// Fixtures support other suites and hold no cases, so they do not count as suites.
fn suites(root: &Path) -> Result<Vec<Suite>, String> {
  // The ledger is larger than the default budget against hostile documents allows.
  let options = serde_saphyr::options! { budget: None };
  let ledger: Ledger =
    serde_saphyr::from_str_with_options(&text(root, LEDGER)?, options).map_err(|e| format!("{LEDGER}: {e}"))?;
  let tests = ledger.nodes.into_iter().filter(|node| node.kind == "test");
  Ok(
    tests
      .map(|node| Suite {
        module: node.pekko.module,
        status: node.status,
        passing_cases: node.cases.and_then(|cases| cases.passing).unwrap_or(0),
        package: node.rust.and_then(|port| port.package),
      })
      .collect(),
  )
}

fn specs(root: &Path, files: &BTreeSet<String>) -> Result<Vec<Spec>, String> {
  let mut specs = Vec::new();
  for path in files.iter().filter(|path| path.ends_with(".qnt")) {
    let Some(group) = crate_group(path) else { continue };
    let interface = header(&text(root, path)?).0 == Declared::Kind(Kind::Interface);
    specs.push(Spec { group: group.to_owned(), interface });
  }
  Ok(specs)
}

fn lean_targets(root: &Path, files: &BTreeSet<String>) -> Result<Vec<LeanTarget>, String> {
  let mut targets = Vec::new();
  for path in files {
    let Some(name) = path.strip_prefix(LEAN_TARGETS).and_then(|file| file.strip_suffix(".json")) else { continue };
    let target = parse_lean_target(path, name, &text(root, path)?)?;
    if files.iter().any(|file| file.starts_with(LEAN_PRODUCT) && target_owns_lean_file(&target, file)) {
      let groups = target.rust_paths.iter().filter_map(|path| crate_group(path)).map(str::to_owned).collect();
      targets.push(LeanTarget { name: name.to_owned(), groups });
    }
  }
  Ok(targets)
}

/// Cargo runs only the examples that the manifest names, because it sets `autoexamples = false`.
fn examples(root: &Path) -> Result<Vec<String>, String> {
  let manifest: ExamplesManifest = toml::from_str(&text(root, EXAMPLES)?).map_err(|e| format!("{EXAMPLES}: {e}"))?;
  let area = |example: Example| {
    let below = example.path.strip_prefix("examples/").and_then(|path| path.rsplit_once('/'));
    below.map(|(area, _)| area.to_owned()).ok_or(format!("{EXAMPLES}: {} is in no area", example.path))
  };
  manifest.example.into_iter().map(area).collect()
}

/// `<group>` of a path at `crates/<group>/...`.
fn crate_group(path: &str) -> Option<&str> {
  path.strip_prefix("crates/")?.split_once('/').map(|(group, _)| group)
}
