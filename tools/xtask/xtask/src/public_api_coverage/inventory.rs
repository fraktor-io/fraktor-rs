// SPDX-License-Identifier: Apache-2.0
//! AST public API inventory collection via `tools/syn-check`'s `pub_api_list` binary.
use std::{
  collections::{BTreeMap, BTreeSet},
  env, fs,
  path::{Path, PathBuf},
  process::Command,
};

use crate::workspace_crates::{missing_crates, WorkspaceCrate};

pub(super) type Inventory = BTreeMap<String, Vec<(String, u64)>>;

fn syn_check_manifest(root: &Path) -> PathBuf {
  let own = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../syn-check/Cargo.toml");
  if own.is_file() {
    own
  } else {
    root.join("tools/syn-check/Cargo.toml")
  }
}

fn discover_crate_dirs(root: &Path, product_crates: &[WorkspaceCrate]) -> Result<Vec<String>, String> {
  let mut crates = Vec::new();
  let mut visited = BTreeSet::new();
  for krate in product_crates {
    let crate_dir = root.join(&krate.rel_dir);
    let manifest = crate_dir.join("Cargo.toml");
    let text = fs::read_to_string(&manifest).map_err(|e| format!("{}: {e}", manifest.display()))?;
    let parsed: toml::Value = toml::from_str(&text).map_err(|e| format!("{}: {e}", manifest.display()))?;
    if let Some(lib) = parsed.get("lib").and_then(toml::Value::as_table) {
      let path = lib.get("path").and_then(toml::Value::as_str).unwrap_or("src/lib.rs");
      if path != "src/lib.rs" || lib.contains_key("name") {
        return Err(format!("{}: add custom library root support to pub_api_list", manifest.display()));
      }
    }
    if !crate_dir.join("src/lib.rs").is_file() {
      return Err(format!("{}/src/lib.rs: missing library root", krate.rel_dir));
    }
    visited.insert(krate.name.clone());
    crates.push(krate.rel_dir.clone());
  }
  let missed = missing_crates(product_crates, &visited);
  if !missed.is_empty() {
    return Err(format!("missed workspace crate(s): {}", missed.join(", ")));
  }
  if crates.is_empty() {
    return Err("no crate library roots found under crates/".into());
  }
  Ok(crates)
}

pub(super) fn collect_inventory(root: &Path, product_crates: &[WorkspaceCrate]) -> Result<Inventory, String> {
  let crates = discover_crate_dirs(root, product_crates)?;
  let output = if let Ok(bin) = env::var("FRAKTOR_PUB_API_LIST_BIN") {
    Command::new(bin)
      .arg("--locations")
      .args(&crates)
      .current_dir(root)
      .output()
      .map_err(|e| format!("pub_api_list: {e}"))?
  } else {
    let manifest = syn_check_manifest(root);
    let cargo = env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    Command::new(cargo)
      .args(["run", "--quiet", "--locked", "--manifest-path"])
      .arg(&manifest)
      .args(["--bin", "pub_api_list", "--", "--locations"])
      .args(&crates)
      .current_dir(root)
      .output()
      .map_err(|e| format!("pub_api_list: {e}"))?
  };
  if !output.status.success() {
    let code = output.status.code().map_or_else(|| "signal".to_string(), |c| c.to_string());
    let stderr = String::from_utf8_lossy(&output.stderr);
    return Err(format!("pub_api_list failed with exit {code}:\n{}", stderr.trim()));
  }
  let by_crate: BTreeMap<String, BTreeMap<String, Vec<(String, u64)>>> =
    serde_json::from_slice(&output.stdout).map_err(|e| format!("pub_api_list JSON: {e}"))?;
  let mut inventory = Inventory::new();
  for items in by_crate.into_values() {
    for (api, locations) in items {
      inventory.entry(api).or_default().extend(locations);
    }
  }
  Ok(inventory)
}
