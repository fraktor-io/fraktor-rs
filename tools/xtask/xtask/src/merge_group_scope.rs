// SPDX-License-Identifier: Apache-2.0
//! `xtask merge-group-scope`: compute the fail-closed test scope for `merge_group` Stage 2 (#2070).
//!
//! Reads the changed paths between `base` and `head` and the Cargo workspace graph,
//! delegates the fail-closed decision and transitive reverse-dependency propagation to
//! `selection-scope-domain`, and prints `scope-mode` and `scope-packages`.
use std::{
  collections::{BTreeMap, BTreeSet},
  env, fs,
  fs::OpenOptions,
  io::Write,
  path::{Path, PathBuf},
  process::{Command, Stdio},
};

use selection_scope_domain::{
  is_global_scope_trigger, is_reverse_dep_closed, merge_group_scope_decision, propagate_reverse_dep, MergeGroupDiff,
  MergeGroupScope,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

const ZERO_SHA: &str = "0000000000000000000000000000000000000000";

/// Workspace crate entry: repository-relative directory and direct workspace dependencies.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CrateNode {
  pub dir:  String,
  pub deps: BTreeSet<String>,
}

/// Output of `merge-group-scope`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ScopeOutput {
  pub mode:     String,
  pub packages: Vec<String>,
}

fn read_workspace_graph(root: &Path) -> Result<BTreeMap<String, CrateNode>, String> {
  let out = Command::new("cargo")
    .current_dir(root)
    .args(["metadata", "--no-deps", "--format-version", "1", "--offline"])
    .stdin(Stdio::null())
    .output()
    .map_err(|e| format!("cargo metadata: {e}"))?;
  if !out.status.success() {
    return Err(format!("cargo metadata failed: {}", String::from_utf8_lossy(&out.stderr)));
  }
  let meta: Value = serde_json::from_slice(&out.stdout).map_err(|e| format!("metadata json: {e}"))?;
  let ws_root = PathBuf::from(meta["workspace_root"].as_str().ok_or("missing workspace_root")?);
  let pkgs = meta["packages"].as_array().ok_or("missing packages")?;
  let members: BTreeSet<String> = pkgs.iter().filter_map(|p| p["name"].as_str().map(str::to_owned)).collect();
  let mut graph = BTreeMap::new();
  for pkg in pkgs {
    let name = pkg["name"].as_str().ok_or("missing package name")?.to_owned();
    let manifest = PathBuf::from(pkg["manifest_path"].as_str().ok_or("missing manifest_path")?);
    let dir = manifest
      .parent()
      .ok_or("manifest has no parent")?
      .strip_prefix(&ws_root)
      .map_err(|e| format!("strip workspace_root: {e}"))?
      .to_str()
      .ok_or("non-utf8 crate dir")?
      .replace('\\', "/");
    let deps = pkg["dependencies"]
      .as_array()
      .into_iter()
      .flatten()
      .filter_map(|d| d["name"].as_str())
      .filter(|dep| members.contains(*dep))
      .map(str::to_owned)
      .collect();
    graph.insert(name, CrateNode { dir, deps });
  }
  Ok(graph)
}

fn read_git_diff_paths(root: &Path, base: &str, head: &str) -> Result<Vec<String>, String> {
  if base.is_empty() || head.is_empty() || base == ZERO_SHA || head == ZERO_SHA {
    return Err("missing or zero base/head sha".into());
  }
  let out = Command::new("git")
    .current_dir(root)
    .args(["diff", "--name-only", "-z", "--no-renames", base, head, "--"])
    .stdin(Stdio::null())
    .output()
    .map_err(|e| format!("git diff: {e}"))?;
  if !out.status.success() {
    return Err(format!("git diff failed: {}", String::from_utf8_lossy(&out.stderr)));
  }
  let text = String::from_utf8(out.stdout).map_err(|e| format!("git diff utf8: {e}"))?;
  Ok(text.split('\0').filter(|p| !p.is_empty()).map(str::to_owned).collect())
}

fn path_in_dir(path: &str, dir: &str) -> bool {
  path == dir || path.strip_prefix(dir).is_some_and(|rest| rest.starts_with('/'))
}

/// Pure resolution of affected crates + transitive reverse dependents given paths and graph.
pub fn resolve_scope(
  paths: Option<&[String]>,
  graph: Option<&BTreeMap<String, CrateNode>>,
) -> ScopeOutput {
  let (Some(paths), Some(graph)) = (paths, graph) else {
    let scope = merge_group_scope_decision(MergeGroupDiff {
      diff_readable:   false,
      has_changes:     false,
      all_crate_paths: false,
    });
    return ScopeOutput { mode: scope.code().to_owned(), packages: Vec::new() };
  };
  let mut touched = BTreeSet::new();
  let mut all_crate_paths = true;
  for path in paths {
    if is_global_scope_trigger(path) {
      all_crate_paths = false;
      break;
    }
    let owner = graph
      .iter()
      .find(|(_, node)| node.dir.starts_with("crates/") && path_in_dir(path, &node.dir))
      .map(|(name, _)| name.clone());
    match owner {
      | Some(pkg) => {
        touched.insert(pkg);
        // Cross-crate test fixture reader (#1960): fraktor-actor/tests/*.json is read by fraktor-actor-kernel.
        if path.starts_with("crates/fraktor-actor/tests/")
          && path.ends_with(".json")
          && graph.contains_key("fraktor-actor-kernel")
        {
          touched.insert("fraktor-actor-kernel".to_owned());
        }
      },
      | None => {
        all_crate_paths = false;
        break;
      },
    }
  }
  let decision = merge_group_scope_decision(MergeGroupDiff {
    diff_readable: true,
    has_changes: !paths.is_empty(),
    all_crate_paths,
  });
  if decision == MergeGroupScope::FullWorkspace {
    return ScopeOutput { mode: decision.code().to_owned(), packages: Vec::new() };
  }
  // Compute transitive reverse-dependency closure using the verified domain step.
  let mut selected: BTreeMap<String, bool> =
    graph.keys().map(|name| (name.clone(), touched.contains(name))).collect();
  loop {
    let mut changed = false;
    let snapshot = selected.clone();
    for (pkg, node) in graph {
      let mut cur = snapshot[pkg];
      for dep in &node.deps {
        if let Some(&dep_sel) = snapshot.get(dep) {
          cur = propagate_reverse_dep(cur, dep_sel);
        }
      }
      if cur != selected[pkg] {
        selected.insert(pkg.clone(), cur);
        changed = true;
      }
    }
    if !changed {
      break;
    }
  }
  // Verify reverse-dependency closure invariant on every edge before returning.
  debug_assert!(graph.iter().all(|(pkg, node)| {
    node.deps.iter().all(|dep| is_reverse_dep_closed(selected[pkg], selected.get(dep).copied().unwrap_or(false)))
  }));
  let packages: Vec<String> = selected.into_iter().filter_map(|(k, v)| v.then_some(k)).collect();
  ScopeOutput { mode: decision.code().to_owned(), packages }
}

pub fn execute(args: &[String]) -> Result<(), String> {
  let mut root = env::current_dir().map_err(|e| format!("current_dir: {e}"))?;
  let mut base: Option<String> = None;
  let mut head: Option<String> = None;
  let mut from_paths: Option<Vec<String>> = None;
  let mut graph_json: Option<PathBuf> = None;
  let mut github_output: Option<PathBuf> = None;
  let mut as_json = false;

  let mut i = 0;
  while i < args.len() {
    match args[i].as_str() {
      | "--root" => {
        i += 1;
        root = PathBuf::from(args.get(i).ok_or("--root requires a value")?);
      },
      | "--base" => {
        i += 1;
        base = Some(args.get(i).ok_or("--base requires a value")?.clone());
      },
      | "--head" => {
        i += 1;
        head = Some(args.get(i).ok_or("--head requires a value")?.clone());
      },
      | "--from-paths" => {
        i += 1;
        let raw = args.get(i).ok_or("--from-paths requires a value")?;
        from_paths = Some(
          raw.split(',').map(str::trim).filter(|s| !s.is_empty()).map(str::to_owned).collect(),
        );
      },
      | "--graph-json" => {
        i += 1;
        graph_json = Some(PathBuf::from(args.get(i).ok_or("--graph-json requires a value")?));
      },
      | "--github-output" => {
        i += 1;
        github_output = Some(PathBuf::from(args.get(i).ok_or("--github-output requires a value")?));
      },
      | "--json" => as_json = true,
      | other => return Err(format!("unknown merge-group-scope option: {other}")),
    }
    i += 1;
  }

  let graph = match graph_json {
    | Some(path) => fs::read_to_string(&path)
      .ok()
      .and_then(|text| serde_json::from_str::<BTreeMap<String, CrateNode>>(&text).ok()),
    | None => read_workspace_graph(&root).ok(),
  };

  let paths = match from_paths {
    | Some(p) => Some(p),
    | None => match (base.as_deref(), head.as_deref()) {
      | (Some(b), Some(h)) => read_git_diff_paths(&root, b, h).ok(),
      | _ => None,
    },
  };

  let output = resolve_scope(paths.as_deref(), graph.as_ref());
  let pkg_csv = output.packages.join(",");

  if let Some(dest) = github_output {
    let mut file = OpenOptions::new()
      .create(true)
      .append(true)
      .open(&dest)
      .map_err(|e| format!("open {}: {e}", dest.display()))?;
    writeln!(file, "scope-mode={}", output.mode).map_err(|e| format!("write github output: {e}"))?;
    writeln!(file, "scope-packages={pkg_csv}").map_err(|e| format!("write github output: {e}"))?;
  }

  if as_json {
    println!("{}", serde_json::to_string(&output).map_err(|e| format!("json: {e}"))?);
  } else {
    println!("scope-mode={}", output.mode);
    println!("scope-packages={pkg_csv}");
  }
  Ok(())
}
