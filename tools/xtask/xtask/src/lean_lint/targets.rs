// SPDX-License-Identifier: Apache-2.0
//! Target discovery and local module DAG resolution for `tools/lean/targets/*.json` (#2129).

use std::{
  collections::{BTreeMap, BTreeSet},
  error::Error,
  fs,
  path::{Path, PathBuf},
};

use serde::Deserialize;

use super::static_lint::{mask_lean_source, parse_imports};

pub(crate) type Res<T> = Result<T, Box<dyn Error>>;

const GENERATED_STEMS: &[&str] = &["Types", "Funs", "Generated", "Judge"];

#[derive(Debug, Deserialize)]
struct RawTarget {
  #[serde(default)]
  lean_paths:  Vec<String>,
  #[serde(default)]
  axioms_file: Option<String>,
  #[serde(default)]
  src_dir:     Option<String>,
  #[serde(default)]
  roots:       Option<Vec<String>>,
  #[serde(default)]
  extract:     Option<RawExtract>,
}

#[derive(Debug, Deserialize)]
struct RawExtract {
  #[serde(default)]
  generated_files: Vec<RawGeneratedFile>,
}

#[derive(Debug, Deserialize)]
struct RawGeneratedFile {
  committed: String,
}

#[derive(Clone, Debug)]
pub(crate) struct LeanTarget {
  pub(crate) name:            String,
  pub(crate) lean_paths:      Vec<String>,
  pub(crate) axioms_file:     Option<String>,
  pub(crate) src_dir:         Option<String>,
  pub(crate) roots:           Vec<String>,
  pub(crate) generated_files: BTreeSet<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LocalModule {
  pub(crate) module:    String,
  pub(crate) rel_path:  String,
  pub(crate) abs_path:  PathBuf,
  pub(crate) src_root:  PathBuf,
  pub(crate) generated: bool,
  pub(crate) is_axioms: bool,
}

pub(crate) fn load_targets(root: &Path) -> Res<BTreeMap<String, LeanTarget>> {
  let targets_dir = root.join("tools/lean/targets");
  if !targets_dir.is_dir() {
    return Err(format!("missing {}", targets_dir.display()).into());
  }
  let mut targets = BTreeMap::new();
  for entry in fs::read_dir(&targets_dir)? {
    let path = entry?.path();
    if path.extension().and_then(|e| e.to_str()) != Some("json") {
      continue;
    }
    let name = path.file_stem().and_then(|s| s.to_str()).ok_or("invalid target filename")?.to_string();
    let raw: RawTarget = serde_json::from_str(&fs::read_to_string(&path)?)
      .map_err(|e| format!("failed to parse {}: {e}", path.display()))?;
    let roots = raw.roots.unwrap_or_else(|| vec![name.clone()]);
    let generated_files =
      raw.extract.map(|ext| ext.generated_files.into_iter().map(|g| g.committed).collect()).unwrap_or_default();
    targets.insert(name.clone(), LeanTarget {
      name,
      lean_paths: raw.lean_paths,
      axioms_file: raw.axioms_file,
      src_dir: raw.src_dir,
      roots,
      generated_files,
    });
  }
  if targets.is_empty() {
    return Err(format!("{}: no target JSON files found", targets_dir.display()).into());
  }
  Ok(targets)
}

pub(crate) fn resolve_requested<'a>(
  all: &'a BTreeMap<String, LeanTarget>,
  names: &[String],
) -> Res<Vec<&'a LeanTarget>> {
  if names.is_empty() {
    return Err("at least one Lean target name is required (see tools/lean/targets/<Name>.json)".into());
  }
  let mut resolved = Vec::with_capacity(names.len());
  let mut seen = BTreeSet::new();
  for name in names {
    let target =
      all.get(name).ok_or_else(|| format!("unknown Lean target `{name}`: no tools/lean/targets/{name}.json"))?;
    if seen.insert(name.as_str()) {
      resolved.push(target);
    }
  }
  Ok(resolved)
}

fn discover_lean_files(lean_root: &Path) -> Res<Vec<PathBuf>> {
  let mut out = Vec::new();
  let mut stack = vec![lean_root.to_path_buf()];
  while let Some(dir) = stack.pop() {
    for entry in fs::read_dir(&dir)? {
      let path = entry?.path();
      let Some(name) = path.file_name().and_then(|n| n.to_str()) else { continue };
      if path.is_dir() {
        if matches!(name, ".lake" | ".aeneas") {
          continue;
        }
        stack.push(path);
      } else if name.ends_with(".lean") && !name.ends_with("_Template.lean") && name != "lakefile.lean" {
        out.push(path);
      }
    }
  }
  out.sort();
  Ok(out)
}

fn build_module_index(root: &Path, all_targets: &BTreeMap<String, LeanTarget>) -> Res<BTreeMap<String, LocalModule>> {
  let lean_root = root.join("tools/lean");
  let mut generated_set = BTreeSet::new();
  let mut src_bases = Vec::new();
  for target in all_targets.values() {
    generated_set.extend(target.generated_files.iter().cloned());
    if let Some(src_dir) = target.src_dir.as_deref().filter(|s| !s.is_empty() && *s != ".") {
      let base = lean_root.join(src_dir);
      if base.is_dir() && !src_bases.contains(&base) {
        src_bases.push(base);
      }
    }
  }
  if !src_bases.contains(&lean_root) {
    src_bases.push(lean_root.clone());
  }
  src_bases.sort_by(|a, b| b.components().count().cmp(&a.components().count()).then(a.cmp(b)));

  let mut modules = BTreeMap::new();
  for abs_path in discover_lean_files(&lean_root)? {
    let rel_path = abs_path.strip_prefix(root)?.to_string_lossy().replace('\\', "/");
    for base in &src_bases {
      let Ok(rel_from_base) = abs_path.strip_prefix(base) else { continue };
      let module = rel_from_base
        .with_extension("")
        .components()
        .map(|c| c.as_os_str().to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join(".");
      let stem = abs_path.file_stem().and_then(|s| s.to_str()).unwrap_or("");
      let generated = generated_set.contains(&rel_path) || GENERATED_STEMS.contains(&stem);
      modules.entry(module.clone()).or_insert(LocalModule {
        module,
        rel_path: rel_path.clone(),
        abs_path: abs_path.clone(),
        src_root: base.clone(),
        generated,
        is_axioms: false,
      });
      break;
    }
  }
  Ok(modules)
}

fn path_to_module(lean_root: &Path, target: &LeanTarget, rel_from_lean: &str) -> Option<String> {
  let abs = lean_root.join(rel_from_lean);
  let base = match target.src_dir.as_deref().filter(|s| !s.is_empty() && *s != ".") {
    | Some(dir) => lean_root.join(dir),
    | None => lean_root.to_path_buf(),
  };
  let rel = abs.strip_prefix(&base).ok()?;
  Some(
    rel
      .with_extension("")
      .components()
      .map(|c| c.as_os_str().to_string_lossy().into_owned())
      .collect::<Vec<_>>()
      .join("."),
  )
}

fn matches_glob(text: &str, pattern: &str) -> bool {
  if !pattern.contains('*') {
    return text == pattern;
  }
  let parts: Vec<&str> = pattern.split('*').collect();
  let mut cursor = 0usize;
  for (idx, part) in parts.iter().enumerate() {
    if part.is_empty() {
      continue;
    }
    if idx == 0 {
      if !text.starts_with(part) {
        return false;
      }
      cursor = part.len();
    } else if idx == parts.len() - 1 {
      if !text[cursor..].ends_with(part) {
        return false;
      }
      cursor = text.len();
    } else if let Some(pos) = text[cursor..].find(part) {
      cursor += pos + part.len();
    } else {
      return false;
    }
  }
  true
}

/// Returns all local `.lean` files declared in `lean_paths` by the requested target(s), sorted by
/// repo-relative path (including shared external sources such as `tools/lean/product/CoreTime.lean`).
pub(crate) fn target_own_files(
  root: &Path,
  all_targets: &BTreeMap<String, LeanTarget>,
  requested: &[&LeanTarget],
) -> Res<Vec<LocalModule>> {
  let modules = build_module_index(root, all_targets)?;
  let mut selected = BTreeMap::new();
  for target in requested {
    for info in modules.values() {
      if target.lean_paths.iter().any(|pat| matches_glob(&info.rel_path, pat)) {
        selected.entry(info.rel_path.clone()).or_insert_with(|| info.clone());
      }
    }
  }
  Ok(selected.into_values().collect())
}

/// Resolves the topological build DAG of local Lean modules required by `requested` targets,
/// ending with each target's `axioms_file` (when configured).
pub(crate) fn plan_target_dag(
  root: &Path,
  all_targets: &BTreeMap<String, LeanTarget>,
  requested: &[&LeanTarget],
) -> Res<Vec<LocalModule>> {
  let lean_root = root.join("tools/lean");
  let modules = build_module_index(root, all_targets)?;

  let mut seeds = Vec::new();
  let mut axioms_mods = BTreeSet::new();
  for target in requested {
    for root_mod in &target.roots {
      if !modules.contains_key(root_mod) {
        return Err(format!("target `{}` root module `{root_mod}` has no .lean file", target.name).into());
      }
      if !seeds.contains(root_mod) {
        seeds.push(root_mod.clone());
      }
    }
    if let Some(ax_rel) = target.axioms_file.as_deref() {
      let ax_mod = path_to_module(&lean_root, target, ax_rel)
        .ok_or_else(|| format!("target `{}` axioms_file `{ax_rel}` is outside src_dir", target.name))?;
      if !modules.contains_key(&ax_mod) {
        return Err(format!("target `{}` axioms module `{ax_mod}` has no .lean file", target.name).into());
      }
      axioms_mods.insert(ax_mod.clone());
      if !seeds.contains(&ax_mod) {
        seeds.push(ax_mod);
      }
    }
  }

  let mut visited = BTreeSet::new();
  let mut visiting = BTreeSet::new();
  let mut ordered = Vec::new();
  for seed in &seeds {
    visit_module(seed, &modules, &axioms_mods, &mut visiting, &mut visited, &mut ordered)?;
  }
  Ok(ordered)
}

fn visit_module(
  module: &str,
  modules: &BTreeMap<String, LocalModule>,
  axioms_mods: &BTreeSet<String>,
  visiting: &mut BTreeSet<String>,
  visited: &mut BTreeSet<String>,
  ordered: &mut Vec<LocalModule>,
) -> Res<()> {
  if visited.contains(module) {
    return Ok(());
  }
  if !visiting.insert(module.to_string()) {
    return Err(format!("cyclic local Lean import involving `{module}`").into());
  }
  let info = modules.get(module).ok_or_else(|| format!("missing local module `{module}`"))?;
  let masked = mask_lean_source(&fs::read_to_string(&info.abs_path)?);
  for (_, dep) in parse_imports(&masked) {
    if modules.contains_key(&dep) {
      visit_module(&dep, modules, axioms_mods, visiting, visited, ordered)?;
    }
  }
  visiting.remove(module);
  visited.insert(module.to_string());
  let mut item = info.clone();
  item.is_axioms = axioms_mods.contains(module);
  ordered.push(item);
  Ok(())
}

#[cfg(test)]
mod tests {
  use super::*;

  fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..").canonicalize().unwrap()
  }

  fn source_dir(target: &LeanTarget) -> PathBuf {
    match &target.src_dir {
      | Some(dir) => Path::new("tools/lean").join(dir),
      | None => PathBuf::from("tools/lean"),
    }
  }

  #[test]
  fn plans_single_target_dag_in_dependency_order() {
    let root = repo_root();
    let all = load_targets(&root).unwrap();
    let req = resolve_requested(&all, &["BidiAtopIdentity".to_string()]).unwrap();
    let dag = plan_target_dag(&root, &all, &req).unwrap();
    let names: Vec<&str> = dag.iter().map(|m| m.module.as_str()).collect();
    let pos = |m: &str| names.iter().position(|&x| x == m).unwrap_or_else(|| panic!("missing {m} in {names:?}"));
    assert!(pos("BidiAtopIdentity.Types") < pos("BidiAtopIdentity.Funs"));
    assert!(pos("BidiAtopIdentity.Funs") < pos("BidiAtopIdentity.Proofs"));
    assert!(pos("BidiAtopIdentity.Proofs") < pos("BidiAtopIdentity"));
    assert!(pos("BidiAtopIdentity.Proofs") < pos("BidiAtopIdentity.Axioms"));
    assert!(dag.iter().find(|m| m.module == "BidiAtopIdentity.Axioms").unwrap().is_axioms);
    assert!(dag.iter().find(|m| m.module == "BidiAtopIdentity.Types").unwrap().generated);
    assert!(!dag.iter().find(|m| m.module == "BidiAtopIdentity.Proofs").unwrap().generated);
  }

  #[test]
  fn plans_src_dir_and_explicit_roots_and_depends_on() {
    let root = repo_root();
    let all = load_targets(&root).unwrap();

    let ledger = resolve_requested(&all, &["LedgerDomain".to_string()]).unwrap();
    let ledger_dag = plan_target_dag(&root, &all, &ledger).unwrap();
    assert!(ledger_dag
      .iter()
      .filter(|m| m.module.starts_with("LedgerDomain"))
      .all(|m| m.src_root.ends_with(source_dir(&all["LedgerDomain"]))));
    assert!(ledger_dag.iter().any(|m| m.module == "LedgerDomain.Axioms" && m.is_axioms));

    let dlw = resolve_requested(&all, &["DeadLetterWarningSubscription".to_string()]).unwrap();
    let dlw_dag = plan_target_dag(&root, &all, &dlw).unwrap();
    assert!(dlw_dag.iter().any(|m| m.module == "DeadLetterWarningSubscription.Axioms" && m.is_axioms));

    let addr = resolve_requested(&all, &["Address".to_string()]).unwrap();
    let addr_dag = plan_target_dag(&root, &all, &addr).unwrap();
    let names: Vec<&str> = addr_dag.iter().map(|m| m.module.as_str()).collect();
    assert!(names.iter().any(|n| n.starts_with("RestartHistory")), "expected transitive dep in {names:?}");
  }

  #[test]
  fn target_own_files_includes_declared_external_sources() {
    let root = repo_root();
    let all = load_targets(&root).unwrap();
    let req = resolve_requested(&all, &["BoundedPushWait".to_string()]).unwrap();
    let files = target_own_files(&root, &all, &req).unwrap();
    let rels: Vec<&str> = files.iter().map(|m| m.rel_path.as_str()).collect();
    let dir = source_dir(&all["BoundedPushWait"]);
    for file in ["CoreTime.lean", "BoundedPushWait.lean", "BoundedPushWait/Proofs.lean"] {
      let path = dir.join(file);
      assert!(rels.contains(&path.to_str().unwrap()), "expected {} in {rels:?}", path.display());
    }
  }

  #[test]
  fn rejects_unknown_target() {
    let root = repo_root();
    let all = load_targets(&root).unwrap();
    let err = resolve_requested(&all, &["NoSuchTarget".to_string()]).unwrap_err().to_string();
    assert!(err.contains("NoSuchTarget"));
  }
}
