// SPDX-License-Identifier: Apache-2.0

//! Reachability walk that emits canonical public API items from a `ModuleGraph`.

use std::collections::BTreeSet;

use super::{ApiLocations, ModuleData, ModuleGraph, PubItem, PubUse, UseKind, format};

pub(crate) fn emit_public_items(graph: &ModuleGraph, root_id: usize) -> ApiLocations {
  let mut out = graph.macro_exports.clone();
  let mut walk = Walk { visited: BTreeSet::new(), on_path: Vec::new() };
  let root_prefix = vec![graph.crate_name.clone()];
  walk_module(graph, root_id, &root_prefix, &mut walk, &mut out);
  out
}

/// The state of one walk from the crate root.
struct Walk {
  /// The modules already walked, with the path they were walked under.
  visited: BTreeSet<(usize, Vec<String>)>,
  /// The modules being walked, outermost first. A module that re-exports
  /// itself or an ancestor (`pub use crate::a as again`, `pub use super::*`)
  /// would otherwise be walked under ever longer paths.
  on_path: Vec<usize>,
}

fn record(out: &mut ApiLocations, api: String, module: &ModuleData, line: usize) {
  out.entry(api).or_default().insert((module.file.clone(), line));
}

fn walk_module(graph: &ModuleGraph, mod_id: usize, prefix: &[String], walk: &mut Walk, out: &mut ApiLocations) {
  if !walk.visited.insert((mod_id, prefix.to_vec())) {
    return;
  }
  let module = &graph.modules[mod_id];

  for item in &module.pub_items {
    emit_item(graph, mod_id, prefix, &item.name, item, out);
  }
  if walk.on_path.contains(&mod_id) {
    return;
  }
  walk.on_path.push(mod_id);

  for edge in &module.submodules {
    if !edge.is_pub {
      continue;
    }
    let mut child_prefix = prefix.to_vec();
    child_prefix.push(edge.name.clone());
    record(out, format!("pub mod {}", child_prefix.join("::")), module, edge.line);
    walk_module(graph, edge.target, &child_prefix, walk, out);
  }

  for pub_use in &module.pub_uses {
    let mut active_reexports = BTreeSet::new();
    emit_pub_use(graph, mod_id, prefix, pub_use, walk, &mut active_reexports, out);
  }
  walk.on_path.pop();
}

fn emit_item(
  graph: &ModuleGraph,
  defining_mod_id: usize,
  prefix: &[String],
  exported_name: &str,
  item: &PubItem,
  out: &mut ApiLocations,
) {
  let full_name = format!("{}::{exported_name}", prefix.join("::"));
  let defining_module = &graph.modules[defining_mod_id];
  record(out, format!("{} {full_name}{}", item.kind_prefix, item.suffix), defining_module, item.line);

  for member in &item.members {
    let api = format!("{} {full_name}::{}{}", member.kind_prefix, member.member_name, member.suffix);
    record(out, api, defining_module, member.line);
  }

  // An inherent impl may sit in any module of the crate. One outside the
  // defining module is taken only when no other type has the same name.
  let impl_key = inherent_impl_key(item);
  let name_is_unique = graph.type_name_counts.get(&impl_key) == Some(&1);
  for (mod_id, module) in graph.modules.iter().enumerate() {
    if mod_id != defining_mod_id && !name_is_unique {
      continue;
    }
    for member in module.inherent_impls.get(&impl_key).into_iter().flatten() {
      let api = format!("{} {full_name}::{}{}", member.kind_prefix, member.member_name, member.suffix);
      record(out, api, module, member.line);
    }
  }
}

fn inherent_impl_key(item: &PubItem) -> String {
  if item.kind_prefix.ends_with(" trait") { format::dyn_impl_key(&item.name) } else { item.name.clone() }
}

fn emit_pub_use(
  graph: &ModuleGraph,
  mod_id: usize,
  prefix: &[String],
  pub_use: &PubUse,
  walk: &mut Walk,
  active_reexports: &mut BTreeSet<(usize, Vec<String>)>,
  out: &mut ApiLocations,
) {
  let key = (mod_id, pub_use.segments.clone());
  if !active_reexports.insert(key.clone()) {
    return;
  }
  let resolved = resolve_segments(graph, mod_id, &pub_use.segments);
  let target_modules = resolved.as_ref().and_then(|segs| graph.by_path.get(segs));
  let module = &graph.modules[mod_id];
  match &pub_use.kind {
    | UseKind::Glob => {
      if let Some(targets) = target_modules {
        for &target in targets {
          walk_module(graph, target, prefix, walk, out);
        }
      } else {
        let api = format!("pub use {}::* = {}::*", prefix.join("::"), pub_use.segments.join("::"));
        record(out, api, module, pub_use.line);
      }
    },
    | UseKind::Single { alias } => {
      if let Some(targets) = target_modules {
        let mut child_prefix = prefix.to_vec();
        child_prefix.push(alias.clone());
        record(out, format!("pub mod {}", child_prefix.join("::")), module, pub_use.line);
        for &target in targets {
          walk_module(graph, target, &child_prefix, walk, out);
        }
      } else if !resolved
        .is_some_and(|segments| emit_named_item(graph, &segments, prefix, alias, walk, active_reexports, out))
      {
        let api = format!("pub use {}::{alias} = {}", prefix.join("::"), pub_use.segments.join("::"));
        record(out, api, module, pub_use.line);
      }
    },
  }
  active_reexports.remove(&key);
}

fn emit_named_item(
  graph: &ModuleGraph,
  segments: &[String],
  prefix: &[String],
  alias: &str,
  walk: &mut Walk,
  active_reexports: &mut BTreeSet<(usize, Vec<String>)>,
  out: &mut ApiLocations,
) -> bool {
  let Some((name, parent)) = segments.split_last() else { return false };
  let mut found = false;
  for &target in graph.by_path.get(parent).into_iter().flatten() {
    let module = &graph.modules[target];
    for item in module.pub_items.iter().filter(|item| item.name == *name) {
      emit_item(graph, target, prefix, alias, item, out);
      found = true;
    }
    for reexport in module.pub_uses.iter().filter(|u| matches!(&u.kind, UseKind::Single { alias } if alias == name)) {
      let nested = PubUse {
        segments: reexport.segments.clone(),
        kind: UseKind::Single { alias: alias.to_string() },
        line: reexport.line,
      };
      emit_pub_use(graph, target, prefix, &nested, walk, active_reexports, out);
      found = true;
    }
  }
  found
}

fn resolve_segments(graph: &ModuleGraph, mod_id: usize, segments: &[String]) -> Option<Vec<String>> {
  if segments.is_empty() {
    return None;
  }
  let mut base = match segments[0].as_str() {
    | "crate" => vec![graph.crate_name.clone()],
    | "self" => graph.modules[mod_id].path.clone(),
    | "super" => {
      let mut p = graph.modules[mod_id].path.clone();
      if p.len() > 1 {
        p.pop();
      }
      p
    },
    | first => {
      let mut local = graph.modules[mod_id].path.clone();
      local.push(first.to_string());
      if is_known_prefix(graph, &local) {
        let mut out = graph.modules[mod_id].path.clone();
        out.extend(segments.iter().cloned());
        return Some(out);
      }
      return None;
    },
  };

  for seg in &segments[1..] {
    if seg == "super" {
      if base.len() > 1 {
        base.pop();
      }
    } else if seg != "self" {
      base.push(seg.clone());
    }
  }
  Some(base)
}

fn is_known_prefix(graph: &ModuleGraph, candidate: &[String]) -> bool {
  if graph.by_path.contains_key(candidate) {
    return true;
  }
  if candidate.len() >= 2
    && let Some(parent_ids) = graph.by_path.get(&candidate[..candidate.len() - 1])
  {
    let name = &candidate[candidate.len() - 1];
    return parent_ids.iter().map(|&id| &graph.modules[id]).any(|module| {
      module.pub_items.iter().any(|i| i.name == *name)
        || module.pub_uses.iter().any(|u| matches!(&u.kind, UseKind::Single { alias } if alias == name))
    });
  }
  false
}
