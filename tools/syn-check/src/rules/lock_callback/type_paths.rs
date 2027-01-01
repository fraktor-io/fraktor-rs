use std::collections::{BTreeMap, BTreeSet};

use syn::{ItemUse, Path, UseTree};

use super::ResolveScope;

#[cfg(test)]
#[path = "type_paths_test.rs"]
mod tests;

/// The structs, type aliases, modules and `use` imports of a file, by module,
/// so that a struct target or type alias path resolves to the declaration of
/// the file it names rather than to any declaration of the same name (#2014).
/// A declaration is identified by its module path and name within the file,
/// joined by `::` (`sinks::Shared`, `with_sink::Holder`).
#[derive(Default)]
pub(super) struct TypePaths {
  structs: BTreeSet<String>,
  aliases: BTreeSet<String>,
  modules: BTreeSet<String>,
  /// Per module, the names a `use` brings in and the candidate paths they
  /// stand for. Value- and type-namespace imports may share a name in the same
  /// module.
  uses: BTreeMap<String, BTreeMap<String, Vec<Vec<String>>>>,
}

/// How many `use` and `self`/`super` steps a resolution follows. A cycle of
/// imports does not compile; this only keeps an invalid file from looping.
const MAX_STEPS: usize = 16;

impl TypePaths {
  pub(super) fn add_module(&mut self, module: &[String]) {
    self.modules.insert(module.join("::"));
  }

  pub(super) fn add_struct(&mut self, module: &[String], name: &str) -> String {
    let id = item_id(module, name);
    self.structs.insert(id.clone());
    id
  }

  pub(super) fn add_alias(&mut self, module: &[String], name: &str) -> String {
    let id = item_id(module, name);
    self.aliases.insert(id.clone());
    id
  }

  /// Records the names `item` brings into `module`. A glob brings in names
  /// this table cannot list, and a path with a leading `::` names an external
  /// crate, so both stay unresolved.
  pub(super) fn add_use(&mut self, module: &[String], item: &ItemUse) {
    if item.leading_colon.is_some() {
      return;
    }
    let mut found = Vec::new();
    collect_use(&item.tree, &mut Vec::new(), &mut found);
    let names = self.uses.entry(module.join("::")).or_default();
    for (name, path) in found {
      let candidates = names.entry(name).or_default();
      if !candidates.contains(&path) {
        candidates.push(path);
      }
    }
  }

  /// The struct of the file that `path`, written in `scope`, names.
  pub(super) fn resolve_struct(&self, scope: &ResolveScope, path: &Path) -> Option<String> {
    self.resolve(scope, path, &self.structs)
  }

  /// The type alias of the file that `path`, written in `scope`, names.
  pub(super) fn resolve_alias(&self, scope: &ResolveScope, path: &Path) -> Option<String> {
    self.resolve(scope, path, &self.aliases)
  }

  /// The segments of `path` with its first one replaced by the path that a
  /// `use` of the same module gives it (`TimerKey` with
  /// `use crate::timer::TimerKey` is `crate::timer::TimerKey`). A path that no
  /// such `use` names stays as it is written.
  pub(super) fn written_out(&self, scope: &ResolveScope, path: &Path) -> Vec<String> {
    let segments: Vec<String> = path.segments.iter().map(|segment| segment.ident.to_string()).collect();
    let imported = segments
      .first()
      .filter(|first| path.leading_colon.is_none() && !scope.block_locals.contains_key(*first))
      .and_then(|first| self.uses.get(&scope.module.join("::"))?.get(first)?.first());
    match imported {
      | Some(imported) => imported.iter().chain(&segments[1..]).cloned().collect(),
      | None => segments,
    }
  }

  fn resolve(&self, scope: &ResolveScope, path: &Path, targets: &BTreeSet<String>) -> Option<String> {
    if path.leading_colon.is_some() {
      return None;
    }
    let segments: Vec<String> = path.segments.iter().map(|segment| segment.ident.to_string()).collect();
    let (first, rest) = segments.split_first()?;
    if let Some(local) = scope.block_locals.get(first) {
      let segment = local.as_deref()?;
      return self.resolve_in(scope.module.clone(), segment, rest, targets, 0);
    }
    self.resolve_segments(scope.module.clone(), &segments, targets, 0)
  }

  fn resolve_segments(
    &self,
    mut module: Vec<String>,
    segments: &[String],
    targets: &BTreeSet<String>,
    steps: usize,
  ) -> Option<String> {
    let (first, rest) = segments.split_first()?;
    if steps > MAX_STEPS {
      return None;
    }
    match first.as_str() {
      | "self" => self.resolve_segments(module, rest, targets, steps + 1),
      | "super" => {
        module.pop()?;
        self.resolve_segments(module, rest, targets, steps + 1)
      },
      | "crate" | "$crate" => None,
      | _ => self.resolve_in(module, first, rest, targets, steps),
    }
  }

  /// Resolves `first` and then `rest` from the items of `module`.
  fn resolve_in(
    &self,
    module: Vec<String>,
    first: &str,
    rest: &[String],
    targets: &BTreeSet<String>,
    steps: usize,
  ) -> Option<String> {
    let id = item_id(&module, first);
    if rest.is_empty() && targets.contains(&id) {
      return Some(id);
    }
    if !rest.is_empty() && self.modules.contains(&id) {
      let mut inner = module;
      inner.push(first.to_string());
      let (next, after) = rest.split_first()?;
      return self.resolve_in(inner, next, after, targets, steps);
    }
    let candidates = self.uses.get(&module.join("::"))?.get(first)?;
    for imported in candidates {
      let mut path = imported.clone();
      path.extend(rest.iter().cloned());
      if let Some(resolved) = self.resolve_segments(module.clone(), &path, targets, steps + 1) {
        return Some(resolved);
      }
    }
    None
  }
}

fn item_id(module: &[String], name: &str) -> String {
  if module.is_empty() { name.to_string() } else { format!("{}::{name}", module.join("::")) }
}

/// The names a `use` tree brings in, each with the path it stands for.
fn collect_use(tree: &UseTree, prefix: &mut Vec<String>, found: &mut Vec<(String, Vec<String>)>) {
  match tree {
    | UseTree::Path(path) => {
      prefix.push(path.ident.to_string());
      collect_use(&path.tree, prefix, found);
      prefix.pop();
    },
    | UseTree::Name(name) => {
      let name = name.ident.to_string();
      if name == "self" {
        if let Some(last) = prefix.last() {
          found.push((last.clone(), prefix.clone()));
        }
      } else {
        let mut path = prefix.clone();
        path.push(name.clone());
        found.push((name, path));
      }
    },
    | UseTree::Rename(rename) => {
      let mut path = prefix.clone();
      if rename.ident != "self" {
        path.push(rename.ident.to_string());
      }
      found.push((rename.rename.to_string(), path));
    },
    | UseTree::Group(group) => {
      for item in &group.items {
        collect_use(item, prefix, found);
      }
    },
    | UseTree::Glob(_) => {},
  }
}
