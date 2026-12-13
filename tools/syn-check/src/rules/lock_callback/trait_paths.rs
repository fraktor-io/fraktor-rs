use std::collections::{BTreeMap, BTreeSet};

use syn::{ItemUse, Path, UseTree};

use super::ResolveScope;

/// The traits, modules and `use` imports of a file, by module, so that a trait
/// bound is resolved to the trait of the file it names rather than to any
/// trait of the same name (#2007). A trait is identified by its module path
/// and name within the file, joined by `::` (`closures::Callback`).
#[derive(Default)]
pub(super) struct TraitPaths {
  /// Per trait, the scope that declares it and the paths of its supertraits
  /// as written.
  traits: BTreeMap<String, (ResolveScope, Vec<Path>)>,
  modules: BTreeSet<String>,
  /// Per module, the names a `use` brings in and the paths they stand for.
  uses: BTreeMap<String, BTreeMap<String, Vec<String>>>,
}

/// How many `use` and `self`/`super` steps a resolution follows. A cycle of
/// imports does not compile; this only keeps an invalid file from looping.
const MAX_STEPS: usize = 16;

impl TraitPaths {
  pub(super) fn add_module(&mut self, module: &[String]) {
    self.modules.insert(module.join("::"));
  }

  pub(super) fn add_trait(&mut self, scope: ResolveScope, name: &str, supertraits: Vec<Path>) {
    self.traits.insert(item_id(&scope.module, name), (scope, supertraits));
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
      names.insert(name, path);
    }
  }

  /// The trait of the file that `path`, written in `scope`, names, if the
  /// file declares it and the path resolves to it through its modules,
  /// block-local `mod` bindings, `self`, `super` and `use`. `None` for a trait
  /// of another file or crate, a path through `crate` or leading `::`, a name
  /// shadowed by a block-local `use`, or a name a glob import brings in.
  pub(super) fn resolve(&self, scope: &ResolveScope, path: &Path) -> Option<String> {
    if path.leading_colon.is_some() {
      return None;
    }
    let segments: Vec<String> = path.segments.iter().map(|segment| segment.ident.to_string()).collect();
    let (first, rest) = segments.split_first()?;
    if let Some(local) = scope.block_locals.get(first) {
      let segment = local.as_deref()?;
      return self.resolve_in(scope.module.clone(), segment, rest, 0);
    }
    self.resolve_segments(scope.module.clone(), &segments, 0)
  }

  /// The supertraits of the trait `id`, each as the last segment of its path
  /// and, when it is a trait of the file, its identity.
  pub(super) fn supertraits(&self, id: &str) -> Vec<(String, Option<String>)> {
    let Some((scope, supertraits)) = self.traits.get(id) else {
      return Vec::new();
    };
    supertraits
      .iter()
      .filter_map(|path| {
        let name = path.segments.last()?.ident.to_string();
        Some((name, self.resolve(scope, path)))
      })
      .collect()
  }

  fn resolve_segments(&self, mut module: Vec<String>, segments: &[String], steps: usize) -> Option<String> {
    let (first, rest) = segments.split_first()?;
    if steps > MAX_STEPS {
      return None;
    }
    match first.as_str() {
      | "self" => self.resolve_segments(module, rest, steps + 1),
      | "super" => {
        module.pop()?;
        self.resolve_segments(module, rest, steps + 1)
      },
      | "crate" | "$crate" => None,
      | _ => self.resolve_in(module, first, rest, steps),
    }
  }

  /// Resolves `first` and then `rest` from the items of `module`.
  fn resolve_in(&self, module: Vec<String>, first: &str, rest: &[String], steps: usize) -> Option<String> {
    let id = item_id(&module, first);
    if rest.is_empty() && self.traits.contains_key(&id) {
      return Some(id);
    }
    if !rest.is_empty() && self.modules.contains(&id) {
      let mut inner = module;
      inner.push(first.to_string());
      let (next, after) = rest.split_first()?;
      return self.resolve_in(inner, next, after, steps);
    }
    let imported = self.uses.get(&module.join("::"))?.get(first)?;
    let mut path = imported.clone();
    path.extend(rest.iter().cloned());
    self.resolve_segments(module, &path, steps + 1)
  }
}

fn item_id(module: &[String], name: &str) -> String {
  if module.is_empty() { name.to_string() } else { format!("{}::{name}", module.join("::")) }
}

/// The names `tree` brings into scope.
pub(super) fn use_names(tree: &UseTree) -> Vec<String> {
  let mut found = Vec::new();
  collect_use(tree, &mut Vec::new(), &mut found);
  found.into_iter().map(|(name, _)| name).collect()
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
