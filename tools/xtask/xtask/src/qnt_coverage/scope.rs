// SPDX-License-Identifier: Apache-2.0
//! The modules of a spec with its imports, and what a name means inside each of them.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use super::source::{Import, Module, Opened, SpecSource, TypeDecl};

/// A module by its place in the list of [`Scopes`], so that two modules may declare one name.
pub(super) type ModuleId = usize;

struct Scope<'a> {
  file:   &'a str,
  module: &'a Module,
  links:  Vec<Link<'a>>,
}

/// Whether a module itself declares a name, as a type or as an action.
type Declares = fn(&Module, &str) -> bool;

/// An `import` or `export` clause with the module it names.
struct Link<'a> {
  clause: &'a Import,
  target: ModuleId,
}

impl Link<'_> {
  fn opens(&self, name: &str) -> bool {
    match &self.clause.opened {
      | Opened::Nothing => false,
      | Opened::All => true,
      | Opened::One(opened) => opened == name,
    }
  }

  fn is_called(&self, name: &str) -> bool {
    self.clause.alias.as_deref().unwrap_or(&self.clause.module) == name
  }
}

pub(super) struct Scopes<'a> {
  scopes:         Vec<Scope<'a>>,
  /// The modules of the spec itself come first.
  pub(super) own: usize,
}

impl<'a> Scopes<'a> {
  /// The modules of `files`, the spec first and then everything it imports.
  pub(super) fn new(files: &[(&'a str, &'a SpecSource)]) -> Self {
    let mut scopes = Vec::new();
    for (file, source) in files {
      scopes.extend(source.modules.iter().map(|module| Scope { file, module, links: Vec::new() }));
    }
    let ids: BTreeMap<(&str, &str), ModuleId> =
      scopes.iter().enumerate().map(|(id, scope)| ((scope.file, scope.module.name.as_str()), id)).collect();
    for scope in &mut scopes {
      for clause in &scope.module.imports {
        let file = clause.file.as_deref().unwrap_or(scope.file);
        // `import X.*` may also open an instance that an earlier clause named.
        let named = || scope.links.iter().find(|link| link.is_called(&clause.module)).map(|link| link.target);
        let known = if clause.file.is_none() { named() } else { None };
        if let Some(target) = known.or_else(|| ids.get(&(file, clause.module.as_str())).copied()) {
          scope.links.push(Link { clause, target });
        }
      }
    }
    Self { scopes, own: files.first().map_or(0, |(_, source)| source.modules.len()) }
  }

  pub(super) fn module(&self, id: ModuleId) -> &'a Module {
    self.scopes[id].module
  }

  pub(super) fn ids(&self) -> std::ops::Range<ModuleId> {
    0..self.scopes.len()
  }

  /// The module that declares the type that `path` names inside the module `from`.
  pub(super) fn type_named(&self, from: ModuleId, path: &[String]) -> Option<(ModuleId, &'a TypeDecl)> {
    let id = self.declaring(from, path, |module, name| module.types.contains_key(name))?;
    Some((id, self.module(id).types.get(path.last()?)?))
  }

  /// The module that declares the action that `path` names inside the module `from`.
  pub(super) fn action_named(&self, from: ModuleId, path: &[String]) -> Option<ModuleId> {
    self.declaring(from, path, |module, name| module.actions.contains_key(name))
  }

  fn declaring(&self, from: ModuleId, path: &[String], declares: Declares) -> Option<ModuleId> {
    self.declaring_within(from, path, declares, false, self.scopes.len())
  }

  /// `budget` ends the search in a cycle of exports, which Quint rejects.
  fn declaring_within(
    &self,
    from: ModuleId,
    path: &[String],
    declares: Declares,
    outside: bool,
    budget: usize,
  ) -> Option<ModuleId> {
    let search = |link: &Link<'_>, path| self.declaring_within(link.target, path, declares, true, budget - 1);
    let links = || self.scopes[from].links.iter().filter(|link| !outside || link.clause.exported);
    match path {
      | [name] if declares(self.module(from), name) => Some(from),
      | [name] if budget > 0 => links().filter(|link| link.opens(name)).find_map(|link| search(link, path)),
      | [instance, rest @ ..] if budget > 0 => {
        let named = self.scopes[from].links.iter().filter(|link| link.is_called(instance));
        named.into_iter().find_map(|link| search(link, rest))
      },
      | _ => None,
    }
  }

  /// The modules whose variable a trace of the module `main` calls `name`.
  ///
  /// Quint writes `main::instance::x` for the variable of an instance and `x` for any other, also
  /// for one that an import declares.
  pub(super) fn vars_named(&self, main: Option<&str>, name: &str) -> BTreeSet<ModuleId> {
    let path: Vec<&str> = name.split("::").collect();
    let Some((var, instances)) = path.split_last() else { return BTreeSet::new() };
    let mains = self.mains(main);
    mains.into_iter().filter_map(|main| self.var_from(main, instances, var)).collect()
  }

  /// The module that ran. Without a known name it can be any module of the spec.
  pub(super) fn mains(&self, main: Option<&str>) -> Vec<ModuleId> {
    let own = 0..self.own;
    let stem = self.scopes.first().and_then(|scope| scope.file.rsplit('/').next()?.strip_suffix(".qnt"));
    let known = main.or(stem).and_then(|name| own.clone().find(|id| self.module(*id).name == name));
    known.map_or_else(|| own.collect(), |id| vec![id])
  }

  /// The modules closest to `from` along its clauses that `wanted` accepts, or `from` itself.
  pub(super) fn nearest(&self, from: ModuleId, wanted: impl Fn(ModuleId) -> bool) -> BTreeSet<ModuleId> {
    let mut visited = BTreeSet::from([from]);
    let mut level = visited.clone();
    while !level.is_empty() && !level.iter().any(|id| wanted(*id)) {
      let targets = level.iter().flat_map(|id| &self.scopes[*id].links).map(|link| link.target);
      level = targets.filter(|target| visited.insert(*target)).collect();
    }
    level.retain(|id| wanted(*id));
    level
  }

  fn var_from(&self, main: ModuleId, instances: &[&str], var: &str) -> Option<ModuleId> {
    let mut from = main;
    for instance in instances {
      if *instance != self.module(from).name {
        // The trace names an instance by its module or by its alias.
        let links = &self.scopes[from].links;
        let named = links.iter().find(|link| link.is_called(instance));
        from = named.or_else(|| links.iter().find(|link| link.clause.module == *instance))?.target;
      }
    }
    self.nearest_var(from, var)
  }

  /// The module that declares `var`. The clauses that open the name go first. The others follow,
  /// because a trace also shows the variables that only an imported action uses.
  fn nearest_var(&self, from: ModuleId, var: &str) -> Option<ModuleId> {
    self.nearest_var_along(from, var, |link| link.opens(var)).or_else(|| self.nearest_var_along(from, var, |_| true))
  }

  /// Searches along the clauses that `follows` accepts, from the closest one.
  fn nearest_var_along(&self, from: ModuleId, var: &str, follows: impl Fn(&Link<'_>) -> bool) -> Option<ModuleId> {
    let mut visited = BTreeSet::from([from]);
    let mut queue = VecDeque::from([from]);
    while let Some(id) = queue.pop_front() {
      if self.module(id).vars.contains_key(var) {
        return Some(id);
      }
      let targets = self.scopes[id].links.iter().filter(|link| follows(link)).map(|link| link.target);
      queue.extend(targets.filter(|target| visited.insert(*target)));
    }
    None
  }
}
