// SPDX-License-Identifier: Apache-2.0
//! The actions that `any { .. }` offers, and whose action a trace names in `mbt::actionTaken`.

use std::collections::BTreeSet;

use check_domain::qnt_coverage::names_mutant;

use super::{
  alternatives::Part,
  scope::{ModuleId, Scopes},
};

/// An action by its name and the module that declares it. The name goes first for the report order.
pub(super) type ActionId<'a> = (&'a str, ModuleId);

/// The actions that the blocks of each module offer, by [`ModuleId`].
pub(super) struct Offers<'a> {
  by_module: Vec<BTreeSet<ActionId<'a>>>,
}

impl<'a> Offers<'a> {
  pub(super) fn new(scopes: &Scopes<'a>) -> Self {
    let by_module = scopes.ids().map(|id| {
      let owners = scopes.module(id).alternatives.iter().map(|alternative| (alternative.owner.as_str(), id));
      leaves(scopes, owners.filter(|(owner, _)| !is_mutant(owner)))
    });
    Self { by_module: by_module.collect() }
  }

  /// The actions of the spec. The blocks of an import that no block of the spec names count only
  /// when the spec offers nothing, because a spec with its own step does not run the imported one.
  pub(super) fn of_spec(&self, own: usize) -> BTreeSet<ActionId<'a>> {
    let (spec, imports) = self.by_module.split_at(own);
    let offered: BTreeSet<_> = spec.iter().flatten().copied().collect();
    if offered.is_empty() {
      imports.iter().flatten().copied().collect()
    } else {
      offered
    }
  }

  /// The actions that a trace of the module `main` calls `name`.
  ///
  /// Quint records the name without its module. When `main` offers several actions with the name,
  /// the trace does not tell them apart, and all of them count.
  pub(super) fn named(&self, scopes: &Scopes<'_>, main: Option<&str>, name: &str) -> BTreeSet<ActionId<'a>> {
    let offered = |id: ModuleId| self.by_module[id].iter().filter(|action| action.0 == name).copied();
    let runs = scopes.mains(main).into_iter();
    // A module without such an action runs the step of a module that it imports.
    let nearest = runs.flat_map(|main| scopes.nearest(main, |id| offered(id).next().is_some()));
    nearest.flat_map(offered).collect()
  }
}

fn is_mutant(name: &str) -> bool {
  names_mutant(name.as_bytes())
}

/// The actions that the blocks of `owners` offer. One that itself chooses between named actions
/// gives way to those actions, because Quint records the chosen one.
fn leaves<'a>(scopes: &Scopes<'a>, owners: impl Iterator<Item = ActionId<'a>>) -> BTreeSet<ActionId<'a>> {
  let mut pending: Vec<_> = owners.flat_map(|owner| choices(scopes, owner)).collect();
  let mut visited = BTreeSet::new();
  let mut found = BTreeSet::new();
  while let Some(action) = pending.pop() {
    if is_mutant(action.0) || !visited.insert(action) {
      continue;
    }
    let chosen = choices(scopes, action);
    if chosen.is_empty() {
      found.insert(action);
    }
    pending.extend(chosen);
  }
  found
}

/// The actions that the alternatives in the blocks of `action` can run first.
fn choices<'a>(scopes: &Scopes<'a>, (owner, id): ActionId<'a>) -> Vec<ActionId<'a>> {
  let mut found = Vec::new();
  for alternative in scopes.module(id).alternatives.iter().filter(|alternative| alternative.owner == owner) {
    add_first(scopes, id, &alternative.parts, &mut found);
  }
  found
}

/// Adds the actions that `parts` can run first, and tells whether they always run one.
///
/// Quint records the first action that runs. An action after a conditional is the first one only
/// when a branch has none.
fn add_first<'a>(scopes: &Scopes<'a>, id: ModuleId, parts: &'a [Part], found: &mut Vec<ActionId<'a>>) -> bool {
  parts.iter().any(|part| match part {
    | Part::Name(path) => {
      let action = path.last().and_then(|name| Some((name.as_str(), scopes.action_named(id, path)?)));
      found.extend(action);
      action.is_some()
    },
    | Part::Branches(branches) => {
      // Counting visits every branch, where `all` would stop at the first one without an action.
      let without = branches.iter().filter(|branch| !add_first(scopes, id, branch, found)).count();
      without == 0
    },
  })
}
