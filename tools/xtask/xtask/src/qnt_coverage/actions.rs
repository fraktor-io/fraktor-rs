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
    Self { by_module: scopes.ids().map(|id| offered_by(scopes, id)).collect() }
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

/// The actions that the blocks of the module `id` offer.
fn offered_by<'a>(scopes: &Scopes<'a>, id: ModuleId) -> BTreeSet<ActionId<'a>> {
  let choosing = scopes.module(id).actions.iter().filter(|(_, body)| body.iter().any(Part::has_any));
  let owners = choosing.map(|(name, _)| (name.as_str(), id)).filter(|(name, _)| !is_mutant(name));
  let mut called = BTreeSet::new();
  let mut by_owner = Vec::new();
  for owner in owners {
    let mut walk = Walk { scopes, running: Vec::new(), called: BTreeSet::new() };
    let mut names = walk.call(owner, Names::from([None]));
    // A run whose step is the owner shows its name when no block runs. That is no choice.
    names.remove(&Some(owner));
    walk.called.remove(&owner);
    called.extend(walk.called);
    by_owner.push((owner, names));
  }
  // An owner that another one calls counts there, where a later block can replace its choice.
  by_owner.retain(|(owner, _)| !called.contains(owner));
  by_owner.into_iter().flat_map(|(_, names)| names).flatten().collect()
}

/// The values that `mbt::actionTaken` can have at one point of a step, `None` while it is unset.
type Names<'a> = BTreeSet<Option<ActionId<'a>>>;

/// Follows `mbt::actionTaken` through a step the way the simulators of Quint 0.35.0 set it: an
/// action writes its name when none is set, and `any { .. }` clears the name before it runs an
/// alternative. So the first action of a sequence stays unless a later block replaces it.
struct Walk<'s, 'a> {
  scopes:  &'s Scopes<'a>,
  /// The actions whose bodies are being read. Quint rejects a cycle.
  running: Vec<ActionId<'a>>,
  called:  BTreeSet<ActionId<'a>>,
}

impl<'a> Walk<'_, 'a> {
  fn call(&mut self, action: ActionId<'a>, mut names: Names<'a>) -> Names<'a> {
    let unset = names.remove(&None);
    if is_mutant(action.0) {
      // What a mutant would name is not an action of the correct spec.
      return names;
    }
    if self.running.contains(&action) {
      return Names::new();
    }
    if unset {
      names.insert(Some(action));
    }
    self.called.insert(action);
    self.running.push(action);
    let names = self.sequence(action.1, &self.scopes.module(action.1).actions[action.0], names);
    self.running.pop();
    names
  }

  fn sequence(&mut self, id: ModuleId, parts: &'a [Part], names: Names<'a>) -> Names<'a> {
    parts.iter().fold(names, |names, part| match part {
      | Part::Name(path) => {
        let action = path.last().and_then(|name| Some((name.as_str(), self.scopes.action_named(id, path)?)));
        match action {
          | Some(action) => self.call(action, names),
          | None => names,
        }
      },
      | Part::Branches(branches) => self.one_of(id, branches, &names),
      // Without a name only a mutant gets here.
      | Part::Any(_) if names.is_empty() => names,
      | Part::Any(alternatives) => self.one_of(id, alternatives, &Names::from([None])),
    })
  }

  fn one_of(&mut self, id: ModuleId, choices: &'a [Vec<Part>], names: &Names<'a>) -> Names<'a> {
    choices.iter().flat_map(|parts| self.sequence(id, parts, names.clone())).collect()
  }
}
