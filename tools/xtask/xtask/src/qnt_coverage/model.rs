// SPDX-License-Identifier: Apache-2.0
//! One spec with its imports: which variants its state can hold and which ones a value shows.

use std::collections::{BTreeMap, BTreeSet};

use check_domain::qnt_coverage::names_mutant;
use serde_json::Value;

use super::{
  scope::{ModuleId, Scopes},
  shape::{Expansion, Shape, Sighting, TypeId, Variant},
  source::{Alternative, SpecSource},
  Sources,
};

/// Variables, or fields of a state record, that name the last action; the first one with a sum type
/// wins.
const ACTION_VARS: [&str; 4] = ["lastAction", "action", "lastEvent", "event"];

/// A state variable by the module that declares it.
pub(super) type VarId<'a> = (ModuleId, &'a str);

pub(super) struct Model<'a> {
  scopes:                  Scopes<'a>,
  vars:                    BTreeMap<VarId<'a>, Shape>,
  /// Actions that `any { .. }` offers, for models without a variable that names the last action.
  pub(super) step_actions: BTreeSet<String>,
}

impl<'a> Model<'a> {
  pub(super) fn new(path: &'a str, sources: &'a Sources) -> Result<Self, String> {
    let mut files = Vec::new();
    collect_closure(path, sources, &mut BTreeSet::new(), &mut files)?;
    let scopes = Scopes::new(&files);
    let mut vars = BTreeMap::new();
    for id in scopes.ids() {
      for (name, ty) in &scopes.module(id).vars {
        vars.insert((id, name.as_str()), Expansion::of(&scopes, id, ty));
      }
    }
    let step_actions = step_actions(&scopes);
    Ok(Self { scopes, vars, step_actions })
  }

  /// The variables that a trace of the module `main` calls `name`.
  pub(super) fn vars_named(&self, main: Option<&str>, name: &str) -> Vec<VarId<'a>> {
    let modules = self.scopes.vars_named(main, name);
    let var = name.rsplit("::").next().unwrap_or(name);
    let declared = |id| self.scopes.module(id).vars.get_key_value(var).map(|(var, _)| (id, var.as_str()));
    modules.into_iter().filter_map(declared).collect()
  }

  /// The state variables of this spec. An imported one counts only when a trace shows it, because
  /// an import may bring modules that the spec never runs.
  fn state_vars(&self, seen_vars: &BTreeSet<VarId<'a>>) -> Vec<(VarId<'a>, &Shape)> {
    let counted = self.vars.iter().filter(|(var, _)| var.0 < self.scopes.own || seen_vars.contains(var));
    counted.map(|(var, shape)| (*var, shape)).collect()
  }

  /// The variants of the types whose values name the last action.
  pub(super) fn action_variants(&self, seen_vars: &BTreeSet<VarId<'a>>) -> BTreeSet<Variant> {
    action_shapes(&self.state_vars(seen_vars), self.scopes.own).into_iter().flat_map(Shape::variants).collect()
  }

  /// The variants that the state variables can hold outside the types in `actions`.
  pub(super) fn state_variants(
    &self,
    seen_vars: &BTreeSet<VarId<'a>>,
    actions: &BTreeSet<TypeId>,
  ) -> BTreeSet<Variant> {
    let mut reached = BTreeSet::new();
    self.state_vars(seen_vars).into_iter().for_each(|(_, shape)| shape.reach(actions, &mut reached));
    reached
  }

  /// Records every variant that the value of the variable `var` shows.
  pub(super) fn observe(&self, var: &VarId<'a>, value: &Value, seen: &mut BTreeSet<Sighting>) {
    if let Some(shape) = self.vars.get(var) {
      shape.walk(value, &mut Vec::new(), seen);
    }
  }

  /// `Type::Variant`, after the module when `among` has variants of another type with that name.
  pub(super) fn label(&self, variant: &Variant, among: &BTreeSet<Variant>) -> String {
    let (module, name) = &variant.ty;
    let shared = among.iter().any(|other| other.ty.1 == *name && other.ty.0 != *module);
    let prefix = if shared { format!("{}::", self.scopes.module(*module).name) } else { String::new() };
    format!("{prefix}{name}::{}", variant.name)
  }

  /// The bare name of an action, or its full label when `among` has that name in another type.
  pub(super) fn action_label(&self, variant: &Variant, among: &BTreeSet<Variant>) -> String {
    if among.iter().any(|other| other.name == variant.name && other.ty != variant.ty) {
      self.label(variant, among)
    } else {
      variant.name.clone()
    }
  }
}

/// The sum types of the variables, or else the record fields, that name the last action. The spec
/// goes before its imports, and all its modules count, because each may run on its own.
fn action_shapes<'s>(vars: &[(VarId<'_>, &'s Shape)], own: usize) -> Vec<&'s Shape> {
  let first = |found: Vec<(ModuleId, &'s Shape)>| -> Vec<&'s Shape> {
    let sums: Vec<_> = found.into_iter().filter(|(_, shape)| matches!(shape, Shape::Sum { .. })).collect();
    let end = sums.iter().take_while(|(id, _)| *id < own).count().max(1).min(sums.len());
    sums[..end].iter().map(|(_, shape)| *shape).collect()
  };
  let fields = |wanted: &str| {
    let records = vars.iter().filter_map(|((id, _), shape)| match *shape {
      | Shape::Record(fields) => fields.get(wanted).map(|shape| (*id, shape)),
      | _ => None,
    });
    first(records.collect())
  };
  let mut found = ACTION_VARS.iter().flat_map(|wanted| {
    let named = vars.iter().filter(|((_, name), _)| name == wanted).map(|((id, _), shape)| (*id, *shape));
    [first(named.collect()), fields(wanted)]
  });
  found.find(|shapes| !shapes.is_empty()).unwrap_or_default()
}

/// The spec first, then everything it imports, each once.
fn collect_closure<'a>(
  path: &'a str,
  sources: &'a Sources,
  visited: &mut BTreeSet<String>,
  closure: &mut Vec<(&'a str, &'a SpecSource)>,
) -> Result<(), String> {
  if !visited.insert(path.to_owned()) {
    return Ok(());
  }
  let source = sources.get(path).ok_or_else(|| format!("missing `{path}`"))?.as_ref().map_err(Clone::clone)?;
  closure.push((path, source));
  source.imports.iter().try_for_each(|import| collect_closure(import, sources, visited, closure))
}

/// The first action named by each alternative of each `any { .. }`. The blocks of an import count
/// only when the spec has none, because a spec with its own step does not run the imported one.
///
/// An action that itself chooses between named actions is left out: Quint records the chosen one.
fn step_actions(scopes: &Scopes<'_>) -> BTreeSet<String> {
  let head = |id: ModuleId, alternative: &'_ Alternative| {
    alternative.names.iter().find_map(|path| Some((scopes.action_named(id, path)?, path.last()?.clone())))
  };
  let mut groups = BTreeSet::new();
  for id in scopes.ids() {
    let choosing = scopes.module(id).alternatives.iter().filter(|alternative| head(id, alternative).is_some());
    groups.extend(choosing.map(|alternative| (id, alternative.owner.clone())));
  }
  let offered = |id: ModuleId| -> Vec<String> {
    let alternatives = scopes.module(id).alternatives.iter();
    let correct = alternatives.filter(|alternative| !names_mutant(alternative.owner.as_bytes()));
    let heads = correct.filter_map(|alternative| head(id, alternative)).filter(|action| !groups.contains(action));
    heads.map(|(_, name)| name).filter(|name| !names_mutant(name.as_bytes())).collect()
  };
  let own: BTreeSet<String> = (0..scopes.own).flat_map(offered).collect();
  if own.is_empty() {
    (scopes.own..scopes.ids().end).flat_map(offered).collect()
  } else {
    own
  }
}
