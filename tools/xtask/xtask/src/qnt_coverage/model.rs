// SPDX-License-Identifier: Apache-2.0
//! One spec with its imports: which variants its state can hold and which ones a value shows.

use std::collections::{BTreeMap, BTreeSet};

use check_domain::qnt_coverage::names_mutant;
use serde_json::Value;

use super::{
  scope::{ModuleId, Scopes},
  shape::{Expansion, Shape, TypeId, Variant},
  source::{Alternative, SpecSource},
  Sources,
};

/// Variables, or fields of a state record, that name the last action; the first one with a sum type
/// wins.
const ACTION_VARS: [&str; 4] = ["lastAction", "action", "lastEvent", "event"];

/// A state variable by the module that declares it.
pub(super) type VarId<'a> = (ModuleId, &'a str);

pub(super) struct Model<'a> {
  scopes: Scopes<'a>,
  vars: BTreeMap<VarId<'a>, Shape>,
  action_types: BTreeSet<TypeId>,
  /// The variants of the types whose values name the last action.
  pub(super) action_variants: BTreeSet<Variant>,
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
    let actions = action_shapes(&vars, scopes.own);
    let action_variants: BTreeSet<Variant> = actions.into_iter().flat_map(Shape::variants).collect();
    let action_types = action_variants.iter().map(|variant| variant.ty.clone()).collect();
    let closure: Vec<_> = files.iter().map(|(_, source)| *source).collect();
    Ok(Self { scopes, vars, action_types, action_variants, step_actions: step_actions(&closure) })
  }

  /// The variables that a trace of the module `main` calls `name`.
  pub(super) fn vars_named(&self, main: Option<&str>, name: &str) -> Vec<VarId<'a>> {
    let modules = self.scopes.vars_named(main, name);
    let var = name.rsplit("::").next().unwrap_or(name);
    let declared = |id| self.scopes.module(id).vars.get_key_value(var).map(|(var, _)| (id, var.as_str()));
    modules.into_iter().filter_map(declared).collect()
  }

  /// The variants that the state variables of this spec can hold. An imported variable counts only
  /// when a trace shows it, because an import may bring modules that the spec never runs.
  pub(super) fn state_variants(&self, seen_vars: &BTreeSet<VarId<'a>>) -> BTreeSet<Variant> {
    let mut reached = BTreeSet::new();
    for (var, shape) in &self.vars {
      if var.0 < self.scopes.own || seen_vars.contains(var) {
        shape.reach(&self.action_types, &mut reached);
      }
    }
    reached
  }

  /// Records every variant that the value of the variable `var` shows.
  pub(super) fn observe(&self, var: &VarId<'a>, value: &Value, seen: &mut BTreeSet<Variant>) {
    if let Some(shape) = self.vars.get(var) {
      shape.walk(value, &self.action_types, seen);
    }
  }

  /// `Type::Variant`, after the module when `among` has variants of another type with that name.
  pub(super) fn label(&self, variant: &Variant, among: &BTreeSet<Variant>) -> String {
    let (module, name) = &variant.ty;
    let shared = among.iter().any(|other| other.ty.1 == *name && other.ty.0 != *module);
    let prefix = if shared { format!("{}::", self.scopes.module(*module).name) } else { String::new() };
    format!("{prefix}{name}::{}", variant.name)
  }
}

/// The sum types of the variables, or else the record fields, that name the last action. The spec
/// goes before its imports, and all its modules count, because each may run on its own.
fn action_shapes<'s>(vars: &'s BTreeMap<VarId<'_>, Shape>, own: usize) -> Vec<&'s Shape> {
  let first = |found: Vec<(ModuleId, &'s Shape)>| -> Vec<&'s Shape> {
    let sums: Vec<_> = found.into_iter().filter(|(_, shape)| matches!(shape, Shape::Sum { .. })).collect();
    let end = sums.iter().take_while(|(id, _)| *id < own).count().max(1).min(sums.len());
    sums[..end].iter().map(|(_, shape)| *shape).collect()
  };
  let fields = |wanted: &str| {
    let records = vars.iter().filter_map(|((id, _), shape)| match shape {
      | Shape::Record(fields) => fields.get(wanted).map(|shape| (*id, shape)),
      | _ => None,
    });
    first(records.collect())
  };
  let mut found = ACTION_VARS.iter().flat_map(|wanted| {
    let named = vars.iter().filter(|((_, name), _)| name == wanted).map(|((id, _), shape)| (*id, shape));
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
fn step_actions(closure: &[&SpecSource]) -> BTreeSet<String> {
  let is_action = |name: &&String| closure.iter().any(|source| source.actions.contains(*name));
  let head = |alternative: &'_ Alternative| alternative.idents.iter().find(is_action).cloned();
  let all = || closure.iter().flat_map(|source| &source.alternatives);
  let groups: BTreeSet<&String> = all().filter(|found| head(found).is_some()).map(|found| &found.owner).collect();
  let offered = |source: &&SpecSource| -> BTreeSet<String> {
    let correct = source.alternatives.iter().filter(|alternative| !names_mutant(alternative.owner.as_bytes()));
    correct.filter_map(head).filter(|name| !names_mutant(name.as_bytes()) && !groups.contains(name)).collect()
  };
  let Some((own, imports)) = closure.split_first() else { return BTreeSet::new() };
  let own = offered(own);
  if own.is_empty() {
    imports.iter().flat_map(offered).collect()
  } else {
    own
  }
}
