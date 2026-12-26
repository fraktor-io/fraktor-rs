// SPDX-License-Identifier: Apache-2.0
//! One spec with its imports: which variants its state can hold and which ones a value shows.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use super::{
  source::{Alternative, SpecSource, Ty, TypeDecl},
  trace::is_mutant_name,
  Sources,
};

/// Variables, or fields of a state record, that name the last action; the first one with a sum type
/// wins.
const ACTION_VARS: [&str; 4] = ["lastAction", "action", "lastEvent", "event"];

/// A chain of aliases longer than this is a cycle, which Quint rejects.
const MAX_ALIASES: usize = 16;

/// A variant of a sum type, as `(type, variant)`.
pub(super) type Variant = (String, String);

pub(super) struct Model<'a> {
  own:                     &'a SpecSource,
  types:                   BTreeMap<&'a str, &'a TypeDecl>,
  vars:                    BTreeMap<&'a str, &'a [Ty]>,
  pub(super) action_type:  Option<&'a str>,
  /// Actions that `any { .. }` offers, for models without a variable that names the last action.
  pub(super) step_actions: BTreeSet<String>,
}

impl<'a> Model<'a> {
  pub(super) fn new(path: &str, sources: &'a Sources) -> Result<Self, String> {
    let mut closure = Vec::new();
    collect_closure(path, sources, &mut BTreeSet::new(), &mut closure)?;
    let own = *closure.first().ok_or_else(|| format!("`{path}` is no known spec"))?;
    let mut model =
      Self { own, types: BTreeMap::new(), vars: BTreeMap::new(), action_type: None, step_actions: BTreeSet::new() };
    for source in &closure {
      for (name, decl) in &source.types {
        model.types.entry(name).or_insert(decl);
      }
      for (name, tys) in &source.vars {
        model.vars.entry(name).or_insert(tys);
      }
    }
    model.action_type = model.find_action_type();
    model.step_actions = step_actions(&closure);
    Ok(model)
  }

  /// The variants that the state variables of this spec can hold. An imported variable counts only
  /// when a trace shows it, because an import may bring modules that the spec never runs.
  pub(super) fn state_variants(&self, seen_vars: &BTreeSet<String>) -> BTreeSet<Variant> {
    let mut reached = BTreeSet::new();
    for (name, tys) in &self.vars {
      if self.own.vars.contains_key(*name) || seen_vars.contains(*name) {
        tys.iter().for_each(|ty| self.reach(ty, &mut reached));
      }
    }
    reached.into_iter().flat_map(|name| self.variants_of(name)).collect()
  }

  /// The variants of a sum type, without those named as mutants: only the skipped traces hold them.
  pub(super) fn variants_of(&self, name: &str) -> BTreeSet<Variant> {
    match self.types.get(name) {
      | Some(TypeDecl::Sum(variants)) => {
        let correct = variants.keys().filter(|variant| !is_mutant_name(variant));
        correct.map(|variant| (name.to_owned(), variant.clone())).collect()
      },
      | _ => BTreeSet::new(),
    }
  }

  /// Records every variant that the value of the variable `var` shows.
  pub(super) fn observe(&self, var: &str, value: &Value, seen: &mut BTreeSet<Variant>) {
    for ty in self.vars.get(var).copied().unwrap_or_default() {
      self.walk(ty, value, seen);
    }
  }

  fn find_action_type(&self) -> Option<&'a str> {
    let tys = || self.vars.values().flat_map(|tys| tys.iter());
    ACTION_VARS.iter().find_map(|wanted| {
      let from_vars = self.vars.get(wanted).into_iter().flat_map(|tys| tys.iter());
      let from_records = tys().filter_map(|ty| match self.record_of(ty) {
        | Some(fields) => fields.get(*wanted),
        | None => None,
      });
      from_vars.chain(from_records).find_map(|ty| self.sum_of(ty)).map(|(name, _)| name)
    })
  }

  fn record_of(&self, ty: &'a Ty) -> Option<&'a BTreeMap<String, Ty>> {
    match self.resolve(ty)? {
      | Ty::Record(fields) => Some(fields),
      | _ => None,
    }
  }

  fn sum_of(&self, ty: &'a Ty) -> Option<(&'a str, &'a BTreeMap<String, Option<Ty>>)> {
    let Ty::Named { name, .. } = self.resolve(ty)? else { return None };
    match self.types.get(name.as_str()) {
      | Some(TypeDecl::Sum(variants)) => Some((name, variants)),
      | _ => None,
    }
  }

  /// Follows aliases to a structural type, a sum type or a name without a declaration.
  fn resolve(&self, mut ty: &'a Ty) -> Option<&'a Ty> {
    for _ in 0..MAX_ALIASES {
      match ty {
        | Ty::Named { name, .. } => match self.types.get(name.as_str()) {
          | Some(TypeDecl::Alias(target)) => ty = target,
          | _ => return Some(ty),
        },
        | _ => return Some(ty),
      }
    }
    None
  }

  /// The sum types inside `ty`. The action type and its payloads are inputs, not state.
  fn reach(&self, ty: &'a Ty, reached: &mut BTreeSet<&'a str>) {
    match self.resolve(ty) {
      | Some(Ty::Record(fields)) => fields.values().for_each(|ty| self.reach(ty, reached)),
      | Some(Ty::Tuple(items)) => items.iter().for_each(|ty| self.reach(ty, reached)),
      | Some(Ty::Map(key, value)) => {
        self.reach(key, reached);
        self.reach(value, reached);
      },
      | Some(found @ Ty::Named { args, .. }) => {
        args.iter().for_each(|ty| self.reach(ty, reached));
        let Some((name, variants)) = self.sum_of(found) else { return };
        if Some(name) != self.action_type && reached.insert(name) {
          variants.values().flatten().for_each(|ty| self.reach(ty, reached));
        }
      },
      | None => {},
    }
  }

  fn walk(&self, ty: &'a Ty, value: &Value, seen: &mut BTreeSet<Variant>) {
    match self.resolve(ty) {
      | Some(Ty::Record(fields)) => {
        for (name, ty) in fields {
          value.get(name).into_iter().for_each(|value| self.walk(ty, value, seen));
        }
      },
      | Some(Ty::Tuple(tys)) => {
        for (ty, value) in tys.iter().zip(items(value.get("#tup").unwrap_or(value))) {
          self.walk(ty, value, seen);
        }
      },
      | Some(Ty::Map(key_ty, value_ty)) => {
        for pair in items(value.get("#map").unwrap_or(value)) {
          if let [key, value] = items(pair) {
            self.walk(key_ty, key, seen);
            self.walk(value_ty, value, seen);
          }
        }
      },
      | Some(found @ Ty::Named { args, .. }) => match self.sum_of(found) {
        | Some(sum) => self.walk_sum(sum, args, value, seen),
        // `Set[..]` and `List[..]`: every item has the type of the argument.
        | None => {
          for value in args.first().into_iter().flat_map(|_| items(value.get("#set").unwrap_or(value))) {
            args.iter().for_each(|ty| self.walk(ty, value, seen));
          }
        },
      },
      | None => {},
    }
  }

  fn walk_sum(
    &self,
    (name, variants): (&'a str, &'a BTreeMap<String, Option<Ty>>),
    args: &'a [Ty],
    value: &Value,
    seen: &mut BTreeSet<Variant>,
  ) {
    let Some(tag) = value.get("tag").unwrap_or(value).as_str() else { return };
    let Some(payload_ty) = variants.get(tag) else { return };
    seen.insert((name.to_owned(), tag.to_owned()));
    if Some(name) == self.action_type {
      return;
    }
    if let Some(payload) = value.get("value") {
      // A generic payload is typed by an argument, so each argument is tried as well.
      payload_ty.iter().chain(args).for_each(|ty| self.walk(ty, payload, seen));
    }
  }
}

fn items(value: &Value) -> &[Value] {
  value.as_array().map_or(&[], Vec::as_slice)
}

/// The spec first, then everything it imports, each once.
fn collect_closure<'a>(
  path: &str,
  sources: &'a Sources,
  visited: &mut BTreeSet<String>,
  closure: &mut Vec<&'a SpecSource>,
) -> Result<(), String> {
  if !visited.insert(path.to_owned()) {
    return Ok(());
  }
  let source = sources.get(path).ok_or_else(|| format!("missing `{path}`"))?.as_ref().map_err(Clone::clone)?;
  closure.push(source);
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
    let correct = source.alternatives.iter().filter(|alternative| !is_mutant_name(&alternative.owner));
    correct.filter_map(head).filter(|name| !is_mutant_name(name) && !groups.contains(name)).collect()
  };
  let Some((own, imports)) = closure.split_first() else { return BTreeSet::new() };
  let own = offered(own);
  if own.is_empty() {
    imports.iter().flat_map(offered).collect()
  } else {
    own
  }
}
