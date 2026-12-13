//! lock-callback (section closure drop, #1424): an owned user closure
//! parameter carried by value into a `LockCell::with` section whose body has
//! at least one path that neither stores it nor returns it out of the section.
//! Dropping the closure inside `with` runs its captures' `Drop` while the lock
//! is held (#1414).

use crate::replaced_drop::{Generic, Name, Trait, TyNode};

/// The fate of a captured owned closure along one control-flow path of a
/// `with` section or a helper called inside it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum PathFate {
  /// Stored unconditionally in a container or field. Discarding the result
  /// does not drop the closure.
  Stored,
  /// Returned out of the section or helper. Safe when the return value escapes
  /// the `with` section; becomes `Dropped` if discarded inside it.
  Returned,
  /// Neither stored nor returned on this path, so the closure may drop inside
  /// the `with` section.
  Dropped,
}

/// The rule data for section closure drop (#1424).
pub struct Rule {
  /// Only check parameters whose type is owned (not `&F` or `&dyn Fn`).
  pub owned_only: bool,
  /// The closure traits that identify a user closure type.
  pub closure_traits: [Trait; 3],
  /// Whether a path that stores the closure is allowed.
  pub allow_stored: bool,
  /// Whether a path that returns the closure out of the section is allowed.
  pub allow_returned: bool,
}

pub const SECTION_DROP: Rule = Rule {
  owned_only: true,
  closure_traits: [Trait::Fn, Trait::FnMut, Trait::FnOnce],
  allow_stored: true,
  allow_returned: true,
};

/// One candidate parameter checked against a `with` section.
pub struct SectionCheck {
  pub param_name: Name,
  pub is_reference: bool,
  pub ty: Vec<TyNode>,
  pub generics: Vec<Generic>,
  pub shadowed: bool,
  pub captured_by_value: bool,
  pub paths: Vec<PathFate>,
}

/// Combines the fates of two control-flow branches: `Dropped` dominates
/// `Returned`, which dominates `Stored`.
pub fn join_fate(a: PathFate, b: PathFate) -> PathFate {
  match (a, b) {
    | (PathFate::Dropped, _) | (_, PathFate::Dropped) => PathFate::Dropped,
    | (PathFate::Returned, _) | (_, PathFate::Returned) => PathFate::Returned,
    | (PathFate::Stored, PathFate::Stored) => PathFate::Stored,
  }
}

/// Transforms a fate when the expression's return value is discarded (for
/// example by `;` or `.is_ok()`): `Returned` becomes `Dropped`, while `Stored`
/// stays `Stored`.
pub fn discard_fate(fate: PathFate) -> PathFate {
  match fate {
    | PathFate::Stored => PathFate::Stored,
    | PathFate::Returned | PathFate::Dropped => PathFate::Dropped,
  }
}

/// Reports `check.param_name` when an owned user closure parameter is captured
/// by value in a `with` section and at least one path can drop it inside the
/// section.
pub fn judge(rule: &Rule, check: &SectionCheck) -> Option<Name> {
  if check.shadowed || !check.captured_by_value {
    return None;
  }
  if !param_is_owned_closure(rule, check) {
    return None;
  }
  if has_unsafe_path(rule, &check.paths) {
    Some(check.param_name)
  } else {
    None
  }
}

pub fn param_is_owned_closure(rule: &Rule, check: &SectionCheck) -> bool {
  if rule.owned_only && check.is_reference {
    return false;
  }
  ty_is_closure(rule, &check.generics, &check.ty)
}

pub fn has_unsafe_path(rule: &Rule, paths: &[PathFate]) -> bool {
  let mut i = 0;
  while i < paths.len() {
    if !path_is_safe(rule, paths[i]) {
      return true;
    }
    i += 1;
  }
  false
}

pub fn path_is_safe(rule: &Rule, fate: PathFate) -> bool {
  match fate {
    | PathFate::Stored => rule.allow_stored,
    | PathFate::Returned => rule.allow_returned,
    | PathFate::Dropped => false,
  }
}

pub fn ty_is_closure(rule: &Rule, generics: &[Generic], ty: &[TyNode]) -> bool {
  let mut i = 0;
  while i < ty.len() {
    if node_is_closure(rule, generics, ty[i]) {
      return true;
    }
    i += 1;
  }
  false
}

pub fn node_is_closure(rule: &Rule, generics: &[Generic], node: TyNode) -> bool {
  match node {
    | TyNode::Ident(name) => generic_is_closure(rule, generics, name),
    | TyNode::Bound(t) => is_closure_trait(rule, t),
    | TyNode::TraitObject | TyNode::Other => false,
  }
}

pub fn generic_is_closure(rule: &Rule, generics: &[Generic], name: Name) -> bool {
  let mut i = 0;
  while i < generics.len() {
    if generic_matches(rule, &generics[i], name) {
      return true;
    }
    i += 1;
  }
  false
}

pub fn generic_matches(rule: &Rule, generic: &Generic, name: Name) -> bool {
  generic.name == name && bounds_have_closure(rule, &generic.bounds)
}

pub fn bounds_have_closure(rule: &Rule, bounds: &[Trait]) -> bool {
  let mut i = 0;
  while i < bounds.len() {
    if is_closure_trait(rule, bounds[i]) {
      return true;
    }
    i += 1;
  }
  false
}

pub fn is_closure_trait(rule: &Rule, t: Trait) -> bool {
  let mut i = 0;
  while i < 3 {
    if same_trait(rule.closure_traits[i], t) {
      return true;
    }
    i += 1;
  }
  false
}

fn same_trait(a: Trait, b: Trait) -> bool {
  matches!((a, b), (Trait::Fn, Trait::Fn) | (Trait::FnMut, Trait::FnMut) | (Trait::FnOnce, Trait::FnOnce))
}
