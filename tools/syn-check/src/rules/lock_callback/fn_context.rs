use std::{
  collections::{BTreeMap, BTreeSet},
  iter,
};

use quote::ToTokens;
use syn::{
  Block, FnArg, GenericArgument, GenericParam, Generics, Pat, PatIdent, Path, PathArguments, ReturnType, Signature,
  Type, TypeParamBound, WherePredicate,
  visit::{self, Visit},
};

use super::{
  Alias, FileFacts, FnBody, ImplTarget, OwnedField, ResolveScope, positional_args, positional_params,
  user_call::FieldUse,
  user_key::{self, KEYED_BY_USER, USER_KEY},
};

/// What the scan of one function body knows besides the body: the trait
/// bounds of the generics in scope, what the file declares (the functions that
/// return a lock guard, the types of the struct fields), and the local names
/// that hold a callable value.
pub(super) struct FnContext<'a> {
  /// Per generic parameter in scope, its trait bounds with the traits each
  /// implies (`Ord` brings `PartialOrd`, `Eq` and `PartialEq`).
  by_param: BTreeMap<String, BTreeSet<String>>,
  /// Per parameter, the traits that bound the generics its declared type holds
  /// by value. `message: &T` with `T: PartialEq` maps `message` to
  /// `PartialEq`.
  param_traits: BTreeMap<String, BTreeSet<String>>,
  /// The traits that bound the generics the return type holds by value.
  return_traits: BTreeSet<String>,
  facts: &'a FileFacts,
  /// Names bound by a parameter or a pattern in the body. Calling one calls a
  /// closure or a function value. The scan leaves out a name whose binding in
  /// scope is a closure literal, which is written right there.
  callables: BTreeSet<String>,
  /// Parameters whose type is a closure: `impl FnMut(..)`, `&dyn Fn(..)`,
  /// `Box<dyn FnOnce(..)>` or a generic bounded by one of them.
  closure_params: BTreeSet<String>,
  /// Typed identifier parameters of the function, in declaration order.
  fn_params: Vec<(String, Type)>,
  /// The module and block-local scope where the function is declared.
  scope: ResolveScope,
  /// The struct of the file that the enclosing `impl` is for, which owns the
  /// fields read right on `self`.
  target: Option<ImplTarget>,
}

impl<'a> FnContext<'a> {
  pub(super) fn new(
    generics: &[&Generics],
    signature: &Signature,
    body: &Block,
    facts: &'a FileFacts,
    target: Option<ImplTarget>,
    scope: &ResolveScope,
  ) -> Self {
    let by_param = with_supertraits(bounds_by_param(generics, scope, facts), facts);
    let mut param_traits = BTreeMap::new();
    let mut bindings = Bindings::default();
    let mut closure_params = BTreeSet::new();
    let mut fn_params = Vec::new();
    for input in &signature.inputs {
      if let FnArg::Typed(typed) = input {
        bindings.visit_pat(&typed.pat);
        if let Pat::Ident(ident) = typed.pat.as_ref() {
          let name = ident.ident.to_string();
          if is_closure_type(&typed.ty, &by_param) {
            closure_params.insert(name.clone());
          }
          fn_params.push((name.clone(), typed.ty.as_ref().clone()));
          param_traits.insert(name, carried_traits(&typed.ty, scope, &by_param, facts, 0));
        }
      }
    }
    let return_traits = match &signature.output {
      | ReturnType::Type(_, output) => carried_traits(output, scope, &by_param, facts, 0),
      | ReturnType::Default => BTreeSet::new(),
    };
    bindings.visit_block(body);
    let callables = bindings.names;
    Self {
      by_param,
      param_traits,
      return_traits,
      facts,
      callables,
      closure_params,
      fn_params,
      scope: scope.clone(),
      target,
    }
  }

  /// Whether `name` is a parameter whose type holds a generic bounded by
  /// `trait_name` by value.
  pub(super) fn param_has_bound(&self, name: &str, trait_name: &str) -> bool {
    self.param_traits.get(name).is_some_and(|traits| traits.contains(trait_name))
  }

  /// Whether `ty`, written in `scope` where `hidden` names type parameters, owns
  /// a `Runnable`: by itself or in a container, but not behind a reference.
  pub(super) fn owns_runnable(&self, ty: &Type, scope: &ResolveScope, hidden: &BTreeSet<String>) -> bool {
    let by_param = hidden.iter().map(|param| (param.clone(), BTreeSet::new())).collect();
    carried_traits(ty, scope, &by_param, self.facts, 0).contains(OWNED_RUNNABLE)
  }

  /// Whether the return type holds a generic bounded by `trait_name` by value.
  pub(super) fn returns_bound(&self, trait_name: &str) -> bool {
    self.return_traits.contains(trait_name)
  }

  /// Whether the field `field` refers to holds a generic bounded by
  /// `trait_name` by value: a generic of the function, the `impl` or the
  /// struct that declares it, through same-file aliases. A field read on
  /// `self` is looked up in the struct of the `impl`, any other field in every
  /// struct of the file with a field of that name; a positional field only on
  /// `self`. `None` when the file declares no such field.
  pub(super) fn field_holds_bound(&self, field: &FieldUse, trait_name: &str) -> Option<bool> {
    let owner = if field.on_self { self.self_struct() } else { None };
    if field.positional && owner.is_none() {
      return None;
    }
    let mut found = None;
    for decl in &self.facts.owned_fields {
      if decl.name != field.name || owner.is_some_and(|owner| owner != decl.owner) {
        continue;
      }
      let mut by_param = self.struct_generics(&decl.owner);
      if self.self_struct() != Some(decl.owner.as_str()) {
        for (param, bounds) in &mut by_param {
          if let Some(in_scope) = self.by_param.get(param) {
            bounds.extend(in_scope.iter().cloned());
          }
        }
      }
      let field_scope = self.struct_scope(&decl.owner);
      let holds = carried_traits(&decl.ty, field_scope, &by_param, self.facts, 0).contains(trait_name);
      found = Some(found.unwrap_or(false) || holds);
    }
    found
  }

  /// The trait bounds of the generics in scope, by parameter.
  pub(super) fn generics(&self) -> &BTreeMap<String, BTreeSet<String>> {
    &self.by_param
  }

  /// The fields of every struct of the file, with their owners.
  pub(super) fn owned_fields(&self) -> &[OwnedField] {
    &self.facts.owned_fields
  }

  pub(super) fn self_struct(&self) -> Option<&str> {
    self.target.as_ref().map(|target| target.name.as_str())
  }

  /// The trait bounds of the type parameters of the struct `owner`, by
  /// parameter: its own, and, when the enclosing `impl` is for `owner`, those
  /// of the type the `impl` gives each parameter (`F` takes the bounds of `G`
  /// in `impl<G: Fn()> Renamed<G>`).
  pub(super) fn struct_generics(&self, owner: &str) -> BTreeMap<String, BTreeSet<String>> {
    let Some(decl) = self.facts.struct_generics.get(owner) else {
      return BTreeMap::new();
    };
    let mut by_param = with_supertraits(bounds_by_param(&[&decl.generics], &decl.scope, self.facts), self.facts);
    if let Some(target) = self.target.as_ref().filter(|target| target.name == owner) {
      for (param, arg) in positional_params(&decl.generics).into_iter().zip(&target.args) {
        let Some(Type::Path(path)) = arg else {
          continue;
        };
        if let Some(bounds) = path.path.get_ident().and_then(|ident| self.by_param.get(&ident.to_string())) {
          by_param.entry(param.name).or_default().extend(bounds.iter().cloned());
        }
      }
    }
    by_param
  }

  /// The names of the type and const parameters of the struct `owner`.
  pub(super) fn struct_params(&self, owner: &str) -> Vec<String> {
    self
      .facts
      .struct_generics
      .get(owner)
      .map_or_else(Vec::new, |decl| positional_params(&decl.generics).into_iter().map(|param| param.name).collect())
  }

  /// The scope where the struct `owner` is declared.
  pub(super) fn struct_scope(&self, owner: &str) -> &ResolveScope {
    static EMPTY: ResolveScope = ResolveScope { module: Vec::new(), block_locals: BTreeMap::new() };
    self.facts.struct_generics.get(owner).map_or(&EMPTY, |decl| &decl.scope)
  }

  /// The same-file alias that `path`, written in `scope`, resolves to.
  pub(super) fn resolve_alias(&self, scope: &ResolveScope, path: &Path) -> Option<(String, &Alias)> {
    self.facts.resolve_alias(scope, path)
  }

  pub(super) fn is_guard_fn(&self, name: &str) -> bool {
    self.facts.guard_fns.contains(name)
  }

  /// Whether `name` is a local value that a call runs. A name that starts with
  /// an upper-case letter is a tuple struct or a variant, not a value.
  pub(super) fn is_callable(&self, name: &str) -> bool {
    name.starts_with(|first: char| first.is_lowercase() || first == '_') && self.callables.contains(name)
  }

  pub(super) fn is_closure_param(&self, name: &str) -> bool {
    self.closure_params.contains(name)
  }

  pub(super) fn fn_params(&self) -> &[(String, Type)] {
    &self.fn_params
  }

  pub(super) fn scope(&self) -> &ResolveScope {
    &self.scope
  }

  pub(super) fn fn_bodies(&self, name: &str) -> &[FnBody] {
    self.facts.fn_bodies.get(name).map_or(&[], Vec::as_slice)
  }

  pub(super) fn resolve_struct(&self, scope: &ResolveScope, path: &Path) -> Option<String> {
    self.facts.types.resolve_struct(scope, path)
  }

  pub(super) fn has_closure_supertrait(&self, scope: &ResolveScope, path: &Path) -> bool {
    let Some(id) = self.facts.traits.resolve(scope, path) else {
      return false;
    };
    let mut pending = vec![id];
    let mut seen = BTreeSet::new();
    while let Some(current) = pending.pop() {
      if !seen.insert(current.clone()) {
        continue;
      }
      for (name, parent) in self.facts.traits.supertraits(&current) {
        if CLOSURE_TRAITS.contains(&name.as_str()) {
          return true;
        }
        if let Some(parent) = parent {
          pending.push(parent);
        }
      }
    }
    false
  }

  /// Extracts the struct type name declared for `field`, unwrapping wrapper
  /// containers like `LockCell<T>`, `Mutex<T>`, `Option<T>`, `Box<T>`, or
  /// `Arc<T>`, and expanding same-file type aliases in the declaring struct's
  /// scope. When `field.on_self`, narrows lookup to the enclosing `impl`
  /// target struct so unrelated structs with the same field name do not
  /// interfere.
  pub(super) fn field_inner_struct_name(&self, field: &FieldUse) -> Option<String> {
    let owner = if field.on_self { self.self_struct() } else { None };
    let mut found: Option<String> = None;
    for decl in &self.facts.owned_fields {
      if decl.name != field.name || owner.is_some_and(|expected| expected != decl.owner) {
        continue;
      }
      let scope = self.struct_scope(&decl.owner);
      let candidate = unwrap_wrapper_struct_name(&decl.ty, scope, self.facts, 0)?;
      match &found {
        | None => found = Some(candidate),
        | Some(existing) if existing == &candidate => {},
        | Some(_) => return None,
      }
    }
    found
  }
}

fn unwrap_wrapper_struct_name(ty: &Type, scope: &ResolveScope, facts: &FileFacts, depth: usize) -> Option<String> {
  match ty {
    | Type::Reference(reference) => unwrap_wrapper_struct_name(&reference.elem, scope, facts, depth),
    | Type::Paren(paren) => unwrap_wrapper_struct_name(&paren.elem, scope, facts, depth),
    | Type::Group(group) => unwrap_wrapper_struct_name(&group.elem, scope, facts, depth),
    | Type::Path(path) if path.qself.is_none() => {
      if depth < MAX_ALIAS_DEPTH
        && let Some((_, alias)) = facts.resolve_alias(scope, &path.path)
      {
        return unwrap_wrapper_struct_name(&alias.ty, &alias.scope, facts, depth + 1);
      }
      let last = path.path.segments.last()?;
      let name = last.ident.to_string();
      if matches!(name.as_str(), "LockCell" | "Mutex" | "RwLock" | "Option" | "Box" | "Arc" | "RefCell" | "Cell")
        && let PathArguments::AngleBracketed(args) = &last.arguments
      {
        for arg in &args.args {
          if let GenericArgument::Type(inner) = arg {
            return unwrap_wrapper_struct_name(inner, scope, facts, depth);
          }
        }
      }
      Some(name)
    },
    | _ => None,
  }
}

/// What [`carried_traits`] lists for a type that owns a `Runnable`
/// (`fraktor_actor_port::Runnable`), a closure whose type is erased (#2617). The
/// `=` keeps it apart from a bound on a trait of the same name.
pub(super) const OWNED_RUNNABLE: &str = "=Runnable";

/// Whether `path` names a `Runnable`. The file seldom declares it, so the last
/// segment decides.
pub(super) fn names_runnable(path: &Path) -> bool {
  path.segments.last().is_some_and(|segment| segment.ident == "Runnable")
}

/// The containers whose `clone` and comparisons run those of their elements.
/// A generic inside any other type, such as `Arc<T>` or `Behavior<T>`, is not
/// held by value: cloning the outer type need not clone the generic.
const BY_VALUE_CONTAINERS: [&str; 16] = [
  "Option",
  "Result",
  "Box",
  "Vec",
  "VecDeque",
  "LinkedList",
  "BinaryHeap",
  "BTreeMap",
  "BTreeSet",
  "HashMap",
  "HashSet",
  "Mutex",
  "RwLock",
  "RefCell",
  "Cell",
  "LockCell",
];

/// The traits, with the ones they imply, that bound the generics `ty` holds by
/// value: the generic itself, behind a reference, in a slice, array or tuple,
/// or in a [`BY_VALUE_CONTAINERS`] type. A same-file alias stands for its type,
/// each of its type parameters carrying what the argument in its place carries
/// (`Items<M>` with `type Items<T> = VecDeque<T>` carries the bounds of `M`).
/// A `Runnable` held by value brings [`OWNED_RUNNABLE`]; one behind a reference
/// does not, since dropping the reference runs nothing. A key that the user may
/// extend brings [`USER_KEY`], and a map or a set that looks one up
/// [`KEYED_BY_USER`], which only a wrapper of that one map hands on.
fn carried_traits(
  ty: &Type,
  scope: &ResolveScope,
  by_param: &BTreeMap<String, BTreeSet<String>>,
  facts: &FileFacts,
  depth: usize,
) -> BTreeSet<String> {
  match ty {
    | Type::Path(path) if path.qself.is_none() => {
      if let Some(ident) = path.path.get_ident()
        && let Some(bounds) = by_param.get(&ident.to_string())
      {
        return bounds.clone();
      }
      let Some(last) = path.path.segments.last() else {
        return BTreeSet::new();
      };
      let is_hidden = path.path.leading_colon.is_none()
        && path.path.segments.first().is_some_and(|segment| by_param.contains_key(&segment.ident.to_string()));
      if !is_hidden && let Some((_, alias)) = facts.resolve_alias(scope, &path.path) {
        if depth >= MAX_ALIAS_DEPTH {
          // An alias left unexpanded at the depth limit is not the container
          // its name may spell (`type Vec<T> = Arc<T>`).
          return BTreeSet::new();
        }
        let arguments = positional_args(&last.arguments);
        let mut in_alias: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for (index, param) in alias.params.iter().enumerate() {
          let carried = match (arguments.get(index), &param.default) {
            | (Some(Some(argument)), _) => carried_traits(argument, scope, by_param, facts, depth),
            // A default is read in the alias, where only earlier parameters are
            // in scope, and without expanding aliases in it: defaults that name
            // aliases with defaults of their own would otherwise branch at
            // every level (`type R<A = R, B = R> = (A, B)`).
            | (None, Some(default)) => carried_traits(default, &alias.scope, &in_alias, facts, MAX_ALIAS_DEPTH),
            | _ => BTreeSet::new(),
          };
          in_alias.insert(param.name.clone(), carried);
        }
        return carried_traits(&alias.ty, &alias.scope, &in_alias, facts, depth + 1);
      }
      if names_runnable(&path.path) {
        return BTreeSet::from([OWNED_RUNNABLE.to_string()]);
      }
      if !facts.plain_timer_key && user_key::names_user_key(&path.path) {
        return BTreeSet::from([USER_KEY.to_string()]);
      }
      let container = last.ident.to_string();
      if !BY_VALUE_CONTAINERS.contains(&container.as_str()) {
        return BTreeSet::new();
      }
      let PathArguments::AngleBracketed(arguments) = &last.arguments else {
        return BTreeSet::new();
      };
      let held: Vec<BTreeSet<String>> = arguments
        .args
        .iter()
        .filter_map(|argument| match argument {
          | GenericArgument::Type(inner) => Some(carried_traits(inner, scope, by_param, facts, depth)),
          | _ => None,
        })
        .collect();
      let keyed = held.first().is_some_and(|key| user_key::keyed_by_user(&container, key));
      let forwards = user_key::forwards_to_its_map(&container);
      let inner = held.into_iter().flatten().filter(|name| forwards || name != KEYED_BY_USER);
      inner.chain(keyed.then(|| KEYED_BY_USER.to_string())).collect()
    },
    | Type::Reference(reference) => {
      let mut carried = carried_traits(&reference.elem, scope, by_param, facts, depth);
      carried.remove(OWNED_RUNNABLE);
      carried
    },
    | Type::Slice(slice) => carried_in_a_list(iter::once(slice.elem.as_ref()), scope, by_param, facts, depth),
    | Type::Array(array) => carried_in_a_list(iter::once(array.elem.as_ref()), scope, by_param, facts, depth),
    | Type::Paren(paren) => carried_traits(&paren.elem, scope, by_param, facts, depth),
    | Type::Group(group) => carried_traits(&group.elem, scope, by_param, facts, depth),
    | Type::Tuple(tuple) => carried_in_a_list(tuple.elems.iter(), scope, by_param, facts, depth),
    | _ => BTreeSet::new(),
  }
}

/// What the elements of a slice, an array or a tuple carry. A map among them is
/// not the list itself, so [`KEYED_BY_USER`] stays behind.
fn carried_in_a_list<'t>(
  elems: impl Iterator<Item = &'t Type>,
  scope: &ResolveScope,
  by_param: &BTreeMap<String, BTreeSet<String>>,
  facts: &FileFacts,
  depth: usize,
) -> BTreeSet<String> {
  let mut carried: BTreeSet<String> =
    elems.flat_map(|elem| carried_traits(elem, scope, by_param, facts, depth)).collect();
  carried.remove(KEYED_BY_USER);
  carried
}

/// How deep aliases of aliases are followed. Rust rejects a cycle of aliases;
/// this only keeps an invalid file from looping.
const MAX_ALIAS_DEPTH: usize = 16;

/// The prefix of a bound that names a trait of the file by its identity
/// (`@closures::Callback`), beside the last segment of its path.
const FILE_TRAIT: char = '@';

/// `by_param` with, for every bound that names a trait of the file, the
/// supertraits it declares, and theirs (`T: Callback` with
/// `trait Callback: Fn()` brings `Fn`). A bound is followed by the trait it
/// resolves to, not by its name, so a trait of the same name in another module
/// brings nothing (#2007).
fn with_supertraits(
  mut by_param: BTreeMap<String, BTreeSet<String>>,
  facts: &FileFacts,
) -> BTreeMap<String, BTreeSet<String>> {
  for bounds in by_param.values_mut() {
    let mut pending: Vec<String> =
      bounds.iter().filter_map(|bound| bound.strip_prefix(FILE_TRAIT)).map(ToString::to_string).collect();
    let mut seen: BTreeSet<String> = pending.iter().cloned().collect();
    while let Some(id) = pending.pop() {
      for (name, parent) in facts.traits.supertraits(&id) {
        bounds.extend(implied(&name));
        if let Some(parent) = parent {
          bounds.insert(format!("{FILE_TRAIT}{parent}"));
          if seen.insert(parent.clone()) {
            pending.push(parent);
          }
        }
      }
    }
  }
  by_param
}

/// The bounds of every generic parameter, from the parameter lists and the
/// `where` clauses: the last segment of each trait bound with the traits it
/// implies, and, for a trait of the file, its identity, resolved in `scope`.
fn bounds_by_param(
  generics: &[&Generics],
  scope: &ResolveScope,
  facts: &FileFacts,
) -> BTreeMap<String, BTreeSet<String>> {
  let mut by_param: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
  for generics in generics {
    for param in &generics.params {
      if let GenericParam::Type(param) = param {
        by_param.entry(param.ident.to_string()).or_default().extend(bound_names(param.bounds.iter(), scope, facts));
      }
    }
    for predicate in generics.where_clause.iter().flat_map(|clause| clause.predicates.iter()) {
      if let WherePredicate::Type(predicate) = predicate {
        let name = predicate.bounded_ty.to_token_stream().to_string();
        by_param.entry(name).or_default().extend(bound_names(predicate.bounds.iter(), scope, facts));
      }
    }
  }
  by_param
}

fn bound_names<'b>(
  bounds: impl Iterator<Item = &'b TypeParamBound>,
  scope: &ResolveScope,
  facts: &FileFacts,
) -> Vec<String> {
  let mut names = Vec::new();
  for bound in bounds {
    let TypeParamBound::Trait(bound) = bound else {
      continue;
    };
    let Some(last) = bound.path.segments.last() else {
      continue;
    };
    names.extend(implied(&last.ident.to_string()));
    if let Some(id) = facts.traits.resolve(scope, &bound.path) {
      names.push(format!("{FILE_TRAIT}{id}"));
    }
  }
  names
}

fn implied(bound: &str) -> Vec<String> {
  let names: &[&str] = match bound {
    | "Ord" => &["Ord", "PartialOrd", "Eq", "PartialEq"],
    | "PartialOrd" => &["PartialOrd", "PartialEq"],
    | "Eq" => &["Eq", "PartialEq"],
    | _ => return vec![bound.to_string()],
  };
  names.iter().map(|name| (*name).to_string()).collect()
}

const CLOSURE_TRAITS: [&str; 3] = ["Fn", "FnMut", "FnOnce"];

fn is_closure_type(ty: &Type, by_param: &BTreeMap<String, BTreeSet<String>>) -> bool {
  if let Type::Reference(reference) = ty {
    return is_closure_type(&reference.elem, by_param);
  }
  if let Type::Path(path) = ty
    && path.qself.is_none()
    && let Some(ident) = path.path.get_ident()
    && let Some(bounds) = by_param.get(&ident.to_string())
  {
    return bounds.iter().any(|bound| CLOSURE_TRAITS.contains(&bound.as_str()));
  }
  struct Finder(bool);
  impl<'ast> Visit<'ast> for Finder {
    fn visit_trait_bound(&mut self, bound: &'ast syn::TraitBound) {
      if bound.path.segments.last().is_some_and(|segment| CLOSURE_TRAITS.contains(&segment.ident.to_string().as_str()))
      {
        self.0 = true;
      }
      visit::visit_trait_bound(self, bound);
    }
  }
  let mut finder = Finder(false);
  finder.visit_type(ty);
  finder.0
}

#[derive(Default)]
struct Bindings {
  names: BTreeSet<String>,
}

impl<'ast> Visit<'ast> for Bindings {
  fn visit_pat_ident(&mut self, pat: &'ast PatIdent) {
    self.names.insert(pat.ident.to_string());
    visit::visit_pat_ident(self, pat);
  }

  fn visit_item(&mut self, _item: &'ast syn::Item) {}
}
