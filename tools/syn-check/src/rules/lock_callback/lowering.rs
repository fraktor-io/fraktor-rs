use std::collections::{BTreeMap, BTreeSet};

use syn::{
  Expr, Member, Path, Type, TypeParamBound, UnOp,
  visit::{self, Visit},
};
use syn_check_judge::{
  replaced_drop::{
    self, Assign, Binding, BindingKind, Context, FieldDecl, FieldRef, Generic, LOCK_CALLBACK, Name, Place, Root, Step,
    Trait, TyNode,
  },
  section_drop::{self, PathFate, SECTION_DROP, SectionCheck},
};

use super::{
  Alias, ResolveScope,
  fn_context::{FnContext, names_runnable},
  positional_args,
  user_call::{FieldUse, strip_parens},
};

/// A `let` binding of the scan, as the judge reads it.
pub(super) struct ScopeBinding<'b> {
  pub(super) name: Option<&'b str>,
  pub(super) kind: BindingKind,
  pub(super) fields: &'b [FieldUse],
}

/// The field whose old value an assignment to `left` drops under a guard,
/// judged by lock-callback (a) in `syn_check_judge`. `live` is whether a guard
/// is alive or the assignment is in a `with` section.
pub(super) fn replaced_drop(
  left: &Expr,
  live: bool,
  bindings: &[ScopeBinding<'_>],
  cx: &FnContext<'_>,
) -> Option<String> {
  let mut names = Names::default();
  let mut aliases = AliasParts::default();
  let self_struct = cx.self_struct().map(|name| names.id(name));
  let context = Context {
    fields: cx
      .owned_fields()
      .iter()
      .map(|field| FieldDecl {
        owner: names.id(&field.owner),
        name: names.id(&field.name),
        generics: generics(&cx.struct_generics(&field.owner), &mut names),
        ty: type_nodes(&field.ty, &field.owner, cx, &mut aliases, &mut names),
      })
      .collect(),
    generics: generics(cx.generics(), &mut names),
    bindings: bindings
      .iter()
      .map(|binding| Binding {
        name: binding.name.map(|name| names.id(name)),
        kind: binding.kind,
        fields: binding.fields.iter().filter_map(|field| field_ref(field, self_struct, &mut names)).collect(),
      })
      .collect(),
  };
  let assign = Assign { live, place: place(left, self_struct, &mut names) };
  replaced_drop::judge(&LOCK_CALLBACK, &context, &assign).map(|field| names.name(field).to_string())
}

/// Lowers one candidate parameter and its control-flow path fates inside a
/// `with` section, and asks `syn_check_judge::section_drop::judge` whether
/// dropping the parameter inside the section is a violation (#1424).
pub(super) fn section_drop_judge(
  param_name: &str,
  param_ty: &Type,
  shadowed: bool,
  captured_by_value: bool,
  paths: Vec<PathFate>,
  cx: &FnContext<'_>,
) -> Option<String> {
  if shadowed || !captured_by_value {
    return None;
  }
  let mut names = Names::default();
  let mut aliases = AliasParts::default();
  let scope = cx.scope();
  let hidden: BTreeSet<String> = cx.generics().keys().cloned().collect();
  let mut ref_cache = RefAliasCache::default();
  let is_reference = is_reference_type(param_ty, scope, &hidden, cx, &mut ref_cache);
  let ty = nodes(param_ty, scope, &hidden, cx, &mut aliases, &mut names);
  let check = SectionCheck {
    param_name: names.id(param_name),
    is_reference,
    ty,
    generics: generics(cx.generics(), &mut names),
    shadowed,
    captured_by_value,
    paths,
  };
  section_drop::judge(&SECTION_DROP, &check).map(|id| names.name(id).to_string())
}

#[derive(Clone, Copy)]
enum AliasRefShape {
  AlwaysRef,
  NeverRef,
  FromParam(usize),
}

#[derive(Default)]
struct RefAliasCache {
  shapes: BTreeMap<String, Option<AliasRefShape>>,
  defaults: BTreeMap<(String, usize), Option<bool>>,
}

fn is_reference_type(
  ty: &Type,
  scope: &ResolveScope,
  hidden: &BTreeSet<String>,
  cx: &FnContext<'_>,
  cache: &mut RefAliasCache,
) -> bool {
  match ty {
    | Type::Reference(_) => true,
    | Type::Paren(paren) => is_reference_type(&paren.elem, scope, hidden, cx, cache),
    | Type::Group(group) => is_reference_type(&group.elem, scope, hidden, cx, cache),
    | Type::Path(path) if path.qself.is_none() => {
      let is_hidden = path.path.leading_colon.is_none()
        && path.path.segments.first().is_some_and(|segment| hidden.contains(&segment.ident.to_string()));
      if is_hidden {
        return false;
      }
      let Some((id, alias)) = cx.resolve_alias(scope, &path.path) else {
        return false;
      };
      match alias_ref_shape(&id, alias, cx, cache) {
        | AliasRefShape::AlwaysRef => true,
        | AliasRefShape::NeverRef => false,
        | AliasRefShape::FromParam(index) => {
          let Some(last) = path.path.segments.last() else {
            return false;
          };
          let given = positional_args(&last.arguments);
          match (given.get(index), alias.params.get(index).and_then(|param| param.default.as_ref())) {
            | (Some(Some(arg)), _) => is_reference_type(arg, scope, hidden, cx, cache),
            | (None, Some(default)) => default_is_reference(&id, index, alias, default, cx, cache),
            | _ => false,
          }
        },
      }
    },
    | _ => false,
  }
}

fn alias_ref_shape(id: &str, alias: &Alias, cx: &FnContext<'_>, cache: &mut RefAliasCache) -> AliasRefShape {
  if let Some(cached) = cache.shapes.get(id) {
    return cached.unwrap_or(AliasRefShape::NeverRef);
  }
  cache.shapes.insert(id.to_string(), None);
  let params = param_names(alias);
  let hidden = param_set(alias);
  let shape = type_ref_shape(&alias.ty, &alias.scope, &params, &hidden, cx, cache);
  cache.shapes.insert(id.to_string(), Some(shape));
  shape
}

fn type_ref_shape(
  ty: &Type,
  scope: &ResolveScope,
  params: &[String],
  hidden: &BTreeSet<String>,
  cx: &FnContext<'_>,
  cache: &mut RefAliasCache,
) -> AliasRefShape {
  match ty {
    | Type::Reference(_) => AliasRefShape::AlwaysRef,
    | Type::Paren(paren) => type_ref_shape(&paren.elem, scope, params, hidden, cx, cache),
    | Type::Group(group) => type_ref_shape(&group.elem, scope, params, hidden, cx, cache),
    | Type::Path(path) if path.qself.is_none() => {
      if let Some(ident) = path.path.get_ident() {
        let name = ident.to_string();
        if let Some(index) = params.iter().position(|param| param == &name) {
          return AliasRefShape::FromParam(index);
        }
      }
      let is_hidden = path.path.leading_colon.is_none()
        && path.path.segments.first().is_some_and(|segment| hidden.contains(&segment.ident.to_string()));
      if is_hidden {
        return AliasRefShape::NeverRef;
      }
      let Some((id, alias)) = cx.resolve_alias(scope, &path.path) else {
        return AliasRefShape::NeverRef;
      };
      match alias_ref_shape(&id, alias, cx, cache) {
        | AliasRefShape::AlwaysRef => AliasRefShape::AlwaysRef,
        | AliasRefShape::NeverRef => AliasRefShape::NeverRef,
        | AliasRefShape::FromParam(index) => {
          let Some(last) = path.path.segments.last() else {
            return AliasRefShape::NeverRef;
          };
          let given = positional_args(&last.arguments);
          match (given.get(index), alias.params.get(index).and_then(|param| param.default.as_ref())) {
            | (Some(Some(arg)), _) => type_ref_shape(arg, scope, params, hidden, cx, cache),
            | (None, Some(default)) => {
              if default_is_reference(&id, index, alias, default, cx, cache) {
                AliasRefShape::AlwaysRef
              } else {
                AliasRefShape::NeverRef
              }
            },
            | _ => AliasRefShape::NeverRef,
          }
        },
      }
    },
    | _ => AliasRefShape::NeverRef,
  }
}

fn default_is_reference(
  id: &str,
  index: usize,
  alias: &Alias,
  default: &Type,
  cx: &FnContext<'_>,
  cache: &mut RefAliasCache,
) -> bool {
  let key = (id.to_string(), index);
  if let Some(cached) = cache.defaults.get(&key) {
    return cached.unwrap_or(false);
  }
  cache.defaults.insert(key.clone(), None);
  let hidden = param_set(alias);
  let result = is_reference_type(default, &alias.scope, &hidden, cx, cache);
  cache.defaults.insert(key, Some(result));
  result
}

fn generics(by_param: &BTreeMap<String, BTreeSet<String>>, names: &mut Names) -> Vec<Generic> {
  by_param
    .iter()
    .map(|(name, bounds)| Generic {
      name: names.id(name),
      bounds: bounds.iter().map(|bound| trait_of(bound)).collect(),
    })
    .collect()
}

/// The field a use refers to. A positional field (`.0`) is looked up only in
/// the struct that owns it, since tuples of every type share the index names.
fn field_ref(field: &FieldUse, self_struct: Option<Name>, names: &mut Names) -> Option<FieldRef> {
  let owner = if field.on_self { self_struct } else { None };
  if field.positional && owner.is_none() {
    return None;
  }
  Some(FieldRef { name: names.id(&field.name), owner })
}

#[derive(Default)]
struct Names {
  ids: BTreeMap<String, Name>,
  names: Vec<String>,
}

impl Names {
  fn id(&mut self, name: &str) -> Name {
    if let Some(id) = self.ids.get(name) {
      return *id;
    }
    let id = Name::try_from(self.names.len()).expect("fewer than 2^32 names in a file");
    self.ids.insert(name.to_string(), id);
    self.names.push(name.to_string());
    id
  }

  fn name(&self, id: Name) -> &str {
    &self.names[id as usize]
  }
}

/// The closure trait a bound names, or `Other`. The bounds of the generics in
/// scope already hold the supertraits of the traits of the file they name
/// (`FnContext::generics`), so a bound on `trait Callback: Fn()` brings `Fn`
/// there.
fn trait_of(name: &str) -> Trait {
  match name {
    | "Fn" => Trait::Fn,
    | "FnMut" => Trait::FnMut,
    | "FnOnce" => Trait::FnOnce,
    | _ => Trait::Other,
  }
}

/// The steps of a place expression, outermost first, down to the first
/// expression that is not a field, method call, index, `?`, borrow, unary
/// operator, parenthesis or group.
fn place(expr: &Expr, self_struct: Option<Name>, names: &mut Names) -> Place {
  let mut steps = Vec::new();
  let mut current = expr;
  loop {
    current = match current {
      | Expr::Field(field) => {
        let on_self = matches!(strip_parens(&field.base), Expr::Path(path) if path.path.is_ident("self"));
        let field_use = match &field.member {
          | Member::Named(name) => FieldUse { name: name.to_string(), on_self, positional: false },
          | Member::Unnamed(index) => FieldUse { name: index.index.to_string(), on_self, positional: true },
        };
        steps.push(match field_ref(&field_use, self_struct, names) {
          | Some(field) => Step::Field(field),
          | None => Step::Unnamed,
        });
        &field.base
      },
      | Expr::MethodCall(call) => {
        steps.push(Step::MethodCall);
        &call.receiver
      },
      | Expr::Index(index) => {
        steps.push(Step::Index);
        &index.expr
      },
      | Expr::Try(expr_try) => {
        steps.push(Step::Try);
        &expr_try.expr
      },
      | Expr::Reference(reference) => {
        steps.push(Step::Reference);
        &reference.expr
      },
      | Expr::Unary(unary) => {
        steps.push(if matches!(unary.op, UnOp::Deref(_)) { Step::Deref } else { Step::OtherUnary });
        &unary.expr
      },
      | Expr::Paren(paren) => {
        steps.push(Step::Paren);
        &paren.expr
      },
      | Expr::Group(group) => {
        steps.push(Step::Group);
        &group.expr
      },
      | Expr::Path(path) => {
        let root = match path.path.get_ident() {
          | Some(ident) => Root::Ident(names.id(&ident.to_string())),
          | None => Root::Path,
        };
        return Place { steps, root };
      },
      | _ => return Place { steps, root: Root::Other },
    };
  }
}

/// The subterms of a declared type that can make it hold foreign code: every
/// trait object, every trait bound, and every path of one segment outside a
/// trait object (`F` in `Vec<F>`). A same-file alias brings the subterms of the
/// type it stands for, with each of its type parameters replaced by the
/// subterms of the argument in its place (`Slot<F>` with
/// `type Slot<T> = Option<T>` brings `F`, not `T`). A type parameter of the
/// struct that declares the field hides an alias of the same name.
fn type_nodes(ty: &Type, owner: &str, cx: &FnContext<'_>, aliases: &mut AliasParts, names: &mut Names) -> Vec<TyNode> {
  let hidden: BTreeSet<String> = cx.struct_params(owner).into_iter().collect();
  let scope = cx.struct_scope(owner);
  nodes(ty, scope, &hidden, cx, aliases, names)
}

/// The subterms of `ty`, written in `scope` where `hidden` names type
/// parameters. A `Runnable` is an `FnOnce()` whose type is erased, so one that
/// the type owns counts as a closure (#2617). One behind a reference does not.
fn nodes(
  ty: &Type,
  scope: &ResolveScope,
  hidden: &BTreeSet<String>,
  cx: &FnContext<'_>,
  aliases: &mut AliasParts,
  names: &mut Names,
) -> Vec<TyNode> {
  parts(ty, scope, &[], hidden, cx, aliases, names)
    .into_iter()
    .filter_map(|part| match part {
      | Part::Node(node) => Some(node),
      | Part::Runnable => cx.owns_runnable(ty, scope, hidden).then_some(TyNode::Bound(Trait::FnOnce)),
      | Part::Param(_) => None,
    })
    .collect()
}

/// A subterm of a type, or the place of an alias's type parameter.
#[derive(Clone, Copy)]
enum Part {
  Node(TyNode),
  /// A `Runnable`, owned or behind a reference.
  Runnable,
  /// The `index`-th type parameter of the alias being expanded.
  Param(usize),
}

fn param_names(alias: &Alias) -> Vec<String> {
  alias.params.iter().map(|param| param.name.clone()).collect()
}

fn param_set(alias: &Alias) -> BTreeSet<String> {
  alias.params.iter().map(|param| param.name.clone()).collect()
}

/// Adds `part` unless an equal part is there. The judge only asks whether any
/// part holds foreign code, so a repeated part adds nothing, and keeping one of
/// each keeps an alias used twice per level (`type A2 = (A1, A1)`) from
/// doubling the parts at every level.
fn push_unique(parts: &mut Vec<Part>, part: Part) {
  if !parts.iter().any(|known| same_part(*known, part)) {
    parts.push(part);
  }
}

fn same_part(a: Part, b: Part) -> bool {
  match (a, b) {
    | (Part::Param(a), Part::Param(b)) => a == b,
    | (Part::Runnable, Part::Runnable) => true,
    | (Part::Node(TyNode::TraitObject), Part::Node(TyNode::TraitObject))
    | (Part::Node(TyNode::Other), Part::Node(TyNode::Other)) => true,
    | (Part::Node(TyNode::Ident(a)), Part::Node(TyNode::Ident(b))) => a == b,
    | (Part::Node(TyNode::Bound(a)), Part::Node(TyNode::Bound(b))) => same_trait(a, b),
    | _ => false,
  }
}

fn same_trait(a: Trait, b: Trait) -> bool {
  matches!(
    (a, b),
    (Trait::Fn, Trait::Fn)
      | (Trait::FnMut, Trait::FnMut)
      | (Trait::FnOnce, Trait::FnOnce)
      | (Trait::Other, Trait::Other)
  )
}

/// The parts of every alias of the file met so far, computed once each. An
/// alias that is being expanded maps to `None`, so that a cycle stops.
#[derive(Default)]
struct AliasParts {
  parts: BTreeMap<String, Option<Vec<Part>>>,
  /// The parameters, by alias and position, whose omitted arguments are being
  /// read from their defaults.
  defaulting: BTreeSet<(String, usize)>,
  /// The parts of the defaults read so far, by alias and position.
  defaults: BTreeMap<(String, usize), Vec<Part>>,
}

/// The parts of `ty`, written in `scope`. `params` are the type parameters of
/// the alias whose body `ty` is, `hidden` the names that are type parameters
/// there and so not aliases.
fn parts(
  ty: &Type,
  scope: &ResolveScope,
  params: &[String],
  hidden: &BTreeSet<String>,
  cx: &FnContext<'_>,
  aliases: &mut AliasParts,
  names: &mut Names,
) -> Vec<Part> {
  struct Collector<'n, 'c, 'p> {
    names: &'n mut Names,
    cx: &'c FnContext<'c>,
    aliases: &'n mut AliasParts,
    scope: &'p ResolveScope,
    params: &'p [String],
    hidden: &'p BTreeSet<String>,
    parts: Vec<Part>,
    in_trait_object: usize,
  }
  impl Collector<'_, '_, '_> {
    /// The parts of the alias `path` with its type arguments in place of its
    /// type parameters, or `None` when `path` is not an alias to expand here.
    fn expand(&mut self, path: &Path) -> Option<Vec<Part>> {
      let (id, alias) = self.cx.resolve_alias(self.scope, path)?;
      let body = match self.aliases.parts.get(&id) {
        | Some(Some(body)) => body.clone(),
        | Some(None) => Vec::new(),
        | None => {
          self.aliases.parts.insert(id.clone(), None);
          let body =
            parts(&alias.ty, &alias.scope, &param_names(alias), &param_set(alias), self.cx, self.aliases, self.names);
          self.aliases.parts.insert(id.clone(), Some(body.clone()));
          body
        },
      };
      let given = positional_args(&path.segments.last()?.arguments);
      let mut arguments: Vec<Vec<Part>> = Vec::new();
      for (index, param) in alias.params.iter().enumerate() {
        let filled = match (given.get(index), &param.default) {
          | (Some(Some(argument)), _) => {
            parts(argument, self.scope, self.params, self.hidden, self.cx, self.aliases, self.names)
          },
          // A default is written in the alias, where earlier parameters are in
          // scope; their arguments take their places.
          | (None, Some(default)) => {
            let Some(written) = self.default_parts(&id, index, alias, default) else {
              arguments.push(Vec::new());
              continue;
            };
            let mut filled = Vec::new();
            for part in written {
              match part {
                | Part::Param(earlier) => {
                  for argument in arguments.get(earlier).into_iter().flatten() {
                    push_unique(&mut filled, *argument);
                  }
                },
                | node => push_unique(&mut filled, node),
              }
            }
            filled
          },
          | _ => Vec::new(),
        };
        arguments.push(filled);
      }
      let mut expanded = Vec::new();
      for part in body {
        match part {
          | Part::Param(index) => {
            for argument in arguments.get(index).into_iter().flatten() {
              push_unique(&mut expanded, *argument);
            }
          },
          | node => push_unique(&mut expanded, node),
        }
      }
      Some(expanded)
    }

    /// The parts of the default of the `index`-th parameter of the alias
    /// `id`, as written in the alias: they do not depend on the use, so they
    /// are read once per parameter. A default that leads back to the same
    /// parameter of the same alias (`type R<T = R> = T`) stops there with
    /// `None`. Only such a cycle stops: the other parameters still read their
    /// defaults, so an expansion met inside a default is complete unless it is
    /// on that cycle, and a type on a cycle of defaults is not a valid type.
    fn default_parts(&mut self, id: &str, index: usize, alias: &Alias, default: &Type) -> Option<Vec<Part>> {
      let key = (id.to_string(), index);
      if let Some(known) = self.aliases.defaults.get(&key) {
        return Some(known.clone());
      }
      if !self.aliases.defaulting.insert(key.clone()) {
        return None;
      }
      let written =
        parts(default, &alias.scope, &param_names(alias), &param_set(alias), self.cx, self.aliases, self.names);
      self.aliases.defaulting.remove(&key);
      self.aliases.defaults.insert(key, written.clone());
      Some(written)
    }

    fn push(&mut self, part: Part) {
      push_unique(&mut self.parts, part);
    }
  }
  impl<'ast> Visit<'ast> for Collector<'_, '_, '_> {
    fn visit_type(&mut self, ty: &'ast Type) {
      if let Type::Path(path) = ty
        && path.qself.is_none()
      {
        if let Some(ident) = path.path.get_ident() {
          let name = ident.to_string();
          if let Some(index) = self.params.iter().position(|param| param == &name) {
            if self.in_trait_object == 0 {
              self.push(Part::Param(index));
            }
            return;
          }
        }
        let is_hidden = path.path.leading_colon.is_none()
          && path.path.segments.first().is_some_and(|segment| self.hidden.contains(&segment.ident.to_string()));
        if !is_hidden && let Some(expanded) = self.expand(&path.path) {
          for part in expanded {
            self.push(part);
          }
          return;
        }
        if !is_hidden && names_runnable(&path.path) {
          self.push(Part::Runnable);
        }
        if self.in_trait_object == 0
          && let Some(ident) = path.path.get_ident()
        {
          let id = self.names.id(&ident.to_string());
          self.push(Part::Node(TyNode::Ident(id)));
        }
      }
      visit::visit_type(self, ty);
    }

    fn visit_type_trait_object(&mut self, object: &'ast syn::TypeTraitObject) {
      self.push(Part::Node(TyNode::TraitObject));
      self.in_trait_object += 1;
      visit::visit_type_trait_object(self, object);
      self.in_trait_object -= 1;
    }

    fn visit_type_param_bound(&mut self, bound: &'ast TypeParamBound) {
      if let TypeParamBound::Trait(bound) = bound
        && let Some(segment) = bound.path.segments.last()
      {
        let mut kind = trait_of(&segment.ident.to_string());
        if matches!(kind, Trait::Other) && self.cx.has_closure_supertrait(self.scope, &bound.path) {
          kind = Trait::Fn;
        }
        self.push(Part::Node(TyNode::Bound(kind)));
      }
      visit::visit_type_param_bound(self, bound);
    }
  }
  let mut collector = Collector { names, cx, aliases, scope, params, hidden, parts: Vec::new(), in_trait_object: 0 };
  collector.visit_type(ty);
  collector.parts
}
