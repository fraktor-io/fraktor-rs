// SPDX-License-Identifier: Apache-2.0
//! `drop-isolated-functions`: where a function of the user lies next to another user value, each has its own guard.
//! The reasons, the tables and the limits are in `notes/drop-isolated-functions.md`.
use std::{collections::BTreeSet, path::Path};

use proc_macro2::{TokenStream, TokenTree};
use quote::ToTokens;
use syn::{
  Expr, ExprAsync, ExprCall, ExprClosure, ExprLit, Field, Fields, File, Generics, Ident, Item, ItemEnum, ItemImpl,
  ItemStruct, ItemType, Lit, Type,
  visit::{self, Visit},
};

use crate::{
  ast,
  check_context::CheckContext,
  cohesion::checkout_root,
  position::Position,
  rule::Rule,
  rules::{
    body_uses::Body,
    drop_isolated_field::{self, GUARDS, TypeParams, held_types, is_one_of},
    guarded_names::dropped_in_one_go,
    user_params::{FUNCTIONS, Function, is_bounded, is_owned, names_function, param_name},
  },
  sink::Sink,
  source_file::SourceFile,
};

pub(crate) const ID: &str = "drop-isolated-functions";

/// Types and aliases that other files name, each with the file that says whether its function has a guard.
const HOLDERS: [(&str, &str); 4] = [
  ("CompletionMatcher", "crates/stream/kernel/src/kernel/actor_interop/completion_matcher.rs"),
  ("FailureMatcher", "crates/stream/kernel/src/kernel/actor_interop/failure_matcher.rs"),
  ("SinkDelivery", "crates/stream/kernel/src/kernel/actor_interop/plain_sink_core.rs"),
  ("StageTarget", "crates/stream/kernel/src/kernel/actor_interop/stage_target.rs"),
];

/// The bound of a type that has no `Drop`.
const COPY: [&str; 1] = ["Copy"];

/// What is wrong with a field and with a captured parameter.
const PROBLEM: &str = "is, or lies next to, a function of the user, and has no `UserValue` or `DropOneByOne`";

/// What is wrong with a parameter in a guard that holds another one as well.
const SHARED: &str = "is, or lies next to, a function of the user, and shares its guard";

pub(crate) struct DropIsolatedFunctions;

impl Rule for DropIsolatedFunctions {
  fn id(&self) -> &'static str {
    ID
  }

  fn help(&self) -> &'static str {
    "Give each value a guard of its own (`fraktor_actor_kernel::kernel`): write the field as `UserValue<Arc<dyn Fn(..)>>` or `DropOneByOne<Option<..>>`, and shadow what a `move` closure or an `async move` block takes with `let on_failure = UserValue::new(on_failure);` in front of it. An `async fn` cannot do that, so make it a plain `fn` that returns such a block."
  }

  fn check(&self, file: &SourceFile, cx: &CheckContext<'_>, sink: &mut Sink) {
    let absolute = cx.workspace.canonical_key(file.path());
    let checkout = checkout_root(&absolute);
    let Ok(path) = absolute.strip_prefix(checkout) else { return };
    let Some(ast) = file.ast().filter(|_| drop_isolated_field::is_in_scope(path)) else { return };
    let mut names = FunctionNames::of(ast);
    let holders =
      HOLDERS.iter().filter(|(name, home)| file.text().contains(name) && is_open(name, &checkout.join(home)));
    names.aliases.extend(holders.map(|(name, _)| name.to_string()));
    Items { names: &names, sink }.visit_file(ast);
    Function::each(ast, |function| check_captures(function, &names, sink));
  }
}

/// The names that stand for a function of the user in one file, whatever item they belong to.
#[derive(Clone, Default)]
struct FunctionNames {
  /// Type parameters that a `struct`, an `enum` or an `impl` bounds by `Fn`, `FnMut` or `FnOnce`, and not by `Copy`.
  /// Those of a function count in that function only.
  params: BTreeSet<String>,
  /// The `type` aliases of a function, and the names of `HOLDERS` whose function has no guard.
  aliases: BTreeSet<String>,
}

impl FunctionNames {
  fn of(file: &File) -> Self {
    let mut names = Self::default();
    names.visit_file(file);
    names
  }

  fn add_params(&mut self, generics: &Generics) {
    let params = generics.type_params().map(|param| &param.ident);
    let params = params.filter(|name| is_bounded(generics, name, &FUNCTIONS) && !is_bounded(generics, name, &COPY));
    self.params.extend(params.map(Ident::to_string));
  }

  /// The names in `function`, whose own bounds count as well. A function that is `Copy` has no `Drop`.
  fn within(&self, function: &Function<'_>) -> Self {
    let mut names = self.clone();
    for name in function.type_params() {
      if function.is_bounded(name, &COPY) {
        names.params.remove(&name.to_string());
      } else if function.is_bounded(name, &FUNCTIONS) {
        names.params.insert(name.to_string());
      }
    }
    names
  }

  /// Whether the drop of a `ty` drops a function of the user outside a guard.
  fn holds_function(&self, ty: &Type) -> bool {
    let is_function = match ty {
      | Type::TraitObject(object) => names_function(&object.bounds),
      | Type::ImplTrait(code) => names_function(&code.bounds),
      | Type::Path(path) => {
        path.path.get_ident().is_some_and(|name| self.params.contains(&name.to_string()))
          || path.path.segments.last().is_some_and(|last| self.aliases.contains(&last.ident.to_string()))
      },
      | _ => false,
    };
    is_function || !is_one_of(ty, &GUARDS) && held_types(ty).into_iter().any(|held| self.holds_function(held))
  }

  /// The user values that the drop of a `ty` drops in one go, each as whether it is a function: those of each part of a
  /// tuple or an array, and one for any other type that holds some. A guard is there for one value, so it counts only
  /// when that value has several.
  fn values(&self, ty: &Type, scope: &TypeParams<'_>) -> Vec<bool> {
    match ty {
      | Type::Tuple(tuple) => return tuple.elems.iter().flat_map(|part| self.values(part, scope)).collect(),
      | Type::Array(array) => return self.values(&array.elem, scope).repeat(shown_len(&array.len)),
      | Type::Paren(inner) => return self.values(&inner.elem, scope),
      | _ => {},
    }
    let is_one_by_one = is_one_of(ty, &["DropOneByOne"]);
    let inside = held_types(ty).into_iter().map(|held| match held {
      | Type::Array(array) if is_one_by_one => self.values(&array.elem, scope),
      | held => self.values(held, scope),
    });
    let is_function = self.holds_function(ty);
    let one = (is_function || scope.holds_payload(ty)).then_some(is_function);
    inside.into_iter().find(|values| is_side_by_side(values)).unwrap_or_else(|| one.into_iter().collect())
  }

  /// The same for the written type of a parameter, which may be an `impl Trait`.
  fn values_of_param(&self, ty: &Type, scope: &TypeParams<'_>) -> Vec<bool> {
    let values = self.values(ty, scope);
    if values.is_empty() && is_owned(ty, scope) { vec![false] } else { values }
  }

  /// The same for what `into_inner` takes out of a parameter: what is in the guard that its written type is, or else
  /// the parameter itself, which the body put into a guard.
  fn values_taken_out(&self, ty: &Type, scope: &TypeParams<'_>) -> Vec<bool> {
    if !is_one_of(ty, &GUARDS) {
      return self.values_of_param(ty, scope);
    }
    held_types(ty).into_iter().flat_map(|held| self.values_of_param(held, scope)).collect()
  }
}

/// How often the value of an array counts: two stand for any number that is not written as 0 or 1.
fn shown_len(len: &Expr) -> usize {
  match len {
    | Expr::Lit(ExprLit { lit: Lit::Int(len), .. }) => len.base10_parse().map_or(2, |len: usize| len.min(2)),
    | _ => 2,
  }
}

impl<'ast> Visit<'ast> for FunctionNames {
  fn visit_item_struct(&mut self, item: &'ast ItemStruct) {
    self.add_params(&item.generics);
  }

  fn visit_item_enum(&mut self, item: &'ast ItemEnum) {
    self.add_params(&item.generics);
  }

  fn visit_item_impl(&mut self, item: &'ast ItemImpl) {
    self.add_params(&item.generics);
    visit::visit_item_impl(self, item);
  }

  fn visit_item_type(&mut self, item: &'ast ItemType) {
    if Self::default().holds_function(&item.ty) {
      self.aliases.insert(item.ident.to_string());
    }
  }
}

/// Whether the file at `home` holds a function without a guard, in a field or behind the alias `name`. A file that is
/// gone tells nothing, so the name counts.
fn is_open(name: &str, home: &Path) -> bool {
  let Ok(home) = SourceFile::load(home) else { return true };
  let Some(file) = home.ast() else { return true };
  let names = FunctionNames::of(file);
  let mut fields = OpenFields { is_open: names.aliases.contains(name), names };
  fields.visit_file(file);
  fields.is_open
}

/// Whether a field holds a function without a guard.
struct OpenFields {
  names: FunctionNames,
  is_open: bool,
}

impl<'ast> Visit<'ast> for OpenFields {
  fn visit_field(&mut self, field: &'ast Field) {
    self.is_open |= self.names.holds_function(&field.ty);
  }
}

struct Items<'a> {
  names: &'a FunctionNames,
  sink: &'a mut Sink,
}

impl Items<'_> {
  fn check_fields(&mut self, owner: &str, generics: &Generics, fields: &Fields) {
    let scope = TypeParams::of([generics]).without(|name| is_bounded(generics, name, &COPY));
    let (mut held, mut all) = (Vec::new(), Vec::new());
    for (index, field) in fields.iter().enumerate() {
      let values = self.names.values(&field.ty, &scope);
      if !values.is_empty() {
        let name = field.ident.as_ref().map_or_else(|| index.to_string(), Ident::to_string);
        held.push((name, ast::decl_start(field)));
        all.extend(values);
      }
    }
    if is_side_by_side(&all) {
      for (name, position) in held {
        self.sink.report(position, format!("field `{name}` of `{owner}` {PROBLEM}"));
      }
    }
  }
}

impl<'ast> Visit<'ast> for Items<'_> {
  fn visit_item_struct(&mut self, item: &'ast ItemStruct) {
    self.check_fields(&item.ident.to_string(), &item.generics, &item.fields);
  }

  fn visit_item_enum(&mut self, item: &'ast ItemEnum) {
    for variant in &item.variants {
      self.check_fields(&format!("{}::{}", item.ident, variant.ident), &item.generics, &variant.fields);
    }
  }
}

/// Whether there are two user values, one of which is a function. Two plain values are the business of other rules.
fn is_side_by_side(are_functions: &[bool]) -> bool {
  are_functions.len() > 1 && are_functions.contains(&true)
}

/// Reports the parameters that one `move` closure, one `async move` block, one guard or the future of an `async fn` takes
/// side by side.
fn check_captures(function: &Function<'_>, names: &FunctionNames, sink: &mut Sink) {
  let names = names.within(function);
  let scope = function.scope();
  // The future takes every parameter before the body runs, so no guard in the body counts.
  let is_async = function.sig.asyncness.is_some();
  if is_async {
    let held = function.typed_params().map(|param| (param, names.values_of_param(&param.ty, &scope)));
    let held = held.filter(|(_, values)| !values.is_empty());
    let receiver = function.owned_receiver().map(|receiver| {
      let holds_function = function.self_ty.is_some_and(|ty| names.holds_function(ty));
      (ast::start(receiver), "self".to_string(), vec![holds_function])
    });
    let params = held.map(|(param, values)| (ast::start(&param.pat), param_name(param), values));
    let held: Vec<_> = receiver.into_iter().chain(params).collect();
    if is_side_by_side(&held.iter().flat_map(|(_, _, values)| values).copied().collect::<Vec<_>>()) {
      for (position, name, _) in held {
        let message = format!("`{name}` in the future of `async fn {}` {PROBLEM}", function.sig.ident);
        sink.report(position, message);
      }
    }
  }
  let body = Body::with_captures(function.block);
  let params = function.typed_params().map(|param| Param {
    name: param_name(param),
    values: names.values_of_param(&param.ty, &scope),
    taken_out: names.values_taken_out(&param.ty, &scope),
  });
  let params = params.collect();
  Captures { function: &function.sig.ident, is_async, params, body, sink }.visit_block(function.block);
}

/// A parameter and its user values, each as whether it is a function.
struct Param {
  name: String,
  /// Those outside a guard. A parameter whose written type is a guard has none.
  values: Vec<bool>,
  /// Those that `into_inner` takes out.
  taken_out: Vec<bool>,
}

struct Captures<'a> {
  function: &'a Ident,
  /// Whether the function is an `async fn`, whose future took the parameters before a closure in the body does.
  is_async: bool,
  params: Vec<Param>,
  body: Body,
  sink: &'a mut Sink,
}

impl Captures<'_> {
  /// The `owner` at `position` takes the user values of each parameter that `taken` gives.
  fn check<F>(&mut self, position: Position, owner: &str, problem: &str, taken: F)
  where
    F: for<'p> Fn(&Body, &'p Param) -> &'p [bool],
  {
    let taken = self.params.iter().map(|param| (&param.name, taken(&self.body, param)));
    let taken: Vec<_> = taken.filter(|(_, values)| !values.is_empty()).collect();
    if is_side_by_side(&taken.iter().flat_map(|(_, values)| *values).copied().collect::<Vec<_>>()) {
      for (name, _) in taken {
        self.sink.report(position, format!("`{name}` in {owner} of `{}` {problem}", self.function));
      }
    }
  }

  /// The same for what the `body` of a closure or a block names, unless it went into a guard first.
  fn check_body(&mut self, position: Position, owner: &str, body: TokenStream) {
    if self.is_async {
      return;
    }
    let mut names = BTreeSet::new();
    read_names(body, &mut names);
    self.check(position, owner, PROBLEM, |body, param| {
      if names.contains(&param.name) && !body.is_kept_first(&param.name) { &param.values } else { &[] }
    });
  }
}

impl<'ast> Visit<'ast> for Captures<'_> {
  /// A nested item is no part of the body. Its functions are checked by themselves.
  fn visit_item(&mut self, _: &'ast Item) {}

  /// A guard drops what it gets in one go. What already has a guard may go into another one, unless it is taken out.
  fn visit_expr_call(&mut self, call: &'ast ExprCall) {
    let end = ast::end(call);
    for taken in dropped_in_one_go(call) {
      self.check(ast::start(call), "one guard", SHARED, |body, param| {
        let named = taken.iter().filter(|taken| taken.name == param.name);
        let is_guarded = body.guard(&param.name).is_some_and(|guard| guard.covers(end, &[]));
        match named.map(|taken| taken.is_taken_out).max() {
          | Some(true) => &param.taken_out,
          | Some(false) if !is_guarded => &param.values,
          | _ => &[],
        }
      });
    }
    visit::visit_expr_call(self, call);
  }

  /// A closure or a block inside a `move` closure gets its values from that one, so only the outer one counts.
  fn visit_expr_closure(&mut self, closure: &'ast ExprClosure) {
    if closure.capture.is_none() {
      return visit::visit_expr_closure(self, closure);
    }
    self.check_body(ast::start(closure), "a `move` closure", closure.body.to_token_stream());
  }

  /// The future holds what it took until somebody polls it, as a closure does until somebody calls it.
  fn visit_expr_async(&mut self, future: &'ast ExprAsync) {
    if future.capture.is_none() {
      return visit::visit_expr_async(self, future);
    }
    self.check_body(ast::start(future), "an `async move` block", future.block.to_token_stream());
  }
}

/// Each name in `tokens` that is no member behind a `.`.
fn read_names(tokens: TokenStream, names: &mut BTreeSet<String>) {
  let mut is_member = false;
  for token in tokens {
    match &token {
      | TokenTree::Group(group) => read_names(group.stream(), names),
      | TokenTree::Ident(name) if !is_member => {
        names.insert(name.to_string());
      },
      | _ => {},
    }
    is_member = matches!(&token, TokenTree::Punct(punct) if punct.as_char() == '.');
  }
}
