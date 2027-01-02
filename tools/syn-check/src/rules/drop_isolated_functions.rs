// SPDX-License-Identifier: Apache-2.0
//! `drop-isolated-functions`: where a function of the user lies next to another user value, each has its own guard.
//! The reasons, the tables and the limits are in `notes/drop-isolated-functions.md`.
use std::{collections::BTreeSet, path::Path};

use proc_macro2::{TokenStream, TokenTree};
use quote::ToTokens;
use syn::{
  Expr, ExprAsync, ExprClosure, ExprLit, Field, Fields, File, Generics, Ident, Item, ItemEnum, ItemImpl, ItemStruct,
  ItemType, Lit, Type, TypeArray,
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

  /// The user values outside a guard that the drop of a `ty` drops in one go, and whether each is a function. A tuple
  /// and an array hold theirs side by side, also in a `Box` or an `Option`. Any other type counts as one value.
  fn values_in(&self, ty: &Type, scope: &TypeParams<'_>) -> Vec<bool> {
    let values_in = |held: &Type| self.values_in(held, scope);
    match ty {
      | Type::Tuple(tuple) => return tuple.elems.iter().flat_map(values_in).collect(),
      | Type::Array(array) => return values_in(&array.elem).repeat(repeats(array)),
      | Type::Paren(paren) => return values_in(&paren.elem),
      | Type::Path(_) if !is_one_of(ty, &GUARDS) => {
        let mut inside = held_types(ty).into_iter().map(values_in);
        if let Some(values) = inside.find(|values| is_side_by_side(values)) {
          return values;
        }
      },
      | _ => {},
    }
    let is_function = self.holds_function(ty);
    Vec::from_iter((is_function || scope.holds_payload(ty)).then_some(is_function))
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

/// How often the element of `array` counts. Two stand for every length that is no literal or is a larger one.
fn repeats(array: &TypeArray) -> usize {
  match &array.len {
    | Expr::Lit(ExprLit { lit: Lit::Int(len), .. }) => len.base10_parse().unwrap_or(2).min(2),
    | _ => 2,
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
    let (mut held, mut are_functions) = (Vec::new(), Vec::new());
    for (index, field) in fields.iter().enumerate() {
      let values = self.names.values_in(&field.ty, &scope);
      if !values.is_empty() {
        let name = field.ident.as_ref().map_or_else(|| index.to_string(), Ident::to_string);
        held.push((name, ast::decl_start(field)));
        are_functions.extend(values);
      }
    }
    if is_side_by_side(&are_functions) {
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

/// Reports the parameters that one `move` closure, one `async move` block or the future of an `async fn` takes side by
/// side.
fn check_captures(function: &Function<'_>, names: &FunctionNames, sink: &mut Sink) {
  let names = names.within(function);
  let scope = function.scope();
  let held = function.typed_params().filter_map(|param| {
    let is_function = names.holds_function(&param.ty);
    (is_function || is_owned(param, &scope)).then_some((param, is_function))
  });
  // The future takes every parameter before the body runs, so no guard in the body counts.
  if function.sig.asyncness.is_some() {
    let held: Vec<_> = held.collect();
    if is_side_by_side(&held.iter().map(|(_, is_function)| *is_function).collect::<Vec<_>>()) {
      for (param, _) in held {
        let (name, function) = (param_name(param), &function.sig.ident);
        let message = format!("`{name}` in the future of `async fn {function}` {PROBLEM}");
        sink.report(ast::start(&param.pat), message);
      }
    }
    return;
  }
  let body = Body::with_captures(function.block);
  let params = held.map(|(param, is_function)| (param_name(param), is_function));
  let params = params.filter(|(name, _)| !body.is_kept_first(name)).collect();
  Captures { function: &function.sig.ident, params, sink }.visit_block(function.block);
}

struct Captures<'a> {
  function: &'a Ident,
  /// The unguarded parameters, and whether each is a function.
  params: Vec<(String, bool)>,
  sink: &'a mut Sink,
}

impl Captures<'_> {
  /// `owner` at `position` takes each parameter that its `body` names.
  fn check(&mut self, position: Position, owner: &str, body: TokenStream) {
    let mut names = BTreeSet::new();
    read_names(body, &mut names);
    let taken: Vec<_> = self.params.iter().filter(|(name, _)| names.contains(name)).collect();
    if is_side_by_side(&taken.iter().map(|(_, is_function)| *is_function).collect::<Vec<_>>()) {
      for (name, _) in taken {
        self.sink.report(position, format!("`{name}` in {owner} of `{}` {PROBLEM}", self.function));
      }
    }
  }
}

impl<'ast> Visit<'ast> for Captures<'_> {
  /// A nested item is no part of the body. Its functions are checked by themselves.
  fn visit_item(&mut self, _: &'ast Item) {}

  /// A closure or a block inside a `move` closure gets its values from that one, so only the outer one counts.
  fn visit_expr_closure(&mut self, closure: &'ast ExprClosure) {
    if closure.capture.is_none() {
      return visit::visit_expr_closure(self, closure);
    }
    self.check(ast::start(closure), "a `move` closure", closure.body.to_token_stream());
  }

  /// The future holds what it took until somebody polls it, as a closure does until somebody calls it.
  fn visit_expr_async(&mut self, future: &'ast ExprAsync) {
    if future.capture.is_none() {
      return visit::visit_expr_async(self, future);
    }
    self.check(ast::start(future), "an `async move` block", future.block.to_token_stream());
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
