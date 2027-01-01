// SPDX-License-Identifier: Apache-2.0
//! `drop-isolated-local`: a function guards the user values it takes first, and compares user values in a catcher.
//! The reasons, the tables and the limits are in `notes/drop-isolated-local.md`.
use syn::{
  BinOp, Block, Expr, ExprBinary, ExprCall, FnArg, GenericParam, Generics, Ident, ImplItem, Item, ItemFn, ItemImpl,
  ItemTrait, Macro, Pat, PatType, Signature, Token, TraitItem, Type, TypeParamBound, WherePredicate,
  punctuated::Punctuated,
  visit::{self, Visit},
};

use crate::{
  ast,
  check_context::CheckContext,
  cohesion::checkout_root,
  rule::Rule,
  rules::{
    body_uses::Body,
    drop_isolated_field::{self, GUARDS, TypeParams, bound_names, held_types, is_one_of, type_arguments},
  },
  sink::Sink,
  source_file::SourceFile,
};

pub(crate) const ID: &str = "drop-isolated-local";

/// Traits whose `impl Trait` is code of the user, or hands out values of the user.
const CODE: [&str; 4] = ["Fn", "FnMut", "FnOnce", "Future"];
const ITERATORS: [&str; 2] = ["IntoIterator", "Iterator"];

/// A type parameter with one of these bounds is a plain value: it has no `Drop`, or stands for a text or a number.
const PLAIN_BOUNDS: [&str; 4] = ["Copy", "Into", "AsRef", "TryInto"];

/// The type whose `.text()` runs the `Display` of the user.
const FAILURE: [&str; 1] = ["ActorError"];

/// A type parameter with one of these bounds runs code of the user at `==` and `!=`.
const COMPARABLE: [&str; 2] = ["PartialEq", "Eq"];

/// Where a comparison is checked. In other crates most comparisons next to such a parameter are of plain values.
const OPERATORS: &str = "crates/stream/kernel/src/kernel/operators";

/// Functions that catch the panic of the closure they get, besides `TaskReportPanic::of`.
const CATCHERS: [&str; 5] = ["catch_unwind", "ignore_unwind", "run_user_code", "catching", "catch_panic"];

pub(crate) struct DropIsolatedLocal;

impl Rule for DropIsolatedLocal {
  fn id(&self) -> &'static str {
    ID
  }

  fn help(&self) -> &'static str {
    "Start the body with `let value = UserValue::new(value);` or `DropOneByOne(Some(value))` (`fraktor_actor_kernel::kernel`), one guard for each value, and take it out with `into_inner()` behind what can panic. Write a comparison of user values directly in the closure of a catcher, such as `StreamError::catching(|| key != current)?`."
  }

  fn check(&self, file: &SourceFile, cx: &CheckContext<'_>, sink: &mut Sink) {
    let absolute = cx.workspace.canonical_key(file.path());
    let Ok(path) = absolute.strip_prefix(checkout_root(&absolute)) else { return };
    if let Some(ast) = file.ast().filter(|_| drop_isolated_field::is_in_scope(path)) {
      Functions { is_operator: path.starts_with(OPERATORS), sink }.visit_file(ast);
    }
  }
}

struct Functions<'a> {
  /// Whether the file is below `OPERATORS`.
  is_operator: bool,
  sink: &'a mut Sink,
}

impl Functions<'_> {
  /// Checks one function. `generics` are its own and those of the block around it.
  fn check(&mut self, generics: &[&Generics], sig: &Signature, block: &Block) {
    let has_bound = |name: &Ident, bounds: &[&str]| generics.iter().any(|generics| is_bounded(generics, name, bounds));
    let scope = TypeParams::of(generics.iter().copied()).without(|name| has_bound(name, &PLAIN_BOUNDS));
    let body = Body::of(block);
    for param in sig.inputs.iter().filter_map(|input| by_value(input, &scope)) {
      self.check_param(&sig.ident, param, &body);
    }
    let mut params = generics.iter().flat_map(|generics| generics.type_params());
    if self.is_operator && params.any(|param| has_bound(&param.ident, &COMPARABLE)) {
      Comparisons { function: &sig.ident, catchers: 0, sink: self.sink }.visit_block(block);
    }
  }

  fn check_param(&mut self, function: &Ident, param: &PatType, body: &Body) {
    let name = match &*param.pat {
      | Pat::Ident(pat) => pat.ident.to_string(),
      | _ => "_".to_string(),
    };
    if body.is_guarded_first(&name) {
      return;
    }
    let shown = || body.shown.iter().find(|(shown, _)| *shown == name).map(|(_, operation)| operation);
    // A pattern gives the failure in `Result<ActorError, _>` another name, so any name counts here.
    let text = || {
      let mut texts = body.shown.iter().filter(|(_, operation)| operation == ".text()");
      texts.find(|(shown, _)| holds_failure(&param.ty) && !body.is_guarded_first(shown)).map(|(_, operation)| operation)
    };
    if let Some(operation) = body.asserts.as_ref().or_else(shown).or_else(text) {
      let problem = "does not go into `UserValue::new` or `DropOneByOne` first";
      self
        .sink
        .report(ast::start(&param.pat), format!("`{name}` of `{function}` {problem}, and `{operation}` can panic"));
    }
  }
}

impl<'ast> Visit<'ast> for Functions<'_> {
  fn visit_item_fn(&mut self, item: &'ast ItemFn) {
    self.check(&[&item.sig.generics], &item.sig, &item.block);
    visit::visit_item_fn(self, item);
  }

  fn visit_item_impl(&mut self, item: &'ast ItemImpl) {
    for function in &item.items {
      if let ImplItem::Fn(function) = function {
        self.check(&[&item.generics, &function.sig.generics], &function.sig, &function.block);
      }
    }
    visit::visit_item_impl(self, item);
  }

  fn visit_item_trait(&mut self, item: &'ast ItemTrait) {
    for function in &item.items {
      if let TraitItem::Fn(function) = function
        && let Some(block) = &function.default
      {
        self.check(&[&item.generics, &function.sig.generics], &function.sig, block);
      }
    }
    visit::visit_item_trait(self, item);
  }
}

/// A parameter whose written type owns a user value outside a guard.
fn by_value<'a>(input: &'a FnArg, scope: &TypeParams<'_>) -> Option<&'a PatType> {
  let FnArg::Typed(param) = input else { return None };
  let owns = match &*param.ty {
    | Type::ImplTrait(ty) => bound_names(&ty.bounds).any(|bound| {
      CODE.iter().any(|code| bound.ident == code)
        || ITERATORS.iter().any(|iterator| bound.ident == iterator)
          && type_arguments(bound).into_iter().any(|item| scope.holds_payload(item))
    }),
    | ty => scope.holds_payload(ty),
  };
  owns.then_some(param)
}

fn holds_failure(ty: &Type) -> bool {
  is_one_of(ty, &FAILURE) || !is_one_of(ty, &GUARDS) && held_types(ty).into_iter().any(holds_failure)
}

/// Whether the type parameter `name` has one of `bounds`, behind the parameter or in the `where` clause.
fn is_bounded(generics: &Generics, name: &Ident, bounds: &[&str]) -> bool {
  let names_one = |written: &Punctuated<TypeParamBound, Token![+]>| {
    bound_names(written).any(|bound| bounds.iter().any(|known| bound.ident == known))
  };
  generics
    .params
    .iter()
    .any(|param| matches!(param, GenericParam::Type(ty) if ty.ident == *name && names_one(&ty.bounds)))
    || generics.where_clause.iter().flat_map(|clause| &clause.predicates).any(|predicate| match predicate {
      | WherePredicate::Type(predicate) => {
        matches!(&predicate.bounded_ty, Type::Path(ty) if ty.path.is_ident(name)) && names_one(&predicate.bounds)
      },
      | _ => false,
    })
}

/// Reports each `==` and `!=` that is not written inside the arguments of a catcher.
struct Comparisons<'a> {
  function: &'a Ident,
  /// How many arguments of a catcher are around the current expression.
  catchers: usize,
  sink: &'a mut Sink,
}

impl<'ast> Visit<'ast> for Comparisons<'_> {
  /// A nested item is no part of the body. Its functions are checked by themselves.
  fn visit_item(&mut self, _: &'ast Item) {}

  fn visit_expr_call(&mut self, call: &'ast ExprCall) {
    let is_catcher = usize::from(is_catcher(&call.func));
    self.visit_expr(&call.func);
    self.catchers += is_catcher;
    for argument in &call.args {
      self.visit_expr(argument);
    }
    self.catchers -= is_catcher;
  }

  fn visit_expr_binary(&mut self, both: &'ast ExprBinary) {
    let operator = match both.op {
      | BinOp::Eq(_) => "==",
      | BinOp::Ne(_) => "!=",
      | _ => return visit::visit_expr_binary(self, both),
    };
    if self.catchers == 0 {
      let problem = "is not written inside a catcher, and the `PartialEq` of the user can panic";
      self.sink.report(ast::start(both), format!("`{operator}` of `{}` {problem}", self.function));
    }
    visit::visit_expr_binary(self, both);
  }

  fn visit_macro(&mut self, mac: &'ast Macro) {
    if let Ok(arguments) = mac.parse_body_with(Punctuated::<Expr, Token![,]>::parse_terminated) {
      for argument in &arguments {
        self.visit_expr(argument);
      }
    }
  }
}

/// A function of `CATCHERS`, or `TaskReportPanic::of`.
fn is_catcher(function: &Expr) -> bool {
  let Expr::Path(function) = function else { return false };
  let mut names = function.path.segments.iter().rev().map(|segment| &segment.ident);
  names.next().is_some_and(|last| {
    CATCHERS.iter().any(|catcher| last == catcher)
      || last == "of" && names.next().is_some_and(|owner| owner == "TaskReportPanic")
  })
}
