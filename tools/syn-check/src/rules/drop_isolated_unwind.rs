// SPDX-License-Identifier: Apache-2.0
//! `drop-isolated-unwind`: a function guards the user values it takes before it clones one, throws a panic again, or
//! hands a closure to a sender that does. The reasons, the tables and the limits are in `notes/drop-isolated-unwind.md`.
use syn::{
  Expr, ExprAsync, ExprCall, ExprClosure, ExprMethodCall, FnArg, Ident, Item, Macro, Pat, Type,
  visit::{self, Visit},
};

use crate::{
  ast,
  check_context::CheckContext,
  cohesion::checkout_root,
  position::Position,
  rule::Rule,
  rules::{
    body_uses::{ASSERTIONS, Body, macro_arguments},
    drop_isolated_field, out_of_guard,
    user_params::{Function, param_name},
  },
  sink::Sink,
  source_file::SourceFile,
};

pub(crate) const ID: &str = "drop-isolated-unwind";

/// Methods that run the `Clone` of a parameter that is a value of the user.
const CLONES: [&str; 2] = ["clone", "cloned"];

/// The method of a registered cast, such as `MessageCast::copy`, that runs the `Clone` of a message.
const CAST_CLONE: &str = "copy";

/// Functions that throw a caught panic again.
const RETHROWS: [&str; 2] = ["resume_unwind", "resume_panic"];

/// Methods that may drop the closure they get without a call, or throw its panic again.
const SENDERS: [&str; 2] = ["catch_send", "refuse_late_on_unwind"];

pub(crate) struct DropIsolatedUnwind;

impl Rule for DropIsolatedUnwind {
  fn id(&self) -> &'static str {
    ID
  }

  fn help(&self) -> &'static str {
    "Start the body with `let value = UserValue::new(value);` or `DropOneByOne(Some(value))` (`fraktor_actor_kernel::kernel`), one guard for each value, also for a closure that is not called yet, and take it out with `into_inner()` where it is used, behind what can panic. A `let` that calls `into_inner()` wraps the value again in the same statement."
  }

  fn check(&self, file: &SourceFile, cx: &CheckContext<'_>, sink: &mut Sink) {
    let absolute = cx.workspace.canonical_key(file.path());
    let Ok(path) = absolute.strip_prefix(checkout_root(&absolute)) else { return };
    if let Some(ast) = file.ast().filter(|_| drop_isolated_field::is_in_scope(path)) {
      Function::each(ast, |function| check(function, sink));
    }
  }
}

fn check(function: &Function<'_>, sink: &mut Sink) {
  check_lets(function, sink);
  let mut unwinds = Unwinds { cloneable: cloneable_params(function), ..Unwinds::default() };
  unwinds.visit_block(function.block);
  let body = Body::of(function.block);
  let captures = Body::with_captures(function.block);
  for param in function.user_params() {
    let name = param_name(param);
    // A guard that only a `move` closure or an `async move` block makes is in `body` and not in `captures`.
    let guard = captures.guard(&name).or_else(|| body.guard(&name));
    // What is thrown again is no longer held.
    let holds = |unwind: &&Unwind| {
      unwind.thrown.as_ref() != Some(&name) && !guard.is_some_and(|guard| guard.covers(unwind.end, &unwind.captures))
    };
    // `drop-isolated-local` takes each first use inside a guard for a guard in front of everything, so the assertions
    // without one count here.
    let asserts = unwinds.asserts.iter().filter(|_| body.is_guarded_first(&name));
    if let Some(Unwind { operation, .. }) = unwinds.found.iter().chain(asserts).find(holds) {
      let problem = "does not go into `UserValue::new` or `DropOneByOne` first";
      let message = format!("`{name}` of `{}` {problem}, and `{}` can panic", function.sig.ident, operation);
      sink.report(ast::start(&param.pat), message);
    }
  }
}

/// A `let` that opens the guard of a parameter has to be a guard itself, whatever the rest of the body does (#4224).
fn check_lets(function: &Function<'_>, sink: &mut Sink) {
  let guarded: Vec<String> = function.user_params().chain(function.guarded_params()).map(param_name).collect();
  for name in out_of_guard::opening_lets(function.block, &guarded) {
    let problem = "does not go into `UserValue::new` or `DropOneByOne` in the statement that calls `.into_inner()`";
    sink.report(ast::start(name), format!("`{name}` of `{}` {problem}", function.sig.ident));
  }
}

/// The parameters, by value or by reference, whose written type is a type parameter. Their `Clone` is of the user, and
/// that of a `Message` only counts a handle.
fn cloneable_params(function: &Function<'_>) -> Vec<String> {
  let scope = function.scope();
  let is_param = |ty: &Type| {
    let ty = if let Type::Reference(reference) = ty { &*reference.elem } else { ty };
    matches!(ty, Type::Path(ty) if ty.path.get_ident().is_some_and(|name| scope.contains(name)))
  };
  let names = function.sig.inputs.iter().filter_map(|input| match input {
    | FnArg::Typed(param) if is_param(&param.ty) => match &*param.pat {
      | Pat::Ident(pat) => Some(pat.ident.to_string()),
      | _ => None,
    },
    | _ => None,
  });
  names.collect()
}

/// An operation that can start an unwind, or go on with one.
struct Unwind {
  operation: String,
  /// The plain name that a function of `RETHROWS` gets.
  thrown: Option<String>,
  /// Where the call ends. Its arguments are there by then.
  end: Position,
  /// Where each `move` closure and `async move` block around it starts.
  captures: Vec<Position>,
}

/// Collects the operations of one body from top to bottom.
#[derive(Default)]
struct Unwinds {
  cloneable: Vec<String>,
  found: Vec<Unwind>,
  /// The macros of `ASSERTIONS`.
  asserts: Vec<Unwind>,
  /// Where each `move` closure and `async move` block around the current expression starts, from the outside in.
  captures: Vec<Position>,
}

impl Unwinds {
  fn add(&mut self, operation: String, end: Position, thrown: Option<String>) {
    self.found.push(Unwind { operation, thrown, end, captures: self.captures.clone() });
  }
}

impl<'ast> Visit<'ast> for Unwinds {
  /// A nested item is no part of the body. Its functions are checked by themselves.
  fn visit_item(&mut self, _: &'ast Item) {}

  fn visit_expr_closure(&mut self, closure: &'ast ExprClosure) {
    let outside = self.captures.len();
    self.captures.extend(closure.capture.map(|_| ast::start(closure)));
    visit::visit_expr_closure(self, closure);
    self.captures.truncate(outside);
  }

  fn visit_expr_async(&mut self, future: &'ast ExprAsync) {
    let outside = self.captures.len();
    self.captures.extend(future.capture.map(|_| ast::start(future)));
    visit::visit_expr_async(self, future);
    self.captures.truncate(outside);
  }

  fn visit_expr_method_call(&mut self, call: &'ast ExprMethodCall) {
    let is_any = |names: &[&str]| names.iter().any(|name| call.method == name);
    let is_user_clone = is_any(&CLONES)
      && plain_name(&call.receiver).is_some_and(|name| self.cloneable.iter().any(|param| name == param));
    if is_user_clone || is_any(&SENDERS) || call.method == CAST_CLONE && !call.args.is_empty() {
      self.add(format!(".{}()", call.method), ast::end(call), None);
    }
    visit::visit_expr_method_call(self, call);
  }

  fn visit_expr_call(&mut self, call: &'ast ExprCall) {
    if let Expr::Path(function) = &*call.func
      && let Some(last) = function.path.segments.last().filter(|last| RETHROWS.iter().any(|name| last.ident == name))
    {
      let thrown = call.args.first().and_then(plain_name).map(Ident::to_string);
      self.add(format!("{}()", last.ident), ast::end(call), thrown);
    }
    visit::visit_expr_call(self, call);
  }

  fn visit_macro(&mut self, mac: &'ast Macro) {
    if let Some(last) = mac.path.segments.last().filter(|last| ASSERTIONS.iter().any(|name| last.ident == name)) {
      let (operation, captures) = (format!("{}!", last.ident), self.captures.clone());
      self.asserts.push(Unwind { operation, thrown: None, end: ast::end(mac), captures });
    }
    for argument in macro_arguments(mac).iter().flatten() {
      self.visit_expr(argument);
    }
  }
}

fn plain_name(value: &Expr) -> Option<&Ident> {
  if let Expr::Path(path) = value { path.path.get_ident() } else { None }
}
