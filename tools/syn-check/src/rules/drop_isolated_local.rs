// SPDX-License-Identifier: Apache-2.0
//! `drop-isolated-local`: a function guards the user values it takes first, and compares user values in a catcher.
//! The reasons, the tables and the limits are in `notes/drop-isolated-local.md`.
use syn::{
  BinOp, Expr, ExprBinary, ExprCall, ExprMethodCall, File, Ident, Item, Macro, PatType, Type,
  visit::{self, Visit},
};

use crate::{
  ast,
  check_context::CheckContext,
  cohesion::checkout_root,
  position::Position,
  rule::Rule,
  rules::{
    body_uses::{Body, macro_arguments},
    drop_isolated_field::{self, GUARDS, held_types, is_one_of},
    user_params::{Function, param_name},
  },
  sink::Sink,
  source_file::SourceFile,
};

pub(crate) const ID: &str = "drop-isolated-local";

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
      Function::each(ast, |function| check_params(function, sink));
      if path.starts_with(OPERATORS) {
        check_comparisons(ast, sink);
      }
    }
  }
}

/// What one function does outside a catcher.
struct Uncaught<'a> {
  function: &'a Ident,
  /// Whether a type parameter in scope is bounded by a trait of `COMPARABLE`.
  compares_user_values: bool,
  /// Each `==` and `!=`.
  comparisons: Vec<(Position, &'static str)>,
  /// Each function or method that is called by its plain name.
  calls: Vec<(Position, String)>,
}

/// Reports the comparisons outside a catcher, and the calls outside a catcher of a function of the same file that has one.
fn check_comparisons(file: &File, sink: &mut Sink) {
  let mut functions = Vec::new();
  Function::each(file, |function| {
    let mut scan = CatcherScan::default();
    scan.visit_block(function.block);
    let CatcherScan { comparisons, calls, .. } = scan;
    let compares_user_values = function.has_param_bounded_by(&COMPARABLE);
    functions.push(Uncaught { function: &function.sig.ident, compares_user_values, comparisons, calls });
  });
  let panicking: Vec<_> = functions
    .iter()
    .filter(|found| found.compares_user_values && !found.comparisons.is_empty())
    .map(|found| found.function)
    .collect();
  for Uncaught { function, compares_user_values, comparisons, calls } in &functions {
    for (position, operator) in comparisons.iter().filter(|_| *compares_user_values) {
      let problem = "is not written inside a catcher, and the `PartialEq` of the user can panic";
      sink.report(*position, format!("`{operator}` of `{function}` {problem}"));
    }
    for (position, callee) in calls.iter().filter(|(_, callee)| panicking.iter().any(|name| *name == callee)) {
      let problem = "is not called inside a catcher, and the `PartialEq` of the user in it can panic";
      sink.report(*position, format!("`{callee}` of `{function}` {problem}"));
    }
  }
}

fn check_params(function: &Function<'_>, sink: &mut Sink) {
  let body = Body::of(function.block);
  for param in function.user_params() {
    check_param(&function.sig.ident, param, &body, sink);
  }
}

fn check_param(function: &Ident, param: &PatType, body: &Body, sink: &mut Sink) {
  let name = param_name(param);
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
    sink.report(ast::start(&param.pat), format!("`{name}` of `{function}` {problem}, and `{operation}` can panic"));
  }
}

fn holds_failure(ty: &Type) -> bool {
  is_one_of(ty, &FAILURE) || !is_one_of(ty, &GUARDS) && held_types(ty).into_iter().any(holds_failure)
}

/// Collects what is not written inside the arguments of a catcher.
#[derive(Default)]
struct CatcherScan {
  /// How many arguments of a catcher are around the current expression.
  catchers: usize,
  comparisons: Vec<(Position, &'static str)>,
  calls: Vec<(Position, String)>,
}

impl CatcherScan {
  fn call(&mut self, position: Position, callee: &Ident) {
    if self.catchers == 0 {
      self.calls.push((position, callee.to_string()));
    }
  }
}

impl<'ast> Visit<'ast> for CatcherScan {
  /// A nested item is no part of the body. Its functions are checked by themselves.
  fn visit_item(&mut self, _: &'ast Item) {}

  fn visit_expr_call(&mut self, call: &'ast ExprCall) {
    if let Expr::Path(function) = &*call.func
      && let Some(last) = function.path.segments.last()
    {
      self.call(ast::start(call), &last.ident);
    }
    let is_catcher = usize::from(is_catcher(&call.func));
    self.visit_expr(&call.func);
    self.catchers += is_catcher;
    for argument in &call.args {
      self.visit_expr(argument);
    }
    self.catchers -= is_catcher;
  }

  fn visit_expr_method_call(&mut self, call: &'ast ExprMethodCall) {
    self.call(ast::start(&call.method), &call.method);
    visit::visit_expr_method_call(self, call);
  }

  fn visit_expr_binary(&mut self, both: &'ast ExprBinary) {
    let operator = match both.op {
      | BinOp::Eq(_) => "==",
      | BinOp::Ne(_) => "!=",
      | _ => return visit::visit_expr_binary(self, both),
    };
    if self.catchers == 0 {
      self.comparisons.push((ast::start(both), operator));
    }
    visit::visit_expr_binary(self, both);
  }

  fn visit_macro(&mut self, mac: &'ast Macro) {
    for argument in macro_arguments(mac).iter().flatten() {
      self.visit_expr(argument);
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
