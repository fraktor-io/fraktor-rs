// SPDX-License-Identifier: Apache-2.0
//! The local variables that take a value of the user out of its guard, for `drop-isolated-unwind`.
//!
//! A helper that gets a `UserValue<Message>`, and a function that wraps its value again, hold it raw from such a `let` on.
use syn::{
  Block, Expr, ExprCall, ExprClosure, ExprMethodCall, Ident, Item, Local, Pat, Stmt,
  visit::{self, Visit},
};

use crate::rules::body_uses::is_guard;

/// The method of a guard that gives its value back.
const INTO_INNER: &str = "into_inner";

/// Calls `check` with each variable in `block` that takes the value of one of `guarded` out of its guard, and with the
/// statements that see the variable.
pub(super) fn each(block: &Block, guarded: &[String], check: impl FnMut(&Ident, &Block)) {
  Lets { guarded, check }.visit_block(block);
}

struct Lets<'a, F> {
  guarded: &'a [String],
  check: F,
}

impl<'ast, F: FnMut(&Ident, &Block)> Visit<'ast> for Lets<'_, F> {
  /// A nested item is no part of the body. Its functions are checked by themselves.
  fn visit_item(&mut self, _: &'ast Item) {}

  fn visit_block(&mut self, block: &'ast Block) {
    for (index, statement) in block.stmts.iter().enumerate() {
      if let Stmt::Local(local) = statement
        && let Some(name) = self.takes_out(local)
      {
        let behind = Block { brace_token: block.brace_token, stmts: block.stmts[index + 1..].to_vec() };
        (self.check)(name, &behind);
      }
    }
    visit::visit_block(self, block);
  }
}

impl<F> Lets<'_, F> {
  /// The variable of `let message = message.into_inner();`. One with the name of the guard stands for the same value,
  /// whatever its expression does with it, as in `let message = message.into_inner().without_routing_head();`. One with
  /// another name has to get the value as it is.
  fn takes_out<'l>(&self, local: &'l Local) -> Option<&'l Ident> {
    let name = variable(&local.pat)?;
    let value = &*local.init.as_ref()?.expr;
    let mut taken = Taken { guarded: self.guarded, names: Vec::new() };
    taken.visit_expr(value);
    (taken.names.iter().any(|taken| name == taken) || self.gives(value)).then_some(name)
  }

  /// Whether `value` is the value of a guard as it is, or a block, an `if` or a `match` that ends with it.
  fn gives(&self, value: &Expr) -> bool {
    let ends = |block: &Block| matches!(block.stmts.last(), Some(Stmt::Expr(last, None)) if self.gives(last));
    match value {
      | Expr::MethodCall(call) => taken_name(call, self.guarded).is_some(),
      | Expr::Paren(inner) => self.gives(&inner.expr),
      | Expr::Block(inner) => ends(&inner.block),
      | Expr::If(branches) => {
        ends(&branches.then_branch) || branches.else_branch.as_ref().is_some_and(|(_, other)| self.gives(other))
      },
      | Expr::Match(arms) => arms.arms.iter().any(|arm| self.gives(&arm.body)),
      | _ => false,
    }
  }
}

/// The guarded names that an expression takes out of their guard and does not put into another one. What a closure
/// does is no part of the value.
struct Taken<'a> {
  guarded: &'a [String],
  names: Vec<&'a str>,
}

impl<'ast> Visit<'ast> for Taken<'_> {
  fn visit_expr_closure(&mut self, _: &'ast ExprClosure) {}

  fn visit_expr_call(&mut self, call: &'ast ExprCall) {
    if !is_guard(&call.func) {
      visit::visit_expr_call(self, call);
    }
  }

  fn visit_expr_method_call(&mut self, call: &'ast ExprMethodCall) {
    self.names.extend(taken_name(call, self.guarded));
    visit::visit_expr_method_call(self, call);
  }
}

/// The name of `guarded` that `call` takes the value of, as in `message.into_inner()`.
fn taken_name<'a>(call: &ExprMethodCall, guarded: &'a [String]) -> Option<&'a str> {
  let Expr::Path(receiver) = &*call.receiver else { return None };
  let receiver = receiver.path.get_ident().filter(|_| call.method == INTO_INNER)?;
  guarded.iter().find(|name| receiver == name.as_str()).map(String::as_str)
}

fn variable(pat: &Pat) -> Option<&Ident> {
  match pat {
    | Pat::Ident(pat) => Some(&pat.ident),
    | Pat::Type(pat) => variable(&pat.pat),
    | _ => None,
  }
}
