// SPDX-License-Identifier: Apache-2.0
//! The written form of a `let` that opens a guard, for `drop-isolated-unwind`: what comes out goes into a guard in the
//! same statement.
//!
//! It compares the text of one statement with the names in the signature. It follows no value through a block, a branch
//! or an arm, and looks at no other statement (#1982).
use proc_macro2::{TokenStream, TokenTree};
use quote::ToTokens;
use syn::{
  Block, Expr, ExprMethodCall, Ident, Item, Local, Pat,
  visit::{self, Visit},
};

use crate::rules::body_uses::is_guard;

/// The method of a guard that gives its value back.
const INTO_INNER: &str = "into_inner";

/// The variable of each `let` in `block` that opens the guard of one of `guarded` and is not itself a guard:
/// `let message = ..message.into_inner()..;` with the name of the guard, or `let raw = message.into_inner();`.
pub(super) fn opening_lets<'ast>(block: &'ast Block, guarded: &[String]) -> Vec<&'ast Ident> {
  let mut lets = Lets { guarded, found: Vec::new() };
  lets.visit_block(block);
  lets.found
}

struct Lets<'a, 'ast> {
  guarded: &'a [String],
  found: Vec<&'ast Ident>,
}

impl<'ast> Visit<'ast> for Lets<'_, 'ast> {
  /// A nested item is no part of the body. Its functions are checked by themselves.
  fn visit_item(&mut self, _: &'ast Item) {}

  fn visit_local(&mut self, local: &'ast Local) {
    if let (Some(name), Some(init)) = (variable(&local.pat), &local.init) {
      let is_guarded = |name: &Ident| self.guarded.iter().any(|guarded| name == guarded);
      let reopens = is_guarded(name) && has_call(init.expr.to_token_stream(), name);
      let opens = opened(&init.expr).is_some_and(is_guarded);
      let wraps = matches!(&*init.expr, Expr::Call(call) if is_guard(&call.func));
      if !wraps && (reopens || opens) {
        self.found.push(name);
      }
    }
    visit::visit_local(self, local);
  }
}

/// Whether `<name>.into_inner` is written anywhere in `tokens`.
fn has_call(tokens: TokenStream, name: &Ident) -> bool {
  let tokens: Vec<TokenTree> = tokens.into_iter().collect();
  let is_call = |three: &[TokenTree]| {
    matches!(three, [TokenTree::Ident(owner), TokenTree::Punct(dot), TokenTree::Ident(method)]
      if owner == name && dot.as_char() == '.' && method == INTO_INNER)
  };
  tokens.windows(3).any(is_call)
    || tokens.iter().any(|token| matches!(token, TokenTree::Group(group) if has_call(group.stream(), name)))
}

/// The name in `<name>.into_inner()`, when that is all of `value`.
fn opened(value: &Expr) -> Option<&Ident> {
  match value {
    | Expr::MethodCall(ExprMethodCall { receiver, method, .. }) if method == INTO_INNER => match &**receiver {
      | Expr::Path(path) => path.path.get_ident(),
      | _ => None,
    },
    | _ => None,
  }
}

/// The name in `let name = ..;` and `let name: Type = ..;`.
pub(super) fn variable(pat: &Pat) -> Option<&Ident> {
  match pat {
    | Pat::Ident(pat) => Some(&pat.ident),
    | Pat::Type(pat) => variable(&pat.pat),
    | _ => None,
  }
}
