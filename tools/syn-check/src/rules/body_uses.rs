// SPDX-License-Identifier: Apache-2.0
//! One flat scan of a function body, for the rules that ask for a guard at the first use of a name.
//!
//! It keeps no scopes, branches, moves or types: a name is its text, and the first use is the first one in the source.
use std::collections::BTreeMap;

use proc_macro2::{TokenStream, TokenTree};
use quote::ToTokens;
use syn::{
  Block, Expr, ExprAsync, ExprCall, ExprClosure, ExprLit, ExprMethodCall, ExprPath, ExprReference, Ident, Item, Lit,
  Macro, Token,
  punctuated::Punctuated,
  visit::{self, Visit},
};

use crate::{ast, position::Position};

/// Macros and methods that start an unwind when an assertion fails.
const PANICKING_MACROS: [&str; 5] = ["panic", "assert", "assert_eq", "assert_ne", "unreachable"];
const PANICKING_METHODS: [&str; 2] = ["expect", "unwrap"];

/// The macros that a function states a condition with. They may fail on purpose.
pub(super) const ASSERTIONS: [&str; 4] = ["panic", "assert", "assert_eq", "assert_ne"];

/// Methods and macros that run the `Display` or the `Debug` of a value.
const TEXT_METHODS: [&str; 2] = ["text", "to_string"];
const TEXT_MACROS: [&str; 4] = ["format", "format_args", "write", "writeln"];

/// Methods that leave their receiver where it is, and the prefixes that stand for such a method by convention.
const BORROWING_METHODS: [&str; 5] = ["clone", "cloned", "iter", "iter_mut", "text"];
const BORROWING_PREFIXES: [&str; 3] = ["as_", "is_", "to_"];

/// Pointers, and their functions that hold the argument as it is.
const POINTERS: [&str; 3] = ["Arc", "Box", "Rc"];
const POINTER_FUNCTIONS: [&str; 3] = ["from", "new", "pin"];

/// Where the first use of a name is.
#[derive(Clone, Copy, PartialEq, Eq)]
enum FirstUse {
  /// Outside the argument of a guard.
  Open,
  /// Inside the argument of a guard.
  Guarded,
  /// Inside the argument of a guard that gets another value: the result of a call of the name, its clone, its text, or a
  /// reference to it.
  UsedInGuard,
  /// In a `move` closure or an `async move` block that is itself inside the argument of a guard. Only
  /// `Body::with_captures` tells it apart.
  TakenInGuard,
}

/// The call that makes a guard. Until its end nothing holds the value.
#[derive(Clone)]
struct GuardCall {
  end: Position,
  /// Where each `move` closure and `async move` block starts that the guard gets as it is.
  held: Vec<Position>,
}

impl GuardCall {
  fn of(call: &ExprCall) -> Self {
    let mut held = Vec::new();
    call.args.iter().for_each(|argument| add_held(argument, &mut held));
    Self { end: ast::end(call), held }
  }
}

/// The guard that gets a value at the first use of its name.
#[derive(Clone)]
pub(super) struct Guard {
  call: GuardCall,
  /// Where the innermost `move` closure or `async move` block around it starts.
  capture: Option<Position>,
}

impl Guard {
  /// Whether the guard is there for an operation that ends at `end` inside of `captures`: it is made in front of the
  /// operation, and in no closure or block that the operation is outside of. A closure or a block that the guard holds
  /// runs behind it. Any other one in its argument may run before the guard is there.
  pub(super) fn covers(&self, end: Position, captures: &[Position]) -> bool {
    let is_in_front = self.call.end < end || captures.iter().any(|capture| self.call.held.contains(capture));
    is_in_front && self.capture.is_none_or(|capture| captures.contains(&capture))
  }
}

/// What the tokens of a function body say, read from top to bottom.
#[derive(Default)]
pub(super) struct Body {
  /// Whether a panicking macro or method occurs.
  pub(super) panics: bool,
  /// Whether `DropOneByOne` occurs.
  pub(super) isolates: bool,
  /// The first macro of `ASSERTIONS`, such as `assert!`.
  pub(super) asserts: Option<String>,
  /// Each plain name that is made a text, and the operation, such as `.text()` or `format!`.
  pub(super) shown: Vec<(String, String)>,
  /// Each call of a guard whose argument is around the current expression, from the outside in.
  guards: Vec<GuardCall>,
  /// Whether a name in a `move` closure or an `async move` block is used as it is, whatever guard is inside or around it.
  takes_captures: bool,
  /// The call of the guard that is around the current `move` closure or `async move` block.
  guard_of_capture: Option<GuardCall>,
  /// Where each `move` closure and `async move` block around the current expression starts, from the outside in.
  captures: Vec<Position>,
  /// The guard of each name whose first use puts it into one.
  kept: BTreeMap<String, Guard>,
  /// Each plain name that is used, and where its first use is.
  first_uses: BTreeMap<String, FirstUse>,
}

impl Body {
  pub(super) fn of(block: &Block) -> Self {
    let mut body = Self::default();
    body.visit_block(block);
    body
  }

  /// Reads the names in a `move` closure or an `async move` block as what it takes. A guard inside does not exist before
  /// a call of the closure or a poll of the future, and one around it drops all that it took in one go, so neither keeps
  /// a value by itself.
  pub(super) fn with_captures(block: &Block) -> Self {
    let mut body = Self { takes_captures: true, ..Self::default() };
    body.visit_block(block);
    body
  }

  /// Whether the first use of `name` is inside the argument of a guard. A name without any use has none.
  pub(super) fn is_guarded_first(&self, name: &str) -> bool {
    matches!(self.first_uses.get(name), Some(FirstUse::Guarded | FirstUse::UsedInGuard))
  }

  /// Whether the first use of `name` puts the value itself into a guard.
  pub(super) fn is_kept_first(&self, name: &str) -> bool {
    self.first_uses.get(name) == Some(&FirstUse::Guarded)
  }

  /// The guard that gets `name` at its first use, by itself or with the `move` closure or the `async move` block that
  /// takes it, as in `UserValue::new(move || f())`.
  pub(super) fn guard(&self, name: &str) -> Option<&Guard> {
    self.kept.get(name)
  }

  /// Uses each name in the `body` of a `move` closure or an `async move` block.
  fn take_captures(&mut self, body: TokenStream) {
    let guards = std::mem::take(&mut self.guards);
    self.guard_of_capture = guards.last().cloned();
    self.read_tokens(body);
    self.guard_of_capture = None;
    self.guards = guards;
  }

  fn use_macro(&mut self, name: &Ident) {
    self.panics |= is_any(name, &PANICKING_MACROS);
    if is_any(name, &ASSERTIONS) {
      self.asserts.get_or_insert_with(|| format!("{name}!"));
    }
  }

  fn show(&mut self, value: &Expr, operation: &str) {
    if let Some(name) = plain_name(value) {
      self.shown.push((name.to_string(), operation.to_string()));
    }
  }

  fn use_name(&mut self, name: String) {
    if self.first_uses.contains_key(&name) {
      return;
    }
    let (first_use, call) = match (self.guards.last(), &self.guard_of_capture) {
      | (Some(call), _) => (FirstUse::Guarded, Some(call)),
      | (None, Some(call)) => (FirstUse::TakenInGuard, Some(call)),
      | (None, None) => (FirstUse::Open, None),
    };
    if let Some(call) = call {
      self.kept.insert(name.clone(), Guard { call: call.clone(), capture: self.captures.last().copied() });
    }
    self.first_uses.insert(name, first_use);
  }

  /// Uses `value` inside the argument of a guard that gets another value.
  fn use_beside_guard(&mut self, value: &Expr) {
    if let Some(name) = owner_name(value).filter(|_| !self.guards.is_empty()) {
      self.first_uses.entry(name.to_string()).or_insert(FirstUse::UsedInGuard);
    }
  }

  /// Uses what `text` captures, such as `expected` in `"got {expected:?}"`. `operation` makes it a text.
  fn use_captures(&mut self, text: &str, operation: Option<&str>) {
    for placeholder in text.replace("{{", "").split('{').skip(1) {
      if let Some(name) = placeholder.split(['}', ':']).next() {
        let name = name.trim().to_string();
        self.shown.extend(operation.map(|operation| (name.clone(), operation.to_string())));
        if !self.guards.is_empty() {
          self.first_uses.entry(name.clone()).or_insert(FirstUse::UsedInGuard);
        }
        self.use_name(name);
      }
    }
  }

  /// Reads the input of a macro that is no list of expressions, such as the pattern in `matches!`.
  fn read_tokens(&mut self, tokens: TokenStream) {
    let mut tokens = tokens.into_iter().peekable();
    let mut is_member = false;
    while let Some(token) = tokens.next() {
      match &token {
        | TokenTree::Group(group) => self.read_tokens(group.stream()),
        | TokenTree::Ident(name) => {
          let is_macro = matches!(tokens.peek(), Some(TokenTree::Punct(next)) if next.as_char() == '!');
          if is_macro {
            self.use_macro(name);
          }
          self.panics |= is_member && is_any(name, &PANICKING_METHODS);
          self.isolates |= name == "DropOneByOne";
          if !is_member {
            self.use_name(name.to_string());
          }
        },
        | _ => {},
      }
      is_member = matches!(&token, TokenTree::Punct(punct) if punct.as_char() == '.');
    }
  }
}

impl<'ast> Visit<'ast> for Body {
  /// A nested item is no part of the body. Its functions are checked by themselves.
  fn visit_item(&mut self, _: &'ast Item) {}

  fn visit_ident(&mut self, name: &'ast Ident) {
    self.isolates |= name == "DropOneByOne";
  }

  fn visit_expr_path(&mut self, expr: &'ast ExprPath) {
    if let Some(name) = expr.path.get_ident() {
      self.use_name(name.to_string());
    }
    visit::visit_expr_path(self, expr);
  }

  fn visit_expr_closure(&mut self, closure: &'ast ExprClosure) {
    if self.takes_captures && closure.capture.is_some() {
      self.take_captures(closure.body.to_token_stream());
    } else {
      let outside = self.captures.len();
      self.captures.extend(closure.capture.map(|_| ast::start(closure)));
      visit::visit_expr_closure(self, closure);
      self.captures.truncate(outside);
    }
  }

  fn visit_expr_async(&mut self, future: &'ast ExprAsync) {
    if self.takes_captures && future.capture.is_some() {
      self.take_captures(future.block.to_token_stream());
    } else {
      let outside = self.captures.len();
      self.captures.extend(future.capture.map(|_| ast::start(future)));
      visit::visit_expr_async(self, future);
      self.captures.truncate(outside);
    }
  }

  fn visit_expr_call(&mut self, call: &'ast ExprCall) {
    self.use_beside_guard(&call.func);
    self.visit_expr(&call.func);
    let outside = self.guards.len();
    self.guards.extend(is_guard(&call.func).then(|| GuardCall::of(call)));
    for argument in &call.args {
      self.visit_expr(argument);
    }
    self.guards.truncate(outside);
  }

  fn visit_expr_reference(&mut self, reference: &'ast ExprReference) {
    self.use_beside_guard(&reference.expr);
    visit::visit_expr_reference(self, reference);
  }

  fn visit_expr_method_call(&mut self, call: &'ast ExprMethodCall) {
    if is_borrowing(&call.method) {
      self.use_beside_guard(&call.receiver);
    }
    self.panics |= is_any(&call.method, &PANICKING_METHODS);
    if is_any(&call.method, &TEXT_METHODS) && call.args.is_empty() {
      self.show(&call.receiver, &format!(".{}()", call.method));
    }
    visit::visit_expr_method_call(self, call);
  }

  fn visit_macro(&mut self, mac: &'ast Macro) {
    let name = mac.path.segments.last().map(|last| &last.ident);
    name.into_iter().for_each(|name| self.use_macro(name));
    let operation = name.filter(|name| is_any(name, &TEXT_MACROS)).map(|name| format!("{name}!"));
    let Some(arguments) = macro_arguments(mac) else {
      return self.read_tokens(mac.tokens.clone());
    };
    for argument in &arguments {
      match argument {
        | Expr::Lit(ExprLit { lit: Lit::Str(text), .. }) => self.use_captures(&text.value(), operation.as_deref()),
        | argument => {
          if let Some(operation) = &operation {
            self.show(argument, operation);
            self.use_beside_guard(argument);
          }
          self.visit_expr(argument);
        },
      }
    }
  }
}

/// The input of a macro that takes a list of expressions, such as `assert!`.
pub(super) fn macro_arguments(mac: &Macro) -> Option<Punctuated<Expr, Token![,]>> {
  mac.parse_body_with(Punctuated::parse_terminated).ok()
}

fn is_any(name: &Ident, names: &[&str]) -> bool {
  names.iter().any(|known| name == known)
}

fn is_borrowing(method: &Ident) -> bool {
  is_any(method, &BORROWING_METHODS) || BORROWING_PREFIXES.iter().any(|prefix| method.to_string().starts_with(prefix))
}

/// The name that a place such as `held`, `held.part`, `held[0]` or `(*held).part` starts with.
fn owner_name(place: &Expr) -> Option<&Ident> {
  match place {
    | Expr::Field(part) => owner_name(&part.base),
    | Expr::Index(part) => owner_name(&part.expr),
    | Expr::Paren(inner) => owner_name(&inner.expr),
    | Expr::Unary(inner) => owner_name(&inner.expr),
    | other => plain_name(other),
  }
}

/// `held` in `held`, `&held`, `(*held)` and the named argument `x = held`.
fn plain_name(value: &Expr) -> Option<&Ident> {
  match value {
    | Expr::Path(path) => path.path.get_ident(),
    | Expr::Paren(inner) => plain_name(&inner.expr),
    | Expr::Reference(inner) => plain_name(&inner.expr),
    | Expr::Unary(inner) => plain_name(&inner.expr),
    | Expr::Assign(named) => plain_name(&named.right),
    | _ => None,
  }
}

/// Adds the start of each `move` closure and `async move` block that `value` holds without running it: `value` itself, or
/// a part of a tuple, a pointer or a constructor such as `Some(..)`.
fn add_held(value: &Expr, held: &mut Vec<Position>) {
  match value {
    | Expr::Closure(closure) => held.extend(closure.capture.map(|_| ast::start(closure))),
    | Expr::Async(future) => held.extend(future.capture.map(|_| ast::start(future))),
    | Expr::Paren(inner) => add_held(&inner.expr, held),
    | Expr::Cast(cast) => add_held(&cast.expr, held),
    | Expr::Tuple(tuple) => tuple.elems.iter().for_each(|part| add_held(part, held)),
    | Expr::Call(call) if is_guard(&call.func) || is_constructor(&call.func) => {
      call.args.iter().for_each(|argument| add_held(argument, held));
    },
    | _ => {},
  }
}

/// `Some`, `AssertUnwindSafe` and the like, which start with a capital letter, or `Box::new` and its relatives.
pub(super) fn is_constructor(function: &Expr) -> bool {
  let Expr::Path(function) = function else { return false };
  let mut names = function.path.segments.iter().rev().map(|segment| &segment.ident);
  names.next().is_some_and(|last| {
    last.to_string().starts_with(char::is_uppercase)
      || is_any(last, &POINTER_FUNCTIONS) && names.next().is_some_and(|owner| is_any(owner, &POINTERS))
  })
}

/// `DropOneByOne`, `UserValue::new` or `ActorError::into_parts`, the function of a call that guards its argument.
pub(super) fn is_guard(function: &Expr) -> bool {
  let Expr::Path(function) = function else { return false };
  let mut names = function.path.segments.iter().rev().map(|segment| &segment.ident);
  names.next().is_some_and(|last| {
    let is_of =
      |function: &str, owner: &str| last == function && names.clone().next().is_some_and(|name| name == owner);
    last == "DropOneByOne" || is_of("new", "UserValue") || is_of("into_parts", "ActorError")
  })
}
