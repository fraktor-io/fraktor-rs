// SPDX-License-Identifier: Apache-2.0
//! `drop-isolated-unwind`: a function guards the user values it takes before it clones one, throws a panic again, or
//! hands a closure to a sender that does. The reasons, the tables and the limits are in `notes/drop-isolated-unwind.md`.
use syn::{
  Block, Expr, ExprAsync, ExprCall, ExprClosure, ExprMethodCall, Ident, Item, Local, Macro, Pat, Type,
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
    drop_isolated_field::{self, TypeParams, held_types, is_one_of},
    out_of_guard,
    user_params::{Function, param_name},
  },
  sink::Sink,
  source_file::SourceFile,
};

pub(crate) const ID: &str = "drop-isolated-unwind";

/// The method that runs the `Clone` of a parameter that is, or holds, a value of the user.
const CLONE: &str = "clone";

/// The method that runs the `Clone` of what the references in an `Option` or a `Result` point to.
const CLONED: &str = "cloned";

/// Types whose `Clone` runs that of the values they hold. The one of a handle, such as `Arc`, only counts, and the text
/// does not tell what the one of another type does. `UserValue` has none, so the call reaches the value in it.
const CONTAINERS: [&str; 15] = [
  "Option",
  "Result",
  "Box",
  "Vec",
  "VecDeque",
  "BTreeMap",
  "HashMap",
  "BTreeSet",
  "HashSet",
  "BinaryHeap",
  "LinkedList",
  "SmallVec",
  "RefCell",
  "DropOneByOne",
  "UserValue",
];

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

/// A parameter, by value or by reference, on which a call of `method` runs the `Clone` of the user.
struct Cloneable {
  name: String,
  method: &'static str,
  /// Whether the written type is a container of a type parameter, and not the parameter itself.
  is_container: bool,
}

fn cloneable_params(function: &Function<'_>) -> Vec<Cloneable> {
  let scope = function.scope();
  let params = function.typed_params().filter(|param| matches!(&*param.pat, Pat::Ident(_)));
  let cloneable = params.flat_map(|param| {
    let ty = if let Type::Reference(reference) = &*param.ty { &*reference.elem } else { &*param.ty };
    // The `Clone` of a `&[T]` is that of the reference.
    let clones = |method: &&str| !matches!(ty, Type::Slice(_)) && clones_a_param(ty, &scope, method);
    let methods = [CLONE, CLONED].into_iter().filter(clones);
    let is_container = !is_type_param(ty, &scope);
    methods.map(move |method| Cloneable { name: param_name(param), method, is_container }).collect::<Vec<_>>()
  });
  cloneable.collect()
}

/// Whether the `Clone` of a `ty` runs that of a type parameter: `ty` is one, or holds one in containers only. That of a
/// `Message` only counts a handle. `cloned` also reaches what a reference in an `Option` or a `Result` points to.
fn clones_a_param(ty: &Type, scope: &TypeParams<'_>, method: &str) -> bool {
  let clones = |held: &Type| match held {
    | Type::Reference(reference) if method == CLONED && is_one_of(ty, &["Option", "Result"]) => {
      clones_a_param(&reference.elem, scope, CLONE)
    },
    | _ => clones_a_param(held, scope, method),
  };
  let is_container =
    is_one_of(ty, &CONTAINERS) || matches!(ty, Type::Tuple(_) | Type::Array(_) | Type::Slice(_) | Type::Paren(_));
  is_type_param(ty, scope) || is_container && held_types(ty).into_iter().any(clones)
}

fn is_type_param(ty: &Type, scope: &TypeParams<'_>) -> bool {
  matches!(ty, Type::Path(ty) if ty.path.get_ident().is_some_and(|name| scope.contains(name)))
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
  cloneable: Vec<Cloneable>,
  found: Vec<Unwind>,
  /// The macros of `ASSERTIONS`.
  asserts: Vec<Unwind>,
  /// Where each `move` closure and `async move` block around the current expression starts, from the outside in.
  captures: Vec<Position>,
  /// The variable of each `let` in front of the current statement, and whether it is a handle that `is_shared` names.
  variables: Vec<(String, bool)>,
}

impl Unwinds {
  fn add(&mut self, operation: String, end: Position, thrown: Option<String>) {
    self.found.push(Unwind { operation, thrown, end, captures: self.captures.clone() });
  }

  /// Whether `call` runs the `Clone` of the user. A container that a `let` shared under the same name is a handle from
  /// there on. A bare type parameter counts all the same: `drop-isolation.lock` has rows with such findings, and the
  /// checker of the base commit still asks for them.
  fn is_user_clone(&self, call: &ExprMethodCall) -> bool {
    plain_name(&call.receiver).is_some_and(|name| {
      let is_cloned = |param: &Cloneable| name == &param.name && call.method == param.method;
      self.cloneable.iter().any(|param| is_cloned(param) && !(param.is_container && self.names_handle(name)))
    })
  }

  /// Whether the last `let` of `name` makes a handle, as in `let value = Arc::new(value);`.
  fn names_handle(&self, name: &Ident) -> bool {
    self.variables.iter().rev().find(|(variable, _)| name == variable).is_some_and(|(_, is_handle)| *is_handle)
  }
}

impl<'ast> Visit<'ast> for Unwinds {
  /// A nested item is no part of the body. Its functions are checked by themselves.
  fn visit_item(&mut self, _: &'ast Item) {}

  fn visit_block(&mut self, block: &'ast Block) {
    let outside = self.variables.len();
    visit::visit_block(self, block);
    self.variables.truncate(outside);
  }

  fn visit_local(&mut self, local: &'ast Local) {
    visit::visit_local(self, local);
    if let Some(name) = out_of_guard::variable(&local.pat) {
      let is_handle = local.init.as_ref().is_some_and(|init| is_shared(&init.expr));
      self.variables.push((name.to_string(), is_handle));
    }
  }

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
    if self.is_user_clone(call) || is_any(&SENDERS) || call.method == CAST_CLONE && !call.args.is_empty() {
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

/// Whether `value` is a call of `Arc::new` or `Rc::new`, or of their `from`. The `Clone` of the result only counts.
fn is_shared(value: &Expr) -> bool {
  let Expr::Call(call) = value else { return false };
  let Expr::Path(function) = &*call.func else { return false };
  let mut names = function.path.segments.iter().rev().map(|segment| &segment.ident);
  names.next().is_some_and(|last| last == "new" || last == "from")
    && names.next().is_some_and(|owner| owner == "Arc" || owner == "Rc")
}

fn plain_name(value: &Expr) -> Option<&Ident> {
  if let Expr::Path(path) = value { path.path.get_ident() } else { None }
}
