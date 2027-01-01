// SPDX-License-Identifier: Apache-2.0
//! `direct-context-id`: only the locks of the kernel, below `effective_context_id`, ask the execution host who calls (#4064).
//! The reasons are in `notes/direct-context-id.md`.
use syn::{
  Expr, ExprCall, ExprMethodCall, ExprPath, Ident, ImplItemFn, ItemFn, ItemImpl, Macro, Path, Token, TraitItemFn,
  UseTree,
  punctuated::Punctuated,
  visit::{self, Visit},
};

use crate::{
  ast, check_context::CheckContext, paths, position::Position, rule::Rule, sink::Sink, source_file::SourceFile,
};

/// The files that define how a context gets its name: the port's trait and function, the crate
/// root that exports them, and the two locks of the kernel that record their holder by it. The
/// kernel's `effective_context_id` takes the name of the host from the first of these locks.
const DEFINITIONS: [&str; 4] = [
  "crates/actor/port/src/execution_host.rs",
  "crates/actor/port/src/lib.rs",
  "crates/actor/kernel/src/kernel/sync/owner_record.rs",
  "crates/actor/kernel/src/kernel/sync/reentrant_cell.rs",
];

/// `ExecutionHost::context_id`, and the function of the kernel that had the same name.
const METHOD: &str = "context_id";

/// The function of the port that asks the linked host.
const LINKED: &str = "execution_context_id";

/// The trait whose `context_id` reads what a log event recorded. It asks no host.
const LOG_EVENT: &str = "LogEvent";

pub(crate) struct DirectContextId;

impl Rule for DirectContextId {
  fn id(&self) -> &'static str {
    "direct-context-id"
  }

  fn help(&self) -> &'static str {
    "Inside the actor kernel, call `crate::kernel::execution_host::effective_context_id(Some(&|| boundary.reentry_context_id()))`, or `effective_context_id(None)` where no `ShardBoundary` is at hand. In another crate, call `WeakActorSystem::caller_context_id`. To read the context that a log event recorded, name the trait: `LogEvent::context_id(event)`."
  }

  fn check(&self, file: &SourceFile, _cx: &CheckContext<'_>, sink: &mut Sink) {
    let path = file.path();
    if paths::is_test_or_build_output(path)
      || paths::is_bench_or_example(path)
      || DEFINITIONS.iter().any(|definition| path.ends_with(definition))
    {
      return;
    }
    if let Some(ast) = file.ast() {
      Calls { sink, in_accessor: false }.visit_file(ast);
    }
  }
}

struct Calls<'a> {
  sink: &'a mut Sink,
  /// Inside a function named `context_id`, which may hand on the answer of a value it has.
  in_accessor: bool,
}

impl Calls<'_> {
  fn report(&mut self, at: Position, name: &str) {
    self.sink.report(
      at,
      format!("`{name}` asks the execution host alone and misses a context that only the shard boundary names"),
    );
  }

  fn in_function(&mut self, name: &Ident, visit: impl FnOnce(&mut Self)) {
    let outer = self.in_accessor;
    self.in_accessor = name == METHOD;
    visit(self);
    self.in_accessor = outer;
  }
}

impl<'ast> Visit<'ast> for Calls<'_> {
  fn visit_item_impl(&mut self, item: &'ast ItemImpl) {
    // A host defines the name, and may ask the host it wraps.
    if !item.trait_.as_ref().is_some_and(|(_, path, _)| ends_with(path, "ExecutionHost")) {
      visit::visit_item_impl(self, item);
    }
  }

  fn visit_item_fn(&mut self, item: &'ast ItemFn) {
    self.in_function(&item.sig.ident, |this| visit::visit_item_fn(this, item));
  }

  fn visit_impl_item_fn(&mut self, item: &'ast ImplItemFn) {
    self.in_function(&item.sig.ident, |this| visit::visit_impl_item_fn(this, item));
  }

  fn visit_trait_item_fn(&mut self, item: &'ast TraitItemFn) {
    self.in_function(&item.sig.ident, |this| visit::visit_trait_item_fn(this, item));
  }

  fn visit_expr_method_call(&mut self, call: &'ast ExprMethodCall) {
    if call.method == METHOD && !(self.in_accessor && is_place(&call.receiver)) {
      self.report(ast::start(&call.method), METHOD);
    }
    visit::visit_expr_method_call(self, call);
  }

  fn visit_expr_call(&mut self, call: &'ast ExprCall) {
    // A bare `context_id` that nobody calls is a local variable.
    if let Expr::Path(function) = &*call.func
      && function.path.is_ident(METHOD)
      && function.qself.is_none()
    {
      self.report(ast::start(function), METHOD);
    }
    visit::visit_expr_call(self, call);
  }

  fn visit_expr_path(&mut self, expr: &'ast ExprPath) {
    let qualified = expr.qself.is_some() || expr.path.segments.len() > 1;
    if ends_with(&expr.path, LINKED) {
      self.report(ast::start(expr), LINKED);
    } else if qualified && ends_with(&expr.path, METHOD) && !is_qualified_by(&expr.path, LOG_EVENT) {
      self.report(ast::start(expr), METHOD);
    }
    visit::visit_expr_path(self, expr);
  }

  fn visit_use_tree(&mut self, tree: &'ast UseTree) {
    let imported = match tree {
      | UseTree::Name(name) => Some(&name.ident),
      | UseTree::Rename(rename) => Some(&rename.ident),
      | _ => None,
    };
    if let Some(name) = [METHOD, LINKED].into_iter().find(|name| imported.is_some_and(|ident| ident == name)) {
      self.report(ast::start(tree), name);
    }
    visit::visit_use_tree(self, tree);
  }

  fn visit_macro(&mut self, mac: &'ast Macro) {
    if let Ok(arguments) = mac.parse_body_with(Punctuated::<Expr, Token![,]>::parse_terminated) {
      for argument in &arguments {
        // The arguments live only here, so they get a visitor of their own.
        Calls { sink: self.sink, in_accessor: self.in_accessor }.visit_expr(argument);
      }
    }
  }
}

fn ends_with(path: &Path, name: &str) -> bool {
  path.segments.last().is_some_and(|segment| segment.ident == name)
}

/// Whether the segment before the last one of `path` is `name`.
fn is_qualified_by(path: &Path, name: &str) -> bool {
  path.segments.iter().rev().nth(1).is_some_and(|segment| segment.ident == name)
}

/// Whether `expr` is a name or a field of one. A call such as `execution_host()` is none.
fn is_place(expr: &Expr) -> bool {
  match expr {
    | Expr::Path(_) => true,
    | Expr::Field(field) => is_place(&field.base),
    | _ => false,
  }
}
