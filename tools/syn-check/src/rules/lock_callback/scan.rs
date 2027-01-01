use std::collections::{BTreeMap, BTreeSet};

use syn::{Block, Expr, ExprCall, ExprMethodCall, Local, Pat, Stmt, spanned::Spanned};

use syn_check_judge::replaced_drop::{BindingKind, LOCK_CALLBACK};

use super::{
  fn_context::{FnContext, OWNED_RUNNABLE},
  lowering::{self, ScopeBinding},
  publication, section_drop,
  user_call::{self, FieldUse},
  user_key,
};
use crate::{position::Position, sink::Sink};

/// The lock methods that return a guard when called without arguments:
/// `Mutex::lock`, `RwLock::read`, `RwLock::write` and their `try_` forms.
use core::mem;
use syn::visit;
use syn::visit::Visit;
const GUARD_METHODS: [&str; 7] = ["lock", "try_lock", "read", "write", "try_read", "try_write", "upgradeable_read"];

/// The free functions that take a lock and return its guard, such as
/// `crate::kernel::sync::lock(&mutex)`.
const GUARD_FUNCTIONS: [&str; 2] = ["lock", "try_lock"];

/// The methods that keep their argument instead of calling it, so that a
/// closure handed to them does not run under the guard.
pub(super) const STORING_METHODS: [&str; 7] =
  ["push", "push_back", "push_front", "insert", "register", "replace", "set"];

/// The calls that only unwrap the result of taking a lock, so that
/// `mutex.lock().unwrap()` still yields the guard.
const UNWRAPPERS: [&str; 5] = ["unwrap", "expect", "unwrap_or", "unwrap_or_else", "unwrap_or_default"];

/// What a report says about running and about dropping a `Runnable` (#2617).
const RUNNABLE_RUN: &str = "`Runnable::run`";
const RUNNABLE_DROP: &str = "`Runnable` の `Drop`（ガードの外で落とす）";

/// The methods that return a mutable borrow of their receiver's contents.
const BORROWING_METHODS: [&str; 12] = [
  "as_mut",
  "as_deref_mut",
  "get_mut",
  "deref_mut",
  "borrow_mut",
  "first_mut",
  "last_mut",
  "get_or_insert",
  "get_or_insert_with",
  "or_insert",
  "or_insert_with",
  "or_default",
];

/// Walks one function body and reports the calls of foreign code made while a
/// guard is alive.
///
/// A guard bound by `let` lives to the end of its block or to a `drop(guard)`
/// statement in that block. A guard that is not bound lives to the end of the
/// statement it is made in, through the body of a `match`, `if let`,
/// `while let` or `for` whose head makes it.
pub(super) struct Scan<'c, 's> {
  cx: &'c FnContext<'c>,
  sink: &'s mut Sink,
  /// The `let` bindings of the enclosing blocks, innermost last. A later
  /// binding of the same name shadows an earlier one.
  bindings: Vec<Binding>,
  /// How many `with` sections the scan is inside. An assignment there runs
  /// under the lock the section holds, as under a guard.
  sections: usize,
  /// Parameter closure names already reported by call/method checks inside the
  /// innermost `with` section, so `section_drop` does not duplicate them.
  section_reported: BTreeSet<String>,
}

/// What a `let` bound, so that `drop(name)` and a call of `name` refer to the
/// binding in scope rather than to every binding of that name.
#[derive(Clone)]
struct Binding {
  name: Option<String>,
  kind: BindingKind,
  /// For a guard, the fields read on the way to the lock it took
  /// (`event_sink` in `let slot = self.event_sink.lock();`).
  fields: Vec<FieldUse>,
  /// For a guard or a place under a lock, the field whose contents the name
  /// stands for (`modes` in `let modes = &mut state.modes;`). `None` when it
  /// stands for something read out of them (`modes.get_mut(key)`).
  contents: Option<FieldUse>,
  /// Function parameter whose owned closure value this binding carries
  /// (`let boxed = Box::new(callback);` maps `boxed` to `callback`).
  origin_param: Option<String>,
}

impl<'c, 's> Scan<'c, 's> {
  pub(super) fn new(cx: &'c FnContext<'c>, sink: &'s mut Sink) -> Self {
    Self { cx, sink, bindings: Vec::new(), sections: 0, section_reported: BTreeSet::new() }
  }

  pub(super) fn block(&mut self, block: &Block, locked: bool) {
    let outer = self.bindings.len();
    for stmt in &block.stmts {
      let held = locked || self.bindings[outer..].iter().any(Binding::holds_guard);
      match stmt {
        | Stmt::Local(local) => self.local(local, held),
        | Stmt::Expr(expr, _) => {
          if let Some(dropped) = dropped_name(expr) {
            if let Expr::Call(call) = expr {
              self.report_runnable_call(call, held);
            }
            self.release(outer, &dropped);
            continue;
          }
          self.expr(expr, held);
          self.relock(outer, expr);
        },
        | Stmt::Item(_) | Stmt::Macro(_) => {},
      }
    }
    self.bindings.truncate(outer);
  }

  /// Scans a `let` and records what it binds.
  fn local(&mut self, local: &Local, held: bool) {
    let Some(init) = local.init.as_ref() else {
      self.shadow(&local.pat);
      return;
    };
    self.expr(&init.expr, held);
    if let Some((_, diverge)) = &init.diverge {
      self.expr(diverge, held);
    }
    let kind = if self.yields_guard(&init.expr) {
      if matches!(init.expr.as_ref(), Expr::Reference(_)) {
        BindingKind::BorrowedGuard
      } else if binds_a_value(&local.pat) {
        BindingKind::Guard
      } else {
        return;
      }
    } else if matches!(init.expr.as_ref(), Expr::Closure(_)) {
      BindingKind::ClosureLiteral
    } else if let Some(fields) = self.borrowed_place(&init.expr) {
      let name = bound_name(&local.pat);
      if name.is_none() {
        self.shadow(&local.pat);
      }
      let contents = self.contents_of(&init.expr);
      self.bindings.push(Binding { name, kind: BindingKind::SectionPlace, fields, contents, origin_param: None });
      return;
    } else {
      BindingKind::Value
    };
    let origin_param = if kind == BindingKind::Value {
      section_drop::expr_carries_param(&init.expr, &|ident| self.resolve_origin(ident))
    } else {
      None
    };
    let name = bound_name(&local.pat);
    if name.is_none() {
      self.shadow(&local.pat);
    }
    let fields = if matches!(kind, BindingKind::Guard | BindingKind::BorrowedGuard) {
      guard_source_fields(&init.expr)
    } else {
      Vec::new()
    };
    if name.is_some() || kind != BindingKind::Value {
      let contents = if kind == BindingKind::Value { None } else { self.contents_of(&init.expr) };
      self.bindings.push(Binding { name, kind, fields, contents, origin_param });
    }
  }

  /// The fields of the guard that `expr` borrows a place in, when `expr` is a
  /// reference into a binding that writes through a lock: `&mut slot.items`,
  /// or a method that returns a borrow of its receiver
  /// ([`BORROWING_METHODS`]), maybe unwrapped (`slot.as_mut().unwrap()`).
  /// The binding of such a `let` is a place under the lock, like the
  /// parameter of a `with` section: writing through it drops the old value
  /// under the guard (#1849). Its fields are those of the guard and those
  /// read on the way from the guard to the borrowed place (`handler` in
  /// `&mut state.handler`), as for a write right through the guard. It does
  /// not keep the guard alive itself; the borrow checker ends it before the
  /// guard.
  fn borrowed_place(&self, expr: &Expr) -> Option<Vec<FieldUse>> {
    let mut current = user_call::strip_parens(expr);
    loop {
      current = match current {
        | Expr::MethodCall(call) if matches!(call.method.to_string().as_str(), "unwrap" | "expect") => {
          user_call::strip_parens(&call.receiver)
        },
        | Expr::Try(expr_try) => user_call::strip_parens(&expr_try.expr),
        | _ => break,
      };
    }
    let borrowed = match current {
      | Expr::Reference(reference) => reference.expr.as_ref(),
      | Expr::MethodCall(call) if BORROWING_METHODS.contains(&call.method.to_string().as_str()) => current,
      | _ => return None,
    };
    let mut place = borrowed;
    let root = loop {
      place = match place {
        | Expr::Field(field) => &field.base,
        | Expr::MethodCall(call) => &call.receiver,
        | Expr::Index(index) => &index.expr,
        | Expr::Try(expr_try) => &expr_try.expr,
        | Expr::Reference(reference) => &reference.expr,
        | Expr::Unary(unary) if matches!(unary.op, syn::UnOp::Deref(_)) => &unary.expr,
        | Expr::Paren(paren) => &paren.expr,
        | Expr::Group(group) => &group.expr,
        | Expr::Path(path) => break path.path.get_ident()?.to_string(),
        | _ => return None,
      };
    };
    let binding = self.bindings.iter().rev().find(|binding| binding.name.as_deref() == Some(root.as_str()))?;
    matches!(binding.kind, BindingKind::Guard | BindingKind::BorrowedGuard | BindingKind::SectionPlace).then(|| {
      let mut fields = binding.fields.clone();
      fields.extend(user_call::field_uses_on_the_way(borrowed));
      fields
    })
  }

  /// Records every name `pat` binds as a plain value, so that it shadows a
  /// guard or a closure literal of the same name until its scope ends.
  fn shadow(&mut self, pat: &Pat) {
    for name in pattern_names(pat) {
      self.bindings.push(Binding {
        name: Some(name),
        kind: BindingKind::Value,
        fields: Vec::new(),
        contents: None,
        origin_param: None,
      });
    }
  }

  /// Resolves the originating function parameter for `name` in the current
  /// lexical scope without rebuilding a map on every `let`.
  fn resolve_origin(&self, name: &str) -> Option<String> {
    if let Some(binding) = self.bindings.iter().rev().find(|binding| binding.name.as_deref() == Some(name)) {
      return binding.origin_param.clone();
    }
    self.cx.fn_params().iter().any(|(param, _)| param == name).then(|| name.to_string())
  }

  /// Maps every in-scope variable (parameters and local bindings carrying one)
  /// to the function parameter it originated from. Called only when entering a
  /// `with` section.
  fn param_origins(&self) -> BTreeMap<String, String> {
    let mut origins = BTreeMap::new();
    for (param, _) in self.cx.fn_params() {
      origins.insert(param.clone(), param.clone());
    }
    for binding in &self.bindings {
      if let Some(name) = &binding.name {
        match &binding.origin_param {
          | Some(origin) => {
            origins.insert(name.clone(), origin.clone());
          },
          | None => {
            origins.remove(name);
          },
        }
      }
    }
    origins
  }

  /// `drop(name)` in the block that starts at `outer`: releases the guard
  /// that `name` refers to, if the binding in scope is one.
  fn release(&mut self, outer: usize, name: &str) {
    let in_scope = self.bindings.iter().rposition(|binding| binding.name.as_deref() == Some(name));
    if let Some(index) = in_scope
      && index >= outer
      && self.bindings[index].kind == BindingKind::Guard
    {
      self.bindings[index].kind = BindingKind::Value;
    }
  }

  /// `name = <value>;` in the block that starts at `outer`, when `name` refers
  /// to a binding of that block: a value that takes a lock makes it hold a
  /// guard again, and a value that plainly holds none (see [`holds_no_guard`])
  /// drops the guard it held. Any other value leaves it held. Like `release`,
  /// it leaves the guards of enclosing blocks as they are. The name stands for
  /// the contents of the field that the new value reads, if any. A binding of a
  /// closure literal, in any block, stops being one once anything but a
  /// closure literal is assigned to it.
  fn relock(&mut self, outer: usize, expr: &Expr) {
    let Expr::Assign(assign) = expr else {
      return;
    };
    let Expr::Path(path) = assign.left.as_ref() else {
      return;
    };
    let Some(name) = path.path.get_ident().map(ToString::to_string) else {
      return;
    };
    // A borrow into a temporary guard lives only to the end of an assignment;
    // only a `let` extends it.
    let holds_guard = !matches!(assign.right.as_ref(), Expr::Reference(_)) && self.yields_guard(&assign.right);
    let contents = self.contents_of(&assign.right);
    let new_origin = section_drop::expr_carries_param(&assign.right, &|ident| self.resolve_origin(ident));
    let Some(index) = self.bindings.iter().rposition(|binding| binding.name.as_deref() == Some(name.as_str())) else {
      return;
    };
    let binding = &mut self.bindings[index];
    if new_origin.is_some() {
      binding.origin_param = new_origin;
    } else if holds_no_guard(&assign.right) {
      binding.origin_param = None;
    }
    if binding.kind == BindingKind::ClosureLiteral && !matches!(assign.right.as_ref(), Expr::Closure(_)) {
      binding.kind = BindingKind::Value;
    }
    if index < outer {
      return;
    }
    if holds_guard {
      binding.kind = BindingKind::Guard;
      binding.fields = guard_source_fields(&assign.right);
    } else if binding.kind == BindingKind::Guard && holds_no_guard(&assign.right) {
      binding.kind = BindingKind::Value;
    }
    binding.contents = contents.filter(|_| binding.kind != BindingKind::Value);
  }

  /// The field whose old value an assignment to `place` drops under the
  /// guard, when `live`: lock-callback (a), judged by `syn_check_judge`.
  fn replaced_drop(&self, place: &Expr, live: bool) -> Option<String> {
    // The rule reports nothing outside a guard; skip lowering the file for it.
    if !live && LOCK_CALLBACK.only_while_live {
      return None;
    }
    let bindings: Vec<ScopeBinding<'_>> = self
      .bindings
      .iter()
      .map(|binding| ScopeBinding { name: binding.name.as_deref(), kind: binding.kind, fields: &binding.fields })
      .collect();
    lowering::replaced_drop(place, live, &bindings, self.cx)
      .map(|field| format!("代入で置き換えた `{field}` の古い値の `Drop`（取り出してガードの外で落とす）"))
  }

  /// The field whose contents `expr` is, read right there or through a local
  /// name that stands for them.
  fn contents_of(&self, expr: &Expr) -> Option<FieldUse> {
    user_key::contents_field(expr, |name| {
      self.bindings.iter().rev().find(|binding| binding.name.as_deref() == Some(name))?.contents.clone()
    })
  }

  /// Whether a binding in scope hides a parameter named `name`.
  fn shadows(&self, name: &str) -> bool {
    self.bindings.iter().any(|binding| binding.name.as_deref() == Some(name))
  }

  /// Reports, inside a `with` section with no guard of its own, a parameter
  /// closure that `call` runs (`read(cell)`). Under a guard, the ordinary
  /// checks report the same call.
  fn report_call_in_section(&mut self, call: &ExprCall) {
    if self.sections == 0 {
      return;
    }
    if let Some(name) = user_call::called_param(call, self.cx).filter(|name| !self.shadows(name)) {
      self.section_reported.insert(name.clone());
      let what = format!("引数のクロージャ `{name}`（`with` の区間の中。呼ぶのは区間の外で）");
      self.report_with(call.func.span(), Some(what));
    }
  }

  /// Reports, inside a `with` section with no guard of its own, a parameter
  /// closure that `call` hands to a method that runs it (`cell.map(read)`).
  fn report_method_in_section(&mut self, call: &ExprMethodCall) {
    if self.sections == 0 {
      return;
    }
    if STORING_METHODS.contains(&call.method.to_string().as_str()) {
      return;
    }
    for argument in &call.args {
      if let Some(name) = user_call::passed_param(argument, self.cx).filter(|name| !self.shadows(name)) {
        self.section_reported.insert(name);
        self.report_with(argument.span(), user_call::closure_argument(argument, self.cx));
      }
    }
  }

  /// Whether `name` refers to a closure literal bound by a `let` in scope.
  fn is_closure_literal(&self, name: &str) -> bool {
    self
      .bindings
      .iter()
      .rev()
      .find(|binding| binding.name.as_deref() == Some(name))
      .is_some_and(|binding| binding.kind == BindingKind::ClosureLiteral)
  }

  /// Scans `expr` with a guard alive when `locked`. Returns whether a guard
  /// made in `expr` is still alive after it, until the end of the statement.
  fn expr(&mut self, expr: &Expr, locked: bool) -> bool {
    match expr {
      | Expr::MethodCall(call) => self.method_call(call, locked),
      | Expr::Call(call) => self.call(call, locked),
      | Expr::Binary(binary) => {
        let left = self.expr(&binary.left, locked);
        let right = self.expr(&binary.right, locked || left);
        if locked || left || right || self.sections > 0 {
          self.report_with(binary.op.span(), user_call::binary(binary, self.cx));
        }
        left || right
      },
      | Expr::If(expr_if) => {
        let made = self.expr(&expr_if.cond, locked);
        let mark = self.bindings.len();
        for pat in let_patterns(&expr_if.cond) {
          self.shadow(pat);
        }
        self.block(&expr_if.then_branch, locked || (made && has_let(&expr_if.cond)));
        self.bindings.truncate(mark);
        if let Some((_, else_branch)) = &expr_if.else_branch {
          self.expr(else_branch, locked);
        }
        false
      },
      | Expr::Match(expr_match) => {
        let made = self.expr(&expr_match.expr, locked);
        for arm in &expr_match.arms {
          let mark = self.bindings.len();
          self.shadow(&arm.pat);
          if let Some((_, guard)) = &arm.guard {
            self.expr(guard, locked || made);
          }
          self.expr(&arm.body, locked || made);
          self.bindings.truncate(mark);
        }
        made
      },
      | Expr::While(expr_while) => {
        let made = self.expr(&expr_while.cond, locked);
        let mark = self.bindings.len();
        for pat in let_patterns(&expr_while.cond) {
          self.shadow(pat);
        }
        self.block(&expr_while.body, locked || (made && has_let(&expr_while.cond)));
        self.bindings.truncate(mark);
        false
      },
      | Expr::ForLoop(for_loop) => {
        let made = self.expr(&for_loop.expr, locked);
        let mark = self.bindings.len();
        self.shadow(&for_loop.pat);
        self.block(&for_loop.body, locked || made);
        self.bindings.truncate(mark);
        false
      },
      | Expr::Loop(expr_loop) => {
        self.block(&expr_loop.body, locked);
        false
      },
      | Expr::Block(expr_block) => {
        self.block(&expr_block.block, locked);
        false
      },
      | Expr::Unsafe(expr_unsafe) => {
        self.block(&expr_unsafe.block, locked);
        false
      },
      | Expr::Closure(closure) => {
        let outside = self.bindings.clone();
        for input in &closure.inputs {
          self.shadow(input);
        }
        self.expr(&closure.body, locked);
        self.bindings = outside;
        false
      },
      | Expr::Let(expr_let) => self.expr(&expr_let.expr, locked),
      | Expr::Field(field) => self.expr(&field.base, locked),
      | Expr::Paren(paren) => self.expr(&paren.expr, locked),
      | Expr::Group(group) => self.expr(&group.expr, locked),
      | Expr::Reference(reference) => self.expr(&reference.expr, locked),
      | Expr::Unary(unary) => self.expr(&unary.expr, locked),
      | Expr::Cast(cast) => self.expr(&cast.expr, locked),
      | Expr::Try(expr_try) => self.expr(&expr_try.expr, locked),
      | Expr::Await(expr_await) => self.expr(&expr_await.base, locked),
      | Expr::Return(expr_return) => expr_return.expr.as_ref().is_some_and(|inner| self.expr(inner, locked)),
      | Expr::Break(expr_break) => expr_break.expr.as_ref().is_some_and(|inner| self.expr(inner, locked)),
      | Expr::Index(index) => {
        let base = self.expr(&index.expr, locked);
        base | self.expr(&index.index, locked || base)
      },
      | Expr::Assign(assign) => {
        let right = self.expr(&assign.right, locked);
        let left = self.expr(&assign.left, locked || right);
        let live = locked || right || left || self.sections > 0;
        let replaced = self.replaced_drop(&assign.left, live);
        self.report_with(assign.eq_token.span(), replaced);
        right | left
      },
      | Expr::Tuple(tuple) => self.sequence(tuple.elems.iter(), locked),
      | Expr::Array(array) => self.sequence(array.elems.iter(), locked),
      | Expr::Struct(expr_struct) => {
        let made = self.sequence(expr_struct.fields.iter().map(|field| &field.expr), locked);
        made | expr_struct.rest.as_ref().is_some_and(|rest| self.expr(rest, locked || made))
      },
      | Expr::Range(range) => self.sequence(range.start.iter().chain(range.end.iter()).map(AsRef::as_ref), locked),
      | _ => false,
    }
  }

  /// Scans operands evaluated left to right. A guard made by one is alive
  /// while the later ones run.
  fn sequence<'e>(&mut self, operands: impl Iterator<Item = &'e Expr>, locked: bool) -> bool {
    let mut made = false;
    for operand in operands {
      made |= self.expr(operand, locked || made);
    }
    made
  }

  fn method_call(&mut self, call: &ExprMethodCall, locked: bool) -> bool {
    let receiver = self.expr(&call.receiver, locked);
    let made = if call.method == "with" {
      self.section(call, locked || receiver)
    } else {
      receiver | self.sequence(call.args.iter(), locked || receiver)
    };
    let made = receiver | made;
    if let Some(task) = user_call::run_receiver(call).filter(|task| self.is_runnable(task)) {
      self.report_runnable(task, call.method.span(), RUNNABLE_RUN, locked || made);
    }
    if locked || made || self.sections > 0 {
      let what = user_call::method(call, self.cx)
        .or_else(|| publication::method(call))
        .or_else(|| user_key::lookup(call, self.contents_of(&call.receiver).as_ref(), self.cx));
      self.report_with(call.method.span(), what);
    }
    if locked || made {
      if !STORING_METHODS.contains(&call.method.to_string().as_str()) {
        self.report_closure_arguments(call.args.iter());
      }
    } else {
      self.report_method_in_section(call);
    }
    made || self.is_guard_method(call)
  }

  /// Scans the arguments of a `with` call. The parameter of a closure
  /// argument is the place the lock guards, reached through the fields of
  /// the receiver, and its body runs inside the section.
  fn section(&mut self, call: &ExprMethodCall, locked: bool) -> bool {
    let fields = user_call::field_uses_on_the_way(&call.receiver);
    let mut made = false;
    for argument in &call.args {
      let Expr::Closure(closure) = user_call::strip_parens(argument) else {
        made |= self.expr(argument, locked || made);
        continue;
      };
      let outside = self.bindings.clone();
      let visible_origins = self.param_origins();
      for input in &closure.inputs {
        self.shadow(input);
      }
      if let Some(place) = closure.inputs.first().and_then(bound_name) {
        self.bindings.push(Binding {
          name: Some(place),
          kind: BindingKind::SectionPlace,
          fields: fields.clone(),
          contents: self.contents_of(&call.receiver),
          origin_param: None,
        });
      }
      let outer_reported = mem::take(&mut self.section_reported);
      self.sections += 1;
      self.expr(&closure.body, locked || made);
      self.sections -= 1;
      let reported_here = mem::replace(&mut self.section_reported, outer_reported);
      self.bindings = outside;
      for name in
        section_drop::check_section(&call.receiver, closure, &fields, &visible_origins, &reported_here, self.cx)
      {
        let kind = if self.cx.param_has_bound(&name, OWNED_RUNNABLE) { "`Runnable`" } else { "クロージャ" };
        let what =
          format!("`with` の区間へ値で持ち込んだ{kind} `{name}` の `Drop`（持たせない道では区間の外へ返して落とす）");
        self.report_with(call.method.span(), Some(what));
      }
    }
    made
  }

  fn call(&mut self, call: &ExprCall, locked: bool) -> bool {
    let made = self.expr(&call.func, locked);
    let made = made | self.sequence(call.args.iter(), locked || made);
    self.report_runnable_call(call, locked || made);
    if locked || made || self.sections > 0 {
      self.report_with(call.func.span(), publication::call(call));
    }
    if (locked || made) && !callee_name(call).is_some_and(|name| self.is_closure_literal(&name)) {
      if self.sections > 0
        && let Some(name) = user_call::called_param(call, self.cx).filter(|name| !self.shadows(name))
      {
        self.section_reported.insert(name);
      }
      self.report_with(call.func.span(), user_call::call(call, self.cx));
    } else if !(locked || made) {
      self.report_call_in_section(call);
    }
    made || self.is_guard_call(call)
  }

  /// Reports `Runnable::run(task)`, and `drop(task)` of a parameter or a field
  /// that owns a `Runnable`.
  fn report_runnable_call(&mut self, call: &ExprCall, locked: bool) {
    if let Some(task) = user_call::runnable_run_operand(call) {
      self.report_runnable(task, call.func.span(), RUNNABLE_RUN, locked);
    } else if let Some(task) = user_call::drop_operand(call).filter(|task| self.is_runnable(task)) {
      self.report_runnable(task, call.func.span(), RUNNABLE_DROP, locked);
    }
  }

  /// Whether `operand` is declared to own a `Runnable`, as a parameter that no
  /// binding hides or as a field.
  fn is_runnable(&self, operand: &Expr) -> bool {
    user_call::is_declared_runnable(operand, self.cx)
      && !user_call::param_name(operand, self.cx).is_some_and(|name| self.shadows(&name))
  }

  /// Reports `what` done to `task` under a guard or in a `with` section, and
  /// keeps `section_drop` from reporting the same parameter once more.
  fn report_runnable(&mut self, task: &Expr, span: proc_macro2::Span, what: &str, locked: bool) {
    if !locked && self.sections == 0 {
      return;
    }
    if self.sections > 0
      && let Some(name) = user_call::param_name(task, self.cx).filter(|name| !self.shadows(name))
    {
      self.section_reported.insert(name);
    }
    self.report_with(span, Some(what.to_string()));
  }

  fn report_closure_arguments<'e>(&mut self, arguments: impl Iterator<Item = &'e Expr>) {
    for argument in arguments {
      if self.sections > 0
        && let Some(name) = user_call::passed_param(argument, self.cx).filter(|name| !self.shadows(name))
      {
        self.section_reported.insert(name);
      }
      self.report_with(argument.span(), user_call::closure_argument(argument, self.cx));
    }
  }

  fn report_with(&mut self, span: proc_macro2::Span, what: Option<String>) {
    if let Some(what) = what {
      self.sink.report(
        Position::from(span.start()),
        format!(
          "ロックのガードが生きている区間で {what} を呼んでいます。呼んだ先が同じロックを取ると戻らないので、ガードを落としてから呼んでください"
        ),
      );
    }
  }

  fn is_guard_method(&self, call: &ExprMethodCall) -> bool {
    let name = call.method.to_string();
    (call.args.is_empty() && GUARD_METHODS.contains(&name.as_str())) || self.cx.is_guard_fn(&name)
  }

  fn is_guard_call(&self, call: &ExprCall) -> bool {
    let Expr::Path(path) = call.func.as_ref() else {
      return false;
    };
    path.path.segments.last().is_some_and(|segment| {
      let name = segment.ident.to_string();
      GUARD_FUNCTIONS.contains(&name.as_str()) || self.cx.is_guard_fn(&name)
    })
  }

  /// Whether a `let` of `expr` holds a guard: a call that takes a lock, maybe
  /// followed by `?`, `.await` or an unwrapping call; a block, `if` or
  /// `match` that ends in one; or a borrow of a place in one
  /// (`&mutex.lock().field`), whose temporary the `let` extends.
  fn yields_guard(&self, expr: &Expr) -> bool {
    match expr {
      | Expr::Block(block) => tail(&block.block).is_some_and(|tail| self.yields_guard(tail)),
      | Expr::Unsafe(block) => tail(&block.block).is_some_and(|tail| self.yields_guard(tail)),
      | Expr::If(expr_if) => {
        tail(&expr_if.then_branch).is_some_and(|tail| self.yields_guard(tail))
          || expr_if.else_branch.as_ref().is_some_and(|(_, other)| self.yields_guard(other))
      },
      | Expr::Match(expr_match) => expr_match.arms.iter().any(|arm| self.yields_guard(&arm.body)),
      | Expr::Reference(reference) => self.yields_guard(place_root(&reference.expr)),
      | Expr::MethodCall(call) if UNWRAPPERS.contains(&call.method.to_string().as_str()) => {
        self.yields_guard(&call.receiver)
      },
      | Expr::MethodCall(call) => self.is_guard_method(call),
      | Expr::Call(call) => self.is_guard_call(call),
      | Expr::Try(expr_try) => self.yields_guard(&expr_try.expr),
      | Expr::Await(expr_await) => self.yields_guard(&expr_await.base),
      | Expr::Paren(paren) => self.yields_guard(&paren.expr),
      | _ => false,
    }
  }
}

/// The tail expression of `block`, when it ends in one.
/// The fields read on the way to the lock a guard expression takes, through
/// the blocks, `if` branches and `match` arms that yield the guard and the
/// unwrapping around them
/// (`let slot = if a { self.x.lock() } else { self.y.lock() };`).
fn guard_source_fields(expr: &Expr) -> Vec<FieldUse> {
  match expr {
    | Expr::Block(block) => tail(&block.block).map(guard_source_fields).unwrap_or_default(),
    | Expr::Unsafe(block) => tail(&block.block).map(guard_source_fields).unwrap_or_default(),
    | Expr::Paren(paren) => guard_source_fields(&paren.expr),
    | Expr::If(expr_if) => {
      let mut fields = tail(&expr_if.then_branch).map(guard_source_fields).unwrap_or_default();
      if let Some((_, other)) = &expr_if.else_branch {
        fields.extend(guard_source_fields(other));
      }
      fields
    },
    | Expr::Match(expr_match) => expr_match.arms.iter().flat_map(|arm| guard_source_fields(&arm.body)).collect(),
    | Expr::MethodCall(call) if UNWRAPPERS.contains(&call.method.to_string().as_str()) => {
      guard_source_fields(&call.receiver)
    },
    | Expr::Try(expr_try) => guard_source_fields(&expr_try.expr),
    | Expr::Await(expr_await) => guard_source_fields(&expr_await.base),
    | _ => user_call::field_uses_on_the_way(expr),
  }
}

fn tail(block: &Block) -> Option<&Expr> {
  match block.stmts.last()? {
    | Stmt::Expr(expr, None) => Some(expr),
    | _ => None,
  }
}

/// The value a place expression reads from: `mutex.lock()` in
/// `mutex.lock().items[0].name` and in `*mutex.lock()`.
fn place_root(expr: &Expr) -> &Expr {
  match expr {
    | Expr::Field(field) => place_root(&field.base),
    | Expr::Index(index) => place_root(&index.expr),
    | Expr::Unary(unary) if matches!(unary.op, syn::UnOp::Deref(_)) => place_root(&unary.expr),
    | Expr::Paren(paren) => place_root(&paren.expr),
    | other => other,
  }
}

impl Binding {
  fn holds_guard(&self) -> bool {
    matches!(self.kind, BindingKind::Guard | BindingKind::BorrowedGuard)
  }
}

/// Whether `expr` plainly holds no guard: a literal, `()`, `None`, or `Err(..)`
/// of values that plainly hold none.
/// A value the scan cannot judge, such as `result.or_else(..)`, may still hold
/// the guard it was made from.
fn holds_no_guard(expr: &Expr) -> bool {
  match expr {
    | Expr::Lit(_) => true,
    | Expr::Tuple(tuple) => tuple.elems.is_empty(),
    | Expr::Path(path) => path.path.is_ident("None"),
    | Expr::Call(call) => {
      matches!(call.func.as_ref(), Expr::Path(path) if path.path.is_ident("Err"))
        && call.args.iter().all(holds_no_guard)
    },
    | Expr::Paren(paren) => holds_no_guard(&paren.expr),
    | _ => false,
  }
}

/// Whether `pat` binds a name, so that the value it matches is kept. `_` and
/// `Ok(_)` drop the value at the end of the `let`, unless the value is a
/// borrow, whose temporary the `let` extends.
fn binds_a_value(pat: &Pat) -> bool {
  struct Finder(bool);
  impl<'ast> Visit<'ast> for Finder {
    fn visit_pat_ident(&mut self, _pat: &'ast syn::PatIdent) {
      self.0 = true;
    }
  }
  let mut finder = Finder(false);
  Visit::visit_pat(&mut finder, pat);
  finder.0
}

/// The name a call calls, when its callee is a single identifier, inside any
/// parentheses.
fn callee_name(call: &ExprCall) -> Option<String> {
  let mut callee = call.func.as_ref();
  while let Expr::Paren(syn::ExprParen { expr, .. }) | Expr::Group(syn::ExprGroup { expr, .. }) = callee {
    callee = &**expr;
  }
  let Expr::Path(path) = callee else {
    return None;
  };
  path.path.get_ident().map(ToString::to_string)
}

/// The single name a `let` pattern binds the guard to: `guard`, `mut guard`,
/// `Some(guard)` (with `let .. else`), or `guard: MutexGuard<..>`.
fn bound_name(pat: &Pat) -> Option<String> {
  match pat {
    | Pat::Ident(ident) => Some(ident.ident.to_string()),
    | Pat::Type(typed) => bound_name(&typed.pat),
    | Pat::TupleStruct(tuple) if tuple.elems.len() == 1 => bound_name(&tuple.elems[0]),
    | _ => None,
  }
}

/// The name in a `drop(name)` statement, with or without a `mem::` path.
fn dropped_name(expr: &Expr) -> Option<String> {
  let Expr::Call(call) = expr else {
    return None;
  };
  let Expr::Path(func) = call.func.as_ref() else {
    return None;
  };
  if func.path.segments.last()?.ident != "drop" || call.args.len() != 1 {
    return None;
  }
  let Expr::Path(argument) = &call.args[0] else {
    return None;
  };
  argument.path.get_ident().map(ToString::to_string)
}

/// Every name `pat` binds.
fn pattern_names(pat: &Pat) -> Vec<String> {
  struct Finder(Vec<String>);
  impl<'ast> Visit<'ast> for Finder {
    fn visit_pat_ident(&mut self, pat: &'ast syn::PatIdent) {
      self.0.push(pat.ident.to_string());
      visit::visit_pat_ident(self, pat);
    }
  }
  let mut finder = Finder(Vec::new());
  Visit::visit_pat(&mut finder, pat);
  finder.0
}

/// The patterns of the `let`s in an `if` or `while` condition.
fn let_patterns(cond: &Expr) -> Vec<&Pat> {
  match cond {
    | Expr::Let(expr_let) => vec![&*expr_let.pat],
    | Expr::Binary(binary) => {
      let mut patterns = let_patterns(&binary.left);
      patterns.extend(let_patterns(&binary.right));
      patterns
    },
    | Expr::Paren(paren) => let_patterns(&paren.expr),
    | _ => Vec::new(),
  }
}

fn has_let(cond: &Expr) -> bool {
  match cond {
    | Expr::Let(_) => true,
    | Expr::Binary(binary) => has_let(&binary.left) || has_let(&binary.right),
    | Expr::Paren(paren) => has_let(&paren.expr),
    | _ => false,
  }
}
