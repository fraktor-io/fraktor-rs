use syn::{Expr, ExprCall, ExprMethodCall, Pat, spanned::Spanned};

use syn_check_judge::replaced_drop::BindingKind;

use super::{Scan, UNWRAPPERS, bound_name, tail};
use crate::rules::lock_callback::{
  fn_context::RUNNABLE,
  user_call::{field_uses_on_the_way, strip_parens},
};

/// The methods that take values out of the place they are called on, so that
/// the caller owns what they return.
const TAKING_METHODS: [&str; 8] = ["pop", "pop_front", "pop_back", "take", "remove", "swap_remove", "replace", "drain"];

/// The methods that drop the values in the place they are called on.
const CLEARING_METHODS: [&str; 2] = ["clear", "truncate"];

/// The functions of `core::mem` that take the value out of a place.
const TAKING_FUNCTIONS: [&str; 2] = ["take", "replace"];

/// The functions of `Runnable` that make one.
const CONSTRUCTORS: [&str; 3] = ["new", "from_boxed", "from_raw"];

/// Running or dropping a `Runnable` under a lock (#2617).
///
/// A `Runnable` is a closure whose type is erased: `run` calls it, and `Drop`
/// drops what it captured. Like the rest of the rule, this goes by the names
/// that the file spells out, not by inferred types.
impl Scan<'_, '_> {
  /// Reports `task.run()`, and `tasks.clear()` on a place that holds tasks.
  pub(super) fn report_runnable_method(&mut self, call: &ExprMethodCall, locked: bool) {
    if !self.in_lock(locked) {
      return;
    }
    let method = call.method.to_string();
    if method == "run" && call.args.is_empty() && self.owns_runnable(&call.receiver) {
      self.mark_reported(&call.receiver);
      self.report_with(call.method.span(), Some("`Runnable::run`".to_string()));
    } else if CLEARING_METHODS.contains(&method.as_str()) && self.place_holds_runnable(&call.receiver) {
      self.report_runnable_drop(&call.receiver);
    }
  }

  /// Reports `drop(task)`, with or without a `mem::` path.
  pub(super) fn report_dropped_runnable(&mut self, call: &ExprCall, locked: bool) {
    if self.in_lock(locked)
      && last_segment(&call.func).as_deref() == Some("drop")
      && let Some(argument) = call.args.first().filter(|argument| self.owns_runnable(argument))
    {
      self.report_runnable_drop(argument);
    }
  }

  /// Reports a value that nothing keeps: `tasks.pop_front();` and
  /// `let _ = tasks.pop_front();`.
  pub(super) fn report_discarded_runnable(&mut self, value: &Expr, locked: bool) {
    if self.in_lock(locked) && self.owns_runnable(value) {
      self.report_runnable_drop(value);
    }
  }

  /// Whether a `let` that binds `pat` to `init` gives its name a `Runnable`, or
  /// a guard or a borrow of a place that holds one.
  pub(super) fn binds_runnable(&self, pat: &Pat, init: &Expr, kind: BindingKind) -> bool {
    match kind {
      | BindingKind::Value => {
        matches!(pat, Pat::Type(typed) if self.cx.type_owns_runnable(&typed.ty)) || self.owns_runnable(init)
      },
      | BindingKind::ClosureLiteral => false,
      | _ => self.place_holds_runnable(init),
    }
  }

  /// Records the names that `pat` binds to parts of a value, as
  /// [`Scan::shadow`] does. The one name of `Some(task)` stands for a
  /// `Runnable` when `owned`.
  pub(super) fn shadow_matched(&mut self, pat: &Pat, owned: bool) {
    self.shadow(pat);
    if owned
      && let Some(name) = bound_name(pat)
      && let Some(binding) = self.bindings.last_mut().filter(|binding| binding.name.as_deref() == Some(name.as_str()))
    {
      binding.runnable = true;
    }
  }

  /// Whether `expr` is a `Runnable`, or a container of some, that the code owns.
  pub(super) fn owns_runnable(&self, expr: &Expr) -> bool {
    match strip_parens(expr) {
      | Expr::Path(path) => path.path.get_ident().is_some_and(|ident| {
        let name = ident.to_string();
        match self.binding(&name) {
          | Some(binding) => binding.runnable && binding.kind == BindingKind::Value,
          | None => self.cx.param_owns_runnable(&name),
        }
      }),
      | Expr::MethodCall(call) => {
        let method = call.method.to_string();
        if UNWRAPPERS.contains(&method.as_str()) || method == "into_iter" || method == "with_affinity_key" {
          return self.owns_runnable(&call.receiver);
        }
        TAKING_METHODS.contains(&method.as_str()) && self.place_holds_runnable(&call.receiver)
      },
      | Expr::Call(call) => match last_segment(&call.func).as_deref() {
        | Some("Some") => call.args.first().is_some_and(|argument| self.owns_runnable(argument)),
        | Some(name) if TAKING_FUNCTIONS.contains(&name) => {
          call.args.first().is_some_and(|place| self.place_holds_runnable(place))
        },
        | Some(name) => CONSTRUCTORS.contains(&name) && is_runnable_function(&call.func),
        | None => false,
      },
      | Expr::Try(expr_try) => self.owns_runnable(&expr_try.expr),
      | Expr::Block(block) => tail(&block.block).is_some_and(|tail| self.owns_runnable(tail)),
      | Expr::Unsafe(block) => tail(&block.block).is_some_and(|tail| self.owns_runnable(tail)),
      | _ => false,
    }
  }

  /// Whether the place `expr` reaches holds a `Runnable`. The field read last
  /// decides if the file declares it, else the name the place starts at.
  pub(super) fn place_holds_runnable(&self, expr: &Expr) -> bool {
    let declared = field_uses_on_the_way(expr).iter().find_map(|field| self.cx.field_holds_bound(field, RUNNABLE));
    declared.unwrap_or_else(|| {
      place_name(expr).is_some_and(|name| match self.binding(&name) {
        | Some(binding) => binding.runnable,
        | None => self.cx.param_has_bound(&name, RUNNABLE),
      })
    })
  }

  fn in_lock(&self, locked: bool) -> bool {
    locked || self.sections > 0
  }

  fn report_runnable_drop(&mut self, value: &Expr) {
    self.mark_reported(value);
    self.report_with(value.span(), Some("`Runnable` の `Drop`（取り出してガードの外で落とす）".to_string()));
  }

  /// Keeps `section_drop` from reporting the parameter `value` once more.
  fn mark_reported(&mut self, value: &Expr) {
    if self.sections > 0
      && let Some(origin) = place_name(value).and_then(|name| self.resolve_origin(&name))
    {
      self.section_reported.insert(origin);
    }
  }
}

/// The last segment of the path that `func` is.
fn last_segment(func: &Expr) -> Option<String> {
  let Expr::Path(path) = strip_parens(func) else {
    return None;
  };
  path.path.segments.last().map(|segment| segment.ident.to_string())
}

/// Whether `func` is an associated function of `Runnable` (`Runnable::new`).
fn is_runnable_function(func: &Expr) -> bool {
  let Expr::Path(path) = strip_parens(func) else {
    return false;
  };
  path.path.segments.iter().rev().nth(1).is_some_and(|segment| segment.ident == RUNNABLE)
}

/// The name that a place starts at: `state` in `&mut state.tasks`.
fn place_name(expr: &Expr) -> Option<String> {
  let mut current = expr;
  loop {
    current = match current {
      | Expr::Field(field) => &field.base,
      | Expr::MethodCall(call) => &call.receiver,
      | Expr::Index(index) => &index.expr,
      | Expr::Try(expr_try) => &expr_try.expr,
      | Expr::Reference(reference) => &reference.expr,
      | Expr::Unary(unary) => &unary.expr,
      | Expr::Paren(paren) => &paren.expr,
      | Expr::Group(group) => &group.expr,
      | Expr::Path(path) => return path.path.get_ident().map(ToString::to_string),
      | _ => return None,
    };
  }
}
