use syn::{BinOp, Expr, ExprBinary, ExprCall, ExprMethodCall, Member};

use super::{
  fn_context::{FnContext, OWNED_RUNNABLE},
  user_key,
};

/// The methods that clone the element type.
use core::iter;
const CLONE_METHODS: [&str; 5] = ["clone", "cloned", "clone_from", "to_vec", "to_owned"];

/// The methods that compare with the element type, keyed by the trait whose
/// implementation they run.
const COMPARE_METHODS: [(&str, &[&str]); 3] = [
  ("PartialEq", &["eq", "ne", "contains"]),
  ("PartialOrd", &["partial_cmp", "lt", "le", "gt", "ge"]),
  ("Ord", &["cmp", "binary_search"]),
];

/// The questions about the type of a message that a `MessageEnvelope` answers,
/// which a user may implement: the kernel's two and the trait's own.
const ENVELOPE_METHODS: [&str; 3] = ["marker_type_id", "message_type_id", "receive_timeout_type_id"];

/// The question of [`ENVELOPE_METHODS`] that `call` asks.
fn envelope_question(call: &ExprMethodCall) -> Option<String> {
  let name = call.method.to_string();
  (ENVELOPE_METHODS.contains(&name.as_str()) && call.args.is_empty())
    .then(|| format!("`{name}`（`MessageEnvelope` の実装）"))
}

/// Tells whether the name of a parameter means another binding where a call is.
pub(super) type Hidden<'h> = &'h dyn Fn(&str) -> bool;

/// What a method call under a live guard runs, when it runs code the caller
/// does not own.
///
/// A comparison counts when the receiver or an argument is a parameter whose
/// type holds a generic bounded by the trait. `Clone` is judged by
/// [`clones_bound_generic`].
pub(super) fn method(call: &ExprMethodCall, cx: &FnContext<'_>, hidden: Hidden<'_>) -> Option<String> {
  let name = call.method.to_string();
  if (name == "wake" || name == "wake_by_ref") && call.args.is_empty() {
    return Some(format!("`Waker::{name}`"));
  }
  if let Some(question) = envelope_question(call) {
    return Some(question);
  }
  if CLONE_METHODS.contains(&name.as_str()) && clones_bound_generic(&call.receiver, cx, hidden) {
    return Some(format!("`{name}`（`Clone` の実装）"));
  }
  let (trait_name, _) = COMPARE_METHODS.iter().find(|(_, methods)| methods.contains(&name.as_str()))?;
  let operands = iter::once(call.receiver.as_ref()).chain(call.args.iter());
  operands
    .into_iter()
    .any(|operand| user_key::compares_user_value(operand, trait_name, cx, hidden))
    .then(|| format!("`{name}`（`{trait_name}` の実装）"))
}

/// Whether cloning `receiver` clones a generic bounded by `Clone`.
///
/// When the receiver is reached through fields that a struct of the file
/// declares (`self.lock().messages.front()`), their declared types decide:
/// `messages: VecDeque<T>` holds `T` by value, `VecDeque<Arc<T>>` does not.
/// Otherwise the receiver must be a parameter whose type holds such a generic,
/// or the function must return one by value.
fn clones_bound_generic(receiver: &Expr, cx: &FnContext<'_>, hidden: Hidden<'_>) -> bool {
  let declared: Vec<bool> =
    field_uses_on_the_way(receiver).iter().filter_map(|field| cx.field_holds_bound(field, "Clone")).collect();
  if !declared.is_empty() {
    return declared.contains(&true);
  }
  param_with(receiver, "Clone", cx, hidden) || cx.returns_bound("Clone")
}

/// The name of the parameter closure that `call` runs (`read(cell)`).
pub(super) fn called_param(call: &ExprCall, cx: &FnContext<'_>) -> Option<String> {
  let Expr::Path(path) = strip_parens(&call.func) else {
    return None;
  };
  let name = path.path.get_ident()?.to_string();
  cx.is_closure_param(&name).then_some(name)
}

/// The name of the parameter closure that `argument` hands over, by value or
/// by reference (`map(read)`, `for_each(&mut f)`).
pub(super) fn passed_param(argument: &Expr, cx: &FnContext<'_>) -> Option<String> {
  let inner = match strip_parens(argument) {
    | Expr::Reference(reference) => strip_parens(&reference.expr),
    | other => other,
  };
  let Expr::Path(path) = inner else {
    return None;
  };
  let name = path.path.get_ident()?.to_string();
  cx.is_closure_param(&name).then_some(name)
}

/// The operand of `task.run()`.
pub(super) fn run_receiver(call: &ExprMethodCall) -> Option<&Expr> {
  (call.method == "run" && call.args.is_empty()).then_some(&*call.receiver)
}

/// The operand of `Runnable::run(task)`, whose path names the type.
pub(super) fn runnable_run_operand(call: &ExprCall) -> Option<&Expr> {
  let Expr::Path(path) = strip_parens(&call.func) else {
    return None;
  };
  let mut last = path.path.segments.iter().rev();
  let names_run = last.next().is_some_and(|segment| segment.ident == "run")
    && last.next().is_some_and(|segment| segment.ident == "Runnable");
  if names_run { call.args.first() } else { None }
}

/// The operand of `drop(task)`, with or without a `mem::` path.
pub(super) fn drop_operand(call: &ExprCall) -> Option<&Expr> {
  let Expr::Path(path) = strip_parens(&call.func) else {
    return None;
  };
  if path.path.segments.last()?.ident == "drop" { call.args.first() } else { None }
}

/// The name of the parameter that `operand` is.
pub(super) fn param_name(operand: &Expr, cx: &FnContext<'_>) -> Option<String> {
  let Expr::Path(path) = strip_parens(operand) else {
    return None;
  };
  let name = path.path.get_ident()?.to_string();
  cx.fn_params().iter().any(|(param, _)| param == &name).then_some(name)
}

/// Whether `operand` is a parameter or a field whose declared type owns a
/// `Runnable`. A local binding is neither: no value is followed (#1982).
pub(super) fn is_declared_runnable(operand: &Expr, cx: &FnContext<'_>) -> bool {
  match strip_parens(operand) {
    | field @ Expr::Field(_) => field_uses_on_the_way(field)
      .first()
      .is_some_and(|field| cx.field_holds_bound(field, OWNED_RUNNABLE) == Some(true)),
    | other => param_name(other, cx).is_some_and(|name| cx.param_has_bound(&name, OWNED_RUNNABLE)),
  }
}

/// A field read on the way to a place. `on_self` when it is read right on
/// `self` (`self.sink` in `self.sink.lock()`), so that its owner is the struct
/// of the enclosing `impl`. A `positional` field (`self.0`) is named by its
/// index.
#[derive(Clone)]
pub(super) struct FieldUse {
  pub(super) name: String,
  pub(super) on_self: bool,
  pub(super) positional: bool,
}

/// The fields read on the way to `expr`, through method calls, indexing,
/// `?`, `&`, `*` and parentheses.
pub(super) fn field_uses_on_the_way(expr: &Expr) -> Vec<FieldUse> {
  let mut fields = Vec::new();
  let mut current = expr;
  loop {
    current = match current {
      | Expr::Field(field) => {
        let on_self = matches!(strip_parens(&field.base), Expr::Path(path) if path.path.is_ident("self"));
        fields.push(match &field.member {
          | Member::Named(name) => FieldUse { name: name.to_string(), on_self, positional: false },
          | Member::Unnamed(index) => FieldUse { name: index.index.to_string(), on_self, positional: true },
        });
        &field.base
      },
      | Expr::MethodCall(call) => &call.receiver,
      | Expr::Index(index) => &index.expr,
      | Expr::Try(expr_try) => &expr_try.expr,
      | Expr::Reference(reference) => &reference.expr,
      | Expr::Unary(unary) => &unary.expr,
      | Expr::Paren(paren) => &paren.expr,
      | Expr::Group(group) => &group.expr,
      | _ => return fields,
    };
  }
}

/// A call of a closure or a function value: a local name that holds one, a
/// field, or the result of another expression.
pub(super) fn call(call: &ExprCall, cx: &FnContext<'_>) -> Option<String> {
  match strip_parens(&call.func) {
    | Expr::Path(path) => {
      let ident = path.path.get_ident()?.to_string();
      cx.is_callable(&ident).then(|| format!("クロージャ `{ident}`"))
    },
    | Expr::Field(_) | Expr::MethodCall(_) | Expr::Index(_) | Expr::Call(_) => {
      Some("フィールドか式が持つクロージャ".to_string())
    },
    | _ => None,
  }
}

/// A closure parameter handed to a method, such as `iter.for_each(f)`, which
/// calls it there.
pub(super) fn closure_argument(argument: &Expr, cx: &FnContext<'_>) -> Option<String> {
  passed_param(argument, cx).map(|name| format!("クロージャ `{name}`（引数に渡した先で呼ばれる）"))
}

/// A comparison operator with an operand that is a parameter typed with a
/// generic bounded by the trait the operator runs.
pub(super) fn binary(binary: &ExprBinary, cx: &FnContext<'_>, hidden: Hidden<'_>) -> Option<String> {
  let (symbol, trait_name) = match binary.op {
    | BinOp::Eq(_) => ("==", "PartialEq"),
    | BinOp::Ne(_) => ("!=", "PartialEq"),
    | BinOp::Lt(_) => ("<", "PartialOrd"),
    | BinOp::Le(_) => ("<=", "PartialOrd"),
    | BinOp::Gt(_) => (">", "PartialOrd"),
    | BinOp::Ge(_) => (">=", "PartialOrd"),
    | _ => return None,
  };
  [&binary.left, &binary.right]
    .into_iter()
    .any(|operand| user_key::compares_user_value(operand, trait_name, cx, hidden))
    .then(|| format!("`{symbol}`（`{trait_name}` の実装）"))
}

/// Whether `operand` is, after `&`, `*` and parentheses, a parameter typed
/// with a generic bounded by `trait_name`, and its name is not `hidden`.
pub(super) fn param_with(operand: &Expr, trait_name: &str, cx: &FnContext<'_>, hidden: Hidden<'_>) -> bool {
  match strip_parens(operand) {
    | Expr::Reference(reference) => param_with(&reference.expr, trait_name, cx, hidden),
    | Expr::Unary(unary) => param_with(&unary.expr, trait_name, cx, hidden),
    | Expr::Path(path) => path
      .path
      .get_ident()
      .map(ToString::to_string)
      .is_some_and(|name| !hidden(&name) && cx.param_has_bound(&name, trait_name)),
    | _ => false,
  }
}

pub(super) fn strip_parens(expr: &Expr) -> &Expr {
  match expr {
    | Expr::Paren(paren) => strip_parens(&paren.expr),
    | Expr::Group(group) => strip_parens(&group.expr),
    | other => other,
  }
}
