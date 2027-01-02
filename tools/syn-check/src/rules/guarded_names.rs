// SPDX-License-Identifier: Apache-2.0
//! The names whose values one guard gets, for the rule that asks for a guard of its own around each of them.
use syn::{Expr, ExprCall};

use crate::rules::body_uses::{is_constructor, is_guard, macro_arguments};

/// A plain name in the argument of a guard.
pub(super) struct GuardedName {
  pub(super) name: String,
  /// Whether `into_inner` takes the value out of the guard that it had.
  pub(super) is_taken_out: bool,
}

/// The names in the argument of the guard that `call` makes, one list for what the guard drops in one go.
/// `DropOneByOne` drops each element of an array or of `vec![..]` by itself. Another call makes no guard, so it has no
/// list.
pub(super) fn dropped_in_one_go(call: &ExprCall) -> Vec<Vec<GuardedName>> {
  if !is_guard(&call.func) {
    return Vec::new();
  }
  let values = call.args.iter().flat_map(|argument| {
    let one_by_one = is_one_by_one(&call.func).then(|| elements(argument)).flatten();
    one_by_one.unwrap_or_else(|| vec![argument.clone()])
  });
  let names = values.map(|value| {
    let mut names = Vec::new();
    add_names(&value, &mut names);
    names
  });
  names.collect()
}

fn is_one_by_one(guard: &Expr) -> bool {
  matches!(guard, Expr::Path(guard) if guard.path.segments.last().is_some_and(|last| last.ident == "DropOneByOne"))
}

/// The elements of an array or of `vec![..]`.
fn elements(value: &Expr) -> Option<Vec<Expr>> {
  match value {
    | Expr::Array(array) => Some(array.elems.iter().cloned().collect()),
    | Expr::Macro(call) if call.mac.path.is_ident("vec") => Some(macro_arguments(&call.mac)?.into_iter().collect()),
    | _ => None,
  }
}

/// Adds each name that `value` holds as it is: `value` itself, a part of a tuple, an array, a pointer or a constructor
/// such as `Some(..)`, or the receiver of an `into_..` method. What is in a guard inside has its own.
fn add_names(value: &Expr, names: &mut Vec<GuardedName>) {
  match value {
    | Expr::Path(path) => {
      names.extend(path.path.get_ident().map(|name| GuardedName { name: name.to_string(), is_taken_out: false }));
    },
    | Expr::Paren(inner) => add_names(&inner.expr, names),
    | Expr::Cast(cast) => add_names(&cast.expr, names),
    | Expr::Tuple(tuple) => tuple.elems.iter().for_each(|part| add_names(part, names)),
    | Expr::Call(call) if is_constructor(&call.func) && !is_guard(&call.func) => {
      call.args.iter().for_each(|argument| add_names(argument, names));
    },
    | Expr::MethodCall(call) if call.method.to_string().starts_with("into_") => {
      let inside = names.len();
      add_names(&call.receiver, names);
      names[inside..].iter_mut().for_each(|name| name.is_taken_out |= call.method == "into_inner");
    },
    | _ => elements(value).iter().flatten().for_each(|element| add_names(element, names)),
  }
}
