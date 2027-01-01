use std::collections::BTreeSet;

use syn::{Expr, ExprMethodCall};

use super::{
  fn_context::FnContext,
  user_call::{self, FieldUse},
};

/// What `carried_traits` lists for a key type whose `Eq` and `Hash` the user
/// writes although no generic shows it: a `TimerKey`. The `=` keeps it apart
/// from a bound on a trait.
pub(super) const USER_KEY: &str = "=UserKey";

/// What `carried_traits` lists for a map or a set that looks such a key, or a
/// generic bounded by one of [`KEY_TRAITS`], up.
pub(super) const KEYED_BY_USER: &str = "=KeyedByUser";

/// The traits whose implementation a lookup of a key runs.
const KEY_TRAITS: [&str; 6] = ["Hash", "Eq", "PartialEq", "PartialOrd", "Ord", USER_KEY];

/// The maps and sets whose first type argument is the key.
const KEYED_CONTAINERS: [&str; 4] = ["BTreeMap", "BTreeSet", "HashMap", "HashSet"];

/// The methods of a map or a set that look a key up, or take entries out.
const KEY_METHODS: [&str; 9] =
  ["get", "get_mut", "contains_key", "insert", "remove", "remove_entry", "entry", "get_key_value", "retain"];

/// The methods that copy or borrow a key on its way into a lookup.
const KEY_CONVERSIONS: [&str; 5] = ["clone", "to_owned", "borrow", "as_ref", "into"];

/// The methods between a field and the map in it: those that take its lock, and
/// those that unwrap or borrow. Behind any other method the value is not the
/// map of the field any more (`map.values().next()`).
const MAP_ACCESSORS: [&str; 15] = [
  "lock",
  "try_lock",
  "read",
  "write",
  "try_read",
  "try_write",
  "upgradeable_read",
  "unwrap",
  "expect",
  "unwrap_or_else",
  "as_ref",
  "as_mut",
  "borrow",
  "borrow_mut",
  "deref_mut",
];

/// The modules whose `TimerKey` is another type, a plain number or a plain enum
/// that runs no code of the user: the key of a stream stage and that of a remote
/// timer.
const PLAIN_KEY_MODULES: [&str; 2] = ["async_time", "fraktor_remote_port"];

/// Whether `path`, written out through the `use` of the file, names a key type
/// whose comparison reaches code of the user. The file seldom declares the type,
/// so the name decides, unless the path leads through [`PLAIN_KEY_MODULES`].
pub(super) fn names_user_key(path: &[String]) -> bool {
  path.last().is_some_and(|name| name == "TimerKey")
    && !path.iter().any(|segment| PLAIN_KEY_MODULES.contains(&segment.as_str()))
}

/// Whether a container named `container` whose first type argument carries
/// `traits` looks a key of the user up.
pub(super) fn keyed_by_user(container: &str, traits: &BTreeSet<String>) -> bool {
  KEYED_CONTAINERS.contains(&container) && KEY_TRAITS.iter().any(|name| traits.contains(*name))
}

/// Whether `operand` is, after `&`, `*` and parentheses, a parameter or a field
/// whose declared type holds a generic bounded by `trait_name`, or a key of the
/// user.
pub(super) fn compares_user_value(operand: &Expr, trait_name: &str, cx: &FnContext<'_>) -> bool {
  user_call::param_with(operand, trait_name, cx) || holds_any(operand, &[USER_KEY], cx)
}

/// The lookup of a key of the user that `call` makes: the key it is given is
/// declared as one, or the map it is called on, the contents of the field
/// `map`, is declared with one.
pub(super) fn lookup(call: &ExprMethodCall, map: Option<&FieldUse>, cx: &FnContext<'_>) -> Option<String> {
  let name = call.method.to_string();
  if !KEY_METHODS.contains(&name.as_str()) {
    return None;
  }
  let key = call.args.first()?;
  let given = name != "retain" && holds_any(converted(key), &KEY_TRAITS, cx);
  (given || map.is_some_and(|field| cx.field_holds_bound(field, KEYED_BY_USER) == Some(true)))
    .then(|| format!("`{name}`（利用者のキーの `Hash`・`Eq`・`Ord`・`Drop` の実装）"))
}

fn holds_any(operand: &Expr, traits: &[&str], cx: &FnContext<'_>) -> bool {
  match user_call::strip_parens(operand) {
    | Expr::Reference(reference) => holds_any(&reference.expr, traits, cx),
    | Expr::Unary(unary) => holds_any(&unary.expr, traits, cx),
    | Expr::Path(path) => {
      path.path.get_ident().is_some_and(|ident| traits.iter().any(|name| cx.param_has_bound(&ident.to_string(), name)))
    },
    | field @ Expr::Field(_) => user_call::field_uses_on_the_way(field)
      .first()
      .is_some_and(|field| traits.iter().any(|name| cx.field_holds_bound(field, name) == Some(true))),
    | _ => false,
  }
}

fn converted(key: &Expr) -> &Expr {
  match user_call::strip_parens(key) {
    | Expr::MethodCall(call) if call.args.is_empty() && KEY_CONVERSIONS.iter().any(|name| call.method == name) => {
      converted(&call.receiver)
    },
    | Expr::Reference(reference) => converted(&reference.expr),
    | other => other,
  }
}

/// The field whose contents `expr` is, behind its lock and what wraps them.
/// `bound` gives the field that a local name stands for.
pub(super) fn contents_field(expr: &Expr, bound: impl Fn(&str) -> Option<FieldUse>) -> Option<FieldUse> {
  let mut current = expr;
  loop {
    current = match current {
      | Expr::Field(_) => return user_call::field_uses_on_the_way(current).into_iter().next(),
      | Expr::Path(path) => return bound(&path.path.get_ident()?.to_string()),
      | Expr::MethodCall(call) if MAP_ACCESSORS.iter().any(|name| call.method == name) => &call.receiver,
      | Expr::Try(expr_try) => &expr_try.expr,
      | Expr::Reference(reference) => &reference.expr,
      | Expr::Unary(unary) => &unary.expr,
      | Expr::Paren(paren) => &paren.expr,
      | Expr::Group(group) => &group.expr,
      | _ => return None,
    };
  }
}
