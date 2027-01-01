use std::{collections::BTreeSet, ffi::OsStr, path::Path as FilePath};

use syn::{Expr, ExprMethodCall, Path};

use super::{
  fn_context::FnContext,
  user_call::{self, FieldUse, Hidden},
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
const KEY_METHODS: [&str; 10] = [
  "get",
  "get_mut",
  "contains",
  "contains_key",
  "insert",
  "remove",
  "remove_entry",
  "entry",
  "get_key_value",
  "retain",
];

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

/// The crate groups whose `TimerKey` is another type, which runs no code of the
/// user: the number of a stream stage's timer, and the enum of the remote
/// timers. No crate of these groups uses the key of the typed actors.
const PLAIN_KEY_GROUPS: [&str; 2] = ["stream", "remote"];

/// The modules of those types, as a path outside their groups writes them
/// (`async_time::TimerKey`).
const PLAIN_KEY_MODULES: [&str; 2] = ["async_time", "fraktor_remote_port"];

/// Whether the file at `path` lies in one of [`PLAIN_KEY_GROUPS`]
/// (`crates/stream/kernel/src/..`).
pub(super) fn has_plain_timer_key(path: &FilePath) -> bool {
  let names: Vec<&OsStr> = path.components().map(|component| component.as_os_str()).collect();
  names.windows(2).any(|pair| pair[0] == "crates" && PLAIN_KEY_GROUPS.iter().any(|group| pair[1] == *group))
}

/// Whether `path`, just as it is written, names a key type whose comparison
/// reaches code of the user. No `use` is followed (#1982), so a `TimerKey`
/// counts unless the path itself leads through [`PLAIN_KEY_MODULES`].
pub(super) fn names_user_key(path: &Path) -> bool {
  path.segments.last().is_some_and(|last| last.ident == "TimerKey")
    && !path.segments.iter().any(|segment| PLAIN_KEY_MODULES.iter().any(|module| segment.ident == module))
}

/// Whether a container named `container` whose first type argument carries
/// `traits` looks a key of the user up.
pub(super) fn keyed_by_user(container: &str, traits: &BTreeSet<String>) -> bool {
  KEYED_CONTAINERS.contains(&container) && KEY_TRAITS.iter().any(|name| traits.contains(*name))
}

/// The wrappers that a call goes through to the map they hold: locks, cells and
/// owners of one value. A list, a tuple or another map is not one.
const MAP_WRAPPERS: [&str; 7] = ["Option", "Box", "Mutex", "RwLock", "RefCell", "Cell", "LockCell"];

/// Whether a lookup on a container named `container` is one on the map that it
/// holds.
pub(super) fn forwards_to_its_map(container: &str) -> bool {
  MAP_WRAPPERS.contains(&container)
}

/// Whether `operand` is, after `&`, `*` and parentheses, a parameter or a field
/// whose declared type holds a generic bounded by `trait_name`, or a key of the
/// user.
pub(super) fn compares_user_value(operand: &Expr, trait_name: &str, cx: &FnContext<'_>, hidden: Hidden<'_>) -> bool {
  user_call::param_with(operand, trait_name, cx, hidden) || holds_any(operand, &[USER_KEY], cx, hidden)
}

/// The lookup of a key of the user that `call` makes: the key it is given is
/// declared as one, or the field that its receiver reads is declared as a map or
/// a set of them. Nothing outside `call` is looked at (#1982).
pub(super) fn lookup(call: &ExprMethodCall, cx: &FnContext<'_>, hidden: Hidden<'_>) -> Option<String> {
  let name = call.method.to_string();
  if !KEY_METHODS.contains(&name.as_str()) {
    return None;
  }
  let key = call.args.first()?;
  let given = name != "retain" && holds_any(converted(key), &KEY_TRAITS, cx, hidden);
  (given || map_field(&call.receiver).is_some_and(|field| cx.field_holds_bound(&field, KEYED_BY_USER) == Some(true)))
    .then(|| format!("`{name}`（利用者のキーの `Hash`・`Eq`・`Ord`・`Drop` の実装）"))
}

fn holds_any(operand: &Expr, traits: &[&str], cx: &FnContext<'_>, hidden: Hidden<'_>) -> bool {
  match user_call::strip_parens(operand) {
    | Expr::Reference(reference) => holds_any(&reference.expr, traits, cx, hidden),
    | Expr::Unary(unary) => holds_any(&unary.expr, traits, cx, hidden),
    | Expr::Path(path) => path
      .path
      .get_ident()
      .map(ToString::to_string)
      .is_some_and(|param| !hidden(&param) && traits.iter().any(|name| cx.param_has_bound(&param, name))),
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

/// The field that `receiver` reads, behind its lock and what wraps its map. A
/// local name stands for no field: where its value came from is not followed.
fn map_field(receiver: &Expr) -> Option<FieldUse> {
  let mut current = receiver;
  loop {
    current = match current {
      | Expr::Field(_) => return user_call::field_uses_on_the_way(current).into_iter().next(),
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
