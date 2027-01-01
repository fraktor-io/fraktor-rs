use syn::{Expr, ExprCall, ExprMethodCall};

use super::user_call;

/// The calls that hand a log entry or an event to subscribers and reporters of
/// the user.
const PUBLICATIONS: [&str; 3] = ["publish", "report_failure", "report_dispatch_failure"];

/// The publication that `call` makes as a method.
pub(super) fn method(call: &ExprMethodCall) -> Option<String> {
  named(&call.method.to_string())
}

/// The publication that `call` makes through a path
/// (`EventStream::publish(&stream, event)`).
pub(super) fn call(call: &ExprCall) -> Option<String> {
  let Expr::Path(path) = user_call::strip_parens(&call.func) else {
    return None;
  };
  named(&path.path.segments.last()?.ident.to_string())
}

fn named(name: &str) -> Option<String> {
  PUBLICATIONS.contains(&name).then(|| format!("`{name}`（利用者の購読者・報告先へ届く）"))
}
