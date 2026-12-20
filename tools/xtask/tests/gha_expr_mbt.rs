// SPDX-License-Identifier: Apache-2.0
//! Replays `specs/gha_expr.qnt` states against `gha_expr_domain` (real `evaluate` + `Atom` rules).
use std::collections::BTreeMap;

use gha_expr_domain::{
  eval_and, eval_bool, eval_eq, eval_ne, eval_not, eval_or, evaluate, truthy, truthy_value, Atom, Value,
};
use serde_json::Value as Json;

fn atom_of(name: &str) -> Atom {
  match name {
    | "null" => Atom::Null,
    | "false" => Atom::Bool(false),
    | "true" => Atom::Bool(true),
    | "zero" => Atom::Int(0),
    | "one" => Atom::Int(1),
    | "empty" => Atom::StrEmpty,
    | "str_zero" => Atom::StrZero,
    | "str_one" => Atom::StrOne,
    | "word_a" => Atom::StrWord(1),
    | "word_b" => Atom::StrWord(2),
    | other => panic!("unknown atom {other}"),
  }
}

fn atom_name(atom: Atom) -> &'static str {
  match atom {
    | Atom::Null => "null",
    | Atom::Bool(false) => "false",
    | Atom::Bool(true) => "true",
    | Atom::Int(0) => "zero",
    | Atom::Int(1) => "one",
    | Atom::StrEmpty => "empty",
    | Atom::StrZero => "str_zero",
    | Atom::StrOne => "str_one",
    | Atom::StrWord(1) => "word_a",
    | Atom::StrWord(2) => "word_b",
    | other => panic!("unexpected atom {other:?}"),
  }
}

fn literal_of(name: &str) -> &'static str {
  match name {
    | "null" => "null",
    | "false" => "false",
    | "true" => "true",
    | "zero" => "0",
    | "one" => "1",
    | "empty" => "''",
    | "str_zero" => "'0'",
    | "str_one" => "'1'",
    | "word_a" => "'alpha'",
    | "word_b" => "'beta'",
    | other => panic!("unknown literal {other}"),
  }
}

fn value_name(value: &Value) -> &'static str {
  match value {
    | Value::Null => "null",
    | Value::Bool(false) => "false",
    | Value::Bool(true) => "true",
    | Value::Number(n) if *n == 0.0 => "zero",
    | Value::Number(n) if *n == 1.0 => "one",
    | Value::Str(s) if s.is_empty() => "empty",
    | Value::Str(s) if s == "0" => "str_zero",
    | Value::Str(s) if s == "1" => "str_one",
    | Value::Str(s) if s == "alpha" => "word_a",
    | Value::Str(s) if s == "beta" => "word_b",
    | other => panic!("unexpected concrete value {other:?}"),
  }
}

#[derive(Clone, Copy)]
enum Mutant {
  None,
  DropNotOperator,
  FlipEqToNe,
  SwapAndOperands,
  SwapOrOperands,
}

fn replay(mutant: Mutant) -> Result<usize, (usize, &'static str, Vec<&'static str>, usize)> {
  let states: Vec<Json> = serde_json::from_str(include_str!("gha_expr.json")).unwrap();
  assert_eq!(states.len(), 22);
  let ctx = BTreeMap::new();
  let mut eval_calls = 0usize;

  for (step, expected) in states.iter().enumerate() {
    let op = expected["op"].as_str().unwrap();
    let left_s = expected["left"].as_str().unwrap();
    let right_s = expected["right"].as_str().unwrap();
    let left_lit = literal_of(left_s);
    let right_lit = literal_of(right_s);

    let expr = match (op, mutant) {
      | ("not", Mutant::DropNotOperator) => left_lit.to_string(),
      | ("not", _) => format!("!{left_lit}"),
      | ("and", Mutant::SwapAndOperands) => format!("true && {right_lit}"),
      | ("and", _) => format!("{left_lit} && {right_lit}"),
      | ("or", Mutant::SwapOrOperands) => format!("{right_lit} || {left_lit}"),
      | ("or", _) => format!("{left_lit} || {right_lit}"),
      | ("eq", Mutant::FlipEqToNe) => format!("{left_lit} != {right_lit}"),
      | ("eq", _) => format!("{left_lit} == {right_lit}"),
      | ("ne", _) => format!("{left_lit} != {right_lit}"),
      | (other, _) => panic!("unknown op {other}"),
    };

    // Always invoke the real concrete `evaluate` in both positive and negative replays.
    eval_calls += 1;
    let concrete = evaluate(&expr, &ctx).unwrap();
    let concrete_name = value_name(&concrete);
    let concrete_truthy = truthy_value(&concrete);

    if matches!(mutant, Mutant::None) {
      let left = atom_of(left_s);
      let right = atom_of(right_s);
      let actual_atom = match op {
        | "not" => eval_not(left),
        | "and" => eval_and(left, right),
        | "or" => eval_or(left, right),
        | "eq" => eval_eq(left, right),
        | "ne" => eval_ne(left, right),
        | other => panic!("unknown op {other}"),
      };
      assert_eq!(concrete_name, atom_name(actual_atom), "step {step} concrete vs atom mismatch");
      assert_eq!(concrete_truthy, truthy(actual_atom), "step {step} truthy mismatch");
    }

    let mut diverged = Vec::new();
    if concrete_name != expected["result"].as_str().unwrap() {
      diverged.push("result");
    }
    if concrete_truthy != expected["truthy"].as_bool().unwrap() {
      diverged.push("truthy");
    }
    if !diverged.is_empty() {
      let action = match op {
        | "not" => "not",
        | "and" => "and",
        | "or" => "or",
        | "eq" => "eq",
        | _ => "ne",
      };
      return Err((step, action, diverged, eval_calls));
    }
  }
  Ok(eval_calls)
}

fn check_positive_boundaries() {
  let ctx = BTreeMap::new();
  assert_eq!(evaluate("format('hi {0}', 'world')", &ctx).unwrap(), Value::Str("hi world".to_string()));
  assert_eq!(evaluate("contains('abc', 'B')", &ctx).unwrap(), Value::Bool(true));
  assert_eq!(evaluate("startsWith('Hello', 'he')", &ctx).unwrap(), Value::Bool(true));
  assert_eq!(
    evaluate("format('{0}', 9223372036854775808)", &ctx).unwrap(),
    Value::Str("9223372036854775808".to_string())
  );
  assert_eq!(evaluate("!2 == 1", &ctx).unwrap(), Value::Bool(false));
  assert_eq!(evaluate("!0 == 1", &ctx).unwrap(), Value::Bool(true));
  assert_eq!(evaluate("!(2 == 1)", &ctx).unwrap(), Value::Bool(true));
  // Short-circuited syntactically valid expressions that would fail if evaluated
  assert_eq!(evaluate("false && format('{0}')", &ctx).unwrap(), Value::Bool(false));
  assert_eq!(evaluate("true || format('{0}')", &ctx).unwrap(), Value::Bool(true));
  assert_eq!(evaluate("'a' < 'b'", &ctx).unwrap(), Value::Bool(true));
  assert_eq!(evaluate("'10' < '2'", &ctx).unwrap(), Value::Bool(true));
  assert_eq!(evaluate("10 < 2", &ctx).unwrap(), Value::Bool(false));

  let mut obj = BTreeMap::new();
  obj.insert("0".to_string(), Value::Str("zero".to_string()));
  obj.insert("true".to_string(), Value::Str("yes".to_string()));
  let mut arr_ctx = BTreeMap::new();
  arr_ctx.insert("arr".to_string(), Value::Array(vec![Value::Str("zero".to_string()), Value::Str("one".to_string())]));
  arr_ctx.insert("obj".to_string(), Value::Object(obj));
  assert_eq!(evaluate("obj['0']", &arr_ctx).unwrap(), Value::Str("zero".to_string()));
  assert_eq!(evaluate("obj['true']", &arr_ctx).unwrap(), Value::Str("yes".to_string()));
  assert_eq!(evaluate("obj.missing", &arr_ctx).unwrap(), Value::Null);
  assert_eq!(evaluate("!obj.missing", &arr_ctx).unwrap(), Value::Bool(true));
  assert_eq!(evaluate("arr[0]", &arr_ctx).unwrap(), Value::Str("zero".to_string()));
  assert_eq!(evaluate("arr[1]", &arr_ctx).unwrap(), Value::Str("one".to_string()));
  assert_eq!(evaluate("false && arr[1.5]", &arr_ctx).unwrap(), Value::Bool(false));
  assert_eq!(evaluate("true || arr[1.5]", &arr_ctx).unwrap(), Value::Bool(true));
}

fn check_negative_boundaries() {
  let ctx = BTreeMap::new();
  assert_eq!(evaluate("あ", &ctx).unwrap_err().message, "cannot read expression at \"あ\"");
  assert_eq!(evaluate("ああああああああ", &ctx).unwrap_err().message, "cannot read expression at \"ああああああああ\"");
  assert_eq!(evaluate("format()", &ctx).unwrap_err().message, "format() requires a template argument");
  assert_eq!(evaluate("format('{0}')", &ctx).unwrap_err().message, "undefined format placeholder {0}");
  assert_eq!(evaluate("format('{1}', 'only-zero')", &ctx).unwrap_err().message, "undefined format placeholder {1}");
  assert_eq!(evaluate("format('{bad}', 'a')", &ctx).unwrap_err().message, "invalid format placeholder {bad}");
  assert_eq!(evaluate("format('{0', 'a')", &ctx).unwrap_err().message, "unclosed format placeholder");
  assert_eq!(evaluate("contains('abc')", &ctx).unwrap_err().message, "contains() requires 2 arguments, found 1");
  assert_eq!(evaluate("startsWith('abc')", &ctx).unwrap_err().message, "startsWith() requires 2 arguments, found 1");
  // Parse-time rejection even inside short-circuited branches
  assert_eq!(evaluate("false && format()", &ctx).unwrap_err().message, "format() requires a template argument");
  assert_eq!(evaluate("true || unknown_fn()", &ctx).unwrap_err().message, "unsupported function \"unknown_fn\"");
  assert_eq!(evaluate("false && contains('a')", &ctx).unwrap_err().message, "contains() requires 2 arguments, found 1");
  assert_eq!(
    evaluate("true || startsWith('a')", &ctx).unwrap_err().message,
    "startsWith() requires 2 arguments, found 1"
  );
  // Parse-time rejection of numeric literal dot property access even in short-circuited branches
  for bad_dot in ["1.foo", "!1.foo", "false && 1.foo", "true || 1.foo"] {
    assert_eq!(evaluate(bad_dot, &ctx).unwrap_err().message, "property access on numeric literal is not allowed");
  }
  // Paired runtime-failure expressions evaluated when not short-circuited
  assert_eq!(evaluate("true && format('{0}')", &ctx).unwrap_err().message, "undefined format placeholder {0}");
  assert_eq!(evaluate("false || format('{0}')", &ctx).unwrap_err().message, "undefined format placeholder {0}");

  let mut obj = BTreeMap::new();
  obj.insert("0".to_string(), Value::Str("zero".to_string()));
  obj.insert("true".to_string(), Value::Str("yes".to_string()));
  let mut arr_ctx = BTreeMap::new();
  arr_ctx.insert("arr".to_string(), Value::Array(vec![Value::Str("zero".to_string()), Value::Str("one".to_string())]));
  arr_ctx.insert("obj".to_string(), Value::Object(obj));
  assert_eq!(evaluate("obj[0]", &arr_ctx).unwrap_err().message, "unsupported object index Number(0.0)");
  assert_eq!(evaluate("obj[true]", &arr_ctx).unwrap_err().message, "unsupported object index Bool(true)");
  assert_eq!(evaluate("arr[1.5]", &arr_ctx).unwrap_err().message, "unsupported array index 1.5");
  assert_eq!(evaluate("arr[0.5]", &arr_ctx).unwrap_err().message, "unsupported array index 0.5");
  assert_eq!(evaluate("true && arr[1.5]", &arr_ctx).unwrap_err().message, "unsupported array index 1.5");
  assert_eq!(evaluate("false || arr[1.5]", &arr_ctx).unwrap_err().message, "unsupported array index 1.5");
}

#[test]
fn gha_expr_replays() {
  assert_eq!(replay(Mutant::None), Ok(22));
  check_positive_boundaries();
}

#[test]
fn rejects_gha_expr_mutants() {
  assert_eq!(replay(Mutant::DropNotOperator), Err((0, "not", vec!["result", "truthy"], 1)));
  assert_eq!(replay(Mutant::FlipEqToNe), Err((6, "eq", vec!["result", "truthy"], 7)));
  assert_eq!(replay(Mutant::SwapAndOperands), Err((16, "and", vec!["result", "truthy"], 17)));
  assert_eq!(replay(Mutant::SwapOrOperands), Err((19, "or", vec!["result"], 20)));
  check_negative_boundaries();
}

#[test]
fn evaluates_badge_workflow_guards_and_concurrency() {
  let make_ctx = |ref_name: &str, event: &str, sha: &str| {
    let mut github = BTreeMap::new();
    github.insert("ref".to_string(), Value::Str(ref_name.to_string()));
    github.insert("event_name".to_string(), Value::Str(event.to_string()));
    github.insert("sha".to_string(), Value::Str(sha.to_string()));
    let mut ctx = BTreeMap::new();
    ctx.insert("github".to_string(), Value::Object(github));
    ctx
  };

  let line_count_if = "${{ github.ref == 'refs/heads/main' }}";
  assert!(eval_bool(line_count_if, &make_ctx("refs/heads/main", "push", "abc")).unwrap());
  assert!(!eval_bool(line_count_if, &make_ctx("refs/heads/feature", "push", "abc")).unwrap());
  assert!(!eval_bool(line_count_if, &make_ctx("refs/pull/1/merge", "pull_request", "abc")).unwrap());

  let cov_if =
    "${{ github.ref == 'refs/heads/main' && (github.event_name == 'schedule' || github.event_name == 'workflow_dispatch') }}";
  assert!(eval_bool(cov_if, &make_ctx("refs/heads/main", "schedule", "abc")).unwrap());
  assert!(eval_bool(cov_if, &make_ctx("refs/heads/main", "workflow_dispatch", "abc")).unwrap());
  assert!(!eval_bool(cov_if, &make_ctx("refs/heads/main", "push", "abc")).unwrap());
  assert!(!eval_bool(cov_if, &make_ctx("refs/heads/main", "pull_request", "abc")).unwrap());
  assert!(!eval_bool(cov_if, &make_ctx("refs/heads/feature", "workflow_dispatch", "abc")).unwrap());

  let group = "${{ github.event_name == 'push' && format('line-count-push-{0}', github.sha) || format('line-count-{0}', github.ref) }}";
  assert_eq!(
    evaluate(group, &make_ctx("refs/heads/main", "push", "deadbeef")).unwrap(),
    Value::Str("line-count-push-deadbeef".to_string())
  );
  assert_eq!(
    evaluate(group, &make_ctx("refs/heads/main", "schedule", "deadbeef")).unwrap(),
    Value::Str("line-count-refs/heads/main".to_string())
  );
}
