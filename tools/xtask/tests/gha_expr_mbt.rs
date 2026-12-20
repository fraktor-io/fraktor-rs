// SPDX-License-Identifier: Apache-2.0
//! Replays `specs/gha_expr.qnt` states against `gha_expr_domain` (real `evaluate` + `Atom` +
//! composite ref rules).
use std::collections::BTreeMap;

use gha_expr_domain::{
  eval_and, eval_bool, eval_eq, eval_ne, eval_not, eval_or, evaluate, truthy, truthy_value, Atom, Value,
};
use serde_json::Value as Json;

const ATOMS: &[(&str, Atom, &str)] = &[
  ("null", Atom::Null, "null"),
  ("false", Atom::Bool(false), "false"),
  ("true", Atom::Bool(true), "true"),
  ("zero", Atom::Int(0), "0"),
  ("one", Atom::Int(1), "1"),
  ("empty", Atom::StrEmpty, "''"),
  ("str_zero", Atom::StrZero, "'0'"),
  ("str_one", Atom::StrOne, "'1'"),
  ("word_a", Atom::StrWord(1), "'alpha'"),
  ("word_b", Atom::StrWord(2), "'beta'"),
];

fn atom_of(name: &str) -> Option<Atom> {
  ATOMS.iter().find(|(n, _, _)| *n == name).map(|(_, a, _)| *a)
}

fn atom_name(atom: Atom) -> &'static str {
  ATOMS.iter().find(|(_, a, _)| *a == atom).map(|(n, _, _)| *n).unwrap_or_else(|| panic!("unexpected atom {atom:?}"))
}

fn expr_of(name: &str, mutant: Mutant) -> &'static str {
  if let Some((_, _, lit)) = ATOMS.iter().find(|(n, _, _)| *n == name) {
    return lit;
  }
  match (name, mutant) {
    | ("obj_a", _) => "github",
    | ("obj_a_alias", Mutant::SplitCompositeRef) => "github_clone",
    | ("obj_a_alias", _) => "GITHUB",
    | ("obj_b", Mutant::ConflateCompositeRef) => "GITHUB",
    | ("obj_b", _) => "github_clone",
    | ("arr_a", _) => "empty1",
    | ("arr_b", _) => "empty2",
    | (other, _) => panic!("unknown expr {other}"),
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
  SplitCompositeRef,
  ConflateCompositeRef,
}

#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  step:       usize,
  action:     &'static str,
  expected:   (&'static str, bool),
  actual:     (&'static str, bool),
  eval_calls: usize,
}

fn boundary_ctx() -> BTreeMap<String, Value> {
  let child = BTreeMap::from([("k".into(), Value::Str("v".into()))]);
  let obj = BTreeMap::from([
    ("0".into(), Value::Str("zero".into())),
    ("true".into(), Value::Str("yes".into())),
    ("Ä".into(), Value::Str("umlaut".into())),
    ("ref".into(), Value::Str("refs/heads/main".into())),
    ("child".into(), Value::Object(child.clone())),
  ]);
  BTreeMap::from([
    ("github".into(), Value::Object(obj.clone())),
    ("github_clone".into(), Value::Object(obj.clone())),
    ("obj".into(), Value::Object(obj)),
    ("arr".into(), Value::Array(vec![Value::Object(child.clone()), Value::Object(child)])),
    ("empty1".into(), Value::Array(vec![])),
    ("empty2".into(), Value::Array(vec![])),
    ("nan_val".into(), Value::Number(f64::NAN)),
  ])
}

fn replay(mutant: Mutant) -> Result<usize, Divergence> {
  let states: Vec<Json> = serde_json::from_str(include_str!("gha_expr.json")).unwrap();
  assert_eq!(states.len(), 30);
  let ctx = boundary_ctx();
  let mut eval_calls = 0usize;

  for (step, expected) in states.iter().enumerate() {
    let op = expected["op"].as_str().unwrap();
    let left_s = expected["left"].as_str().unwrap();
    let right_s = expected["right"].as_str().unwrap();
    let left_lit = expr_of(left_s, mutant);
    let right_lit = expr_of(right_s, mutant);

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

    eval_calls += 1;
    let concrete = evaluate(&expr, &ctx).unwrap();
    let concrete_name = value_name(&concrete);
    let concrete_truthy = truthy_value(&concrete);

    if matches!(mutant, Mutant::None) {
      if let (Some(left), Some(right)) = (atom_of(left_s), atom_of(right_s)) {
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
    }

    let expected_result = expected["result"].as_str().unwrap();
    let expected_truthy = expected["truthy"].as_bool().unwrap();
    if concrete_name != expected_result || concrete_truthy != expected_truthy {
      let action = ["not", "and", "or", "eq", "ne"].into_iter().find(|a| *a == op).unwrap_or("ne");
      let exp_name = ATOMS.iter().find(|(n, _, _)| *n == expected_result).map(|(n, _, _)| *n).unwrap_or("unknown");
      return Err(Divergence {
        step,
        action,
        expected: (exp_name, expected_truthy),
        actual: (concrete_name, concrete_truthy),
        eval_calls,
      });
    }
  }
  Ok(eval_calls)
}

fn check_positive_boundaries() {
  let ctx = boundary_ctx();
  let chk_b = |want: bool, exprs: &[&str]| {
    for e in exprs {
      assert_eq!(evaluate(e, &ctx).unwrap(), Value::Bool(want), "{e}");
    }
  };
  chk_b(true, &["!0 == 1", "!(2 == 1)", "'a' < 'b'", "'10' < '2'", "!obj.missing", "1 < 2 == true", "true == 1 < 2"]);
  chk_b(true, &["1 == 1 == true", "1 < 2 < 3", "'Ä' == 'ä'", "'-1.5e2' == -150", "(github) == github"]);
  chk_b(true, &[
    "github.child == github['CHILD']",
    "(true && arr[0]) == arr[0]",
    "(false || github) == (true && GITHUB)",
  ]);
  chk_b(true, &[
    "empty1 == empty1",
    "empty1 != empty2",
    "arr['0'] == arr[0]",
    "arr[1.5] == arr[1]",
    "arr[0.5] == arr[0]",
  ]);
  chk_b(false, &["!2 == 1", "10 < 2", "'Ä' < 'ä'", "'+1' == 1", "'.5' == 0.5", "'1.' == 1"]);
  chk_b(false, &["'Infinity' > 0", "'01' == 1", "!nan_val", "arr[0] == arr[1]", "empty1 == empty2"]);
  chk_b(false, &["github == empty1", "empty1 == ''"]);
  let chk_n = |pairs: &[(&str, f64)]| {
    for (e, n) in pairs {
      assert_eq!(evaluate(e, &ctx).unwrap(), Value::Number(*n), "{e}");
    }
  };
  chk_n(&[("-1", -1.0), ("-9.2", -9.2), ("1e2", 100.0), ("1E+2", 100.0)]);
  chk_n(&[("-2.99e-2", -0.0299), ("0xff", 255.0), ("0o17", 15.0)]);
  let chk_s = |pairs: &[(&str, &str)]| {
    for (e, s) in pairs {
      assert_eq!(evaluate(e, &ctx).unwrap(), Value::Str((*s).into()), "{e}");
    }
  };
  chk_s(&[
    ("obj['0']", "zero"),
    ("obj[0]", "zero"),
    ("obj['true']", "yes"),
    ("obj[true]", "yes"),
    ("obj['ä']", "umlaut"),
  ]);
  chk_s(&[
    ("nan_val && 'yes'", "yes"),
    ("OBJ.ref", "refs/heads/main"),
    ("obj.REF", "refs/heads/main"),
    ("OBJ['REF']", "refs/heads/main"),
  ]);
  for e in ["obj.missing", "(1).foo", "arr[-1]", "arr['bad']", "obj[empty1]"] {
    assert_eq!(evaluate(e, &ctx).unwrap(), Value::Null, "{e}");
  }
  assert!(eval_bool("nan_val", &ctx).unwrap());
  assert!(matches!(evaluate("nan_val || 'fallback'", &ctx).unwrap(), Value::Number(n) if n.is_nan()));
}

fn check_negative_boundaries() {
  let ctx = boundary_ctx();
  let chk_e = |err: &str, exprs: &[&str]| {
    for e in exprs {
      assert_eq!(evaluate(e, &ctx).unwrap_err().message, err, "{e}");
    }
  };
  chk_e("property access on literal is not allowed", &[
    "1.foo",
    "!1.foo",
    "false && 1.foo",
    "true || 1.foo",
    "'x'.foo",
    "true.foo",
    "null.foo",
  ]);
  chk_e("invalid exponent in number literal", &["1e", "1e+"]);
  chk_e("unsupported function \"format\"", &["format('a')", "false && format('a')"]);
  for bad in ["0Xff", "0O17", "0xg", "0o8", "-0xff"] {
    assert_eq!(evaluate(bad, &ctx).unwrap_err().message, format!("invalid number literal at {bad:?}"), "{bad}");
  }
  for (e, err) in [
    ("あ", "cannot read expression at \"あ\""),
    ("ああああああああ", "cannot read expression at \"ああああああああ\""),
    ("true || unknown_fn()", "unsupported function \"unknown_fn\""),
    ("true || contains('a', 'b')", "unsupported function \"contains\""),
    ("false && startsWith('a', 'b')", "unsupported function \"startsWith\""),
  ] {
    assert_eq!(evaluate(e, &ctx).unwrap_err().message, err, "{e}");
  }
}

#[test]
fn gha_expr_replays() {
  assert_eq!(replay(Mutant::None), Ok(30));
  check_positive_boundaries();
}

#[test]
fn rejects_gha_expr_mutants() {
  assert_eq!(
    replay(Mutant::DropNotOperator),
    Err(Divergence {
      step:       0,
      action:     "not",
      expected:   ("true", true),
      actual:     ("null", false),
      eval_calls: 1,
    })
  );
  assert_eq!(
    replay(Mutant::FlipEqToNe),
    Err(Divergence {
      step:       6,
      action:     "eq",
      expected:   ("true", true),
      actual:     ("false", false),
      eval_calls: 7,
    })
  );
  assert_eq!(
    replay(Mutant::SwapAndOperands),
    Err(Divergence {
      step:       16,
      action:     "and",
      expected:   ("false", false),
      actual:     ("word_a", true),
      eval_calls: 17,
    })
  );
  assert_eq!(
    replay(Mutant::SwapOrOperands),
    Err(Divergence {
      step:       19,
      action:     "or",
      expected:   ("word_a", true),
      actual:     ("word_b", true),
      eval_calls: 20,
    })
  );
  assert_eq!(
    replay(Mutant::SplitCompositeRef),
    Err(Divergence {
      step:       23,
      action:     "eq",
      expected:   ("true", true),
      actual:     ("false", false),
      eval_calls: 24,
    })
  );
  assert_eq!(
    replay(Mutant::ConflateCompositeRef),
    Err(Divergence {
      step:       25,
      action:     "eq",
      expected:   ("false", false),
      actual:     ("true", true),
      eval_calls: 26,
    })
  );
  check_negative_boundaries();
}

#[test]
fn evaluates_badge_workflow_guards() {
  let ctx = |ref_name: &str, event: &str| {
    let g =
      BTreeMap::from([("ref".into(), Value::Str(ref_name.into())), ("event_name".into(), Value::Str(event.into()))]);
    BTreeMap::from([("github".into(), Value::Object(g))])
  };
  let lc = "${{ github.ref == 'refs/heads/main' }}";
  assert!(eval_bool(lc, &ctx("refs/heads/main", "push")).unwrap());
  assert!(!eval_bool(lc, &ctx("refs/heads/feature", "push")).unwrap());
  let cov = "${{ github.ref == 'refs/heads/main' && (github.event_name == 'schedule' || github.event_name == 'workflow_dispatch') }}";
  for (r, ev, want) in [
    ("refs/heads/main", "schedule", true),
    ("refs/heads/main", "workflow_dispatch", true),
    ("refs/heads/main", "push", false),
    ("refs/heads/feature", "workflow_dispatch", false),
  ] {
    assert_eq!(eval_bool(cov, &ctx(r, ev)).unwrap(), want);
  }
}
