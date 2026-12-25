// SPDX-License-Identifier: Apache-2.0

//! Conformance tests for `with_fallback` and recursive object merging (#1011).

use fraktor_config_kernel::{value::ConfigValue, Config};

fn cfg(input: &str) -> Config {
  Config::parse_str(input).unwrap_or_else(|err| panic!("{input:?}: {err}"))
}

fn val(input: &str) -> ConfigValue {
  ConfigValue::parse_str(input).unwrap_or_else(|err| panic!("{input:?}: {err}"))
}

#[test]
fn merge_trivial() {
  let left = cfg("a = 1");
  let right = cfg("b = 2");
  assert_eq!(left.with_fallback(&right), cfg("a = 1, b = 2"));
}

#[test]
fn merge_empty() {
  let empty = Config::empty();
  let merged = empty.with_fallback(&Config::empty());
  assert_eq!(merged, Config::empty());
  assert!(merged.root().is_empty());
}

#[test]
fn merge_one() {
  let single = cfg("a = 1, b = { c = 2 }");
  let folded = [single.clone()].into_iter().reduce(|acc, next| acc.with_fallback(&next)).expect("one config");
  assert_eq!(folded, single);
}

#[test]
fn merge_override() {
  let winner = cfg("a = 1, b = 2");
  let fallback = cfg("a = 10, c = 3");
  let merged = winner.with_fallback(&fallback);
  assert_eq!(merged, cfg("a = 1, b = 2, c = 3"));
  assert_eq!(merged.get_int("a"), Ok(1));
  assert_eq!(merged.get_int("b"), Ok(2));
  assert_eq!(merged.get_int("c"), Ok(3));
}

#[test]
fn merge_n() {
  let a = cfg("a = 1");
  let b = cfg("b = 2");
  let c = cfg("c = 3");
  let d = cfg("d = 4");
  let expected = cfg("a = 1, b = 2, c = 3, d = 4");
  let left_grouped = a.with_fallback(&b).with_fallback(&c).with_fallback(&d);
  let right_grouped = a.with_fallback(&b.with_fallback(&c.with_fallback(&d)));
  assert_eq!(left_grouped, expected);
  assert_eq!(right_grouped, expected);
}

#[test]
fn merge_override_n() {
  let a = cfg("k = 1, only_a = true");
  let b = cfg("k = 2, shared = 20, only_b = true");
  let c = cfg("k = 3, shared = 30, only_c = true");
  let expected = cfg("k = 1, shared = 20, only_a = true, only_b = true, only_c = true");
  assert_eq!(a.with_fallback(&b).with_fallback(&c), expected);
  assert_eq!(a.with_fallback(&b.with_fallback(&c)), expected);
}

#[test]
fn merge_nested() {
  let a = cfg("db { host = primary, pool { max = 16 } }");
  let b = cfg("db { host = replica, port = 5432, pool { min = 2, max = 8 } }");
  let expected = cfg("db { host = primary, port = 5432, pool { min = 2, max = 16 } }");
  assert_eq!(a.with_fallback(&b), expected);
}

#[test]
fn merge_with_empty() {
  let a = cfg("x = 1, y { z = true }");
  let empty = Config::empty();
  assert_eq!(a.with_fallback(&empty), a);
  assert_eq!(empty.with_fallback(&a), a);
  let c = cfg("y { w = 2 }");
  assert_eq!(a.with_fallback(&empty).with_fallback(&c), a.with_fallback(&c));
}

#[test]
fn merge_override_object_and_primitive() {
  let obj = cfg("a { x = 1 }");
  let prim = cfg("a = 42");
  let null_cfg = cfg("a = null");
  assert_eq!(obj.with_fallback(&prim), obj);
  assert_eq!(prim.with_fallback(&obj), prim);
  assert_eq!(null_cfg.with_fallback(&obj), null_cfg);
  assert_eq!(obj.with_fallback(&null_cfg), obj);
}

#[test]
fn merge_object_then_primitive_then_object() {
  let first = cfg("a { x = 1 }");
  let middle = cfg("a = 42");
  let last = cfg("a { y = 2 }");
  let left_grouped = first.with_fallback(&middle).with_fallback(&last);
  let right_grouped = first.with_fallback(&middle.with_fallback(&last));
  assert_eq!(left_grouped, first);
  assert_eq!(right_grouped, first);

  let parsed_replaced = cfg("a = 42\na { x = 1 }");
  assert_eq!(parsed_replaced.with_fallback(&last), first);
}

#[test]
fn merge_primitive_then_object_then_primitive() {
  let first = cfg("a = 1");
  let middle = cfg("a { x = 2 }");
  let last = cfg("a = 3");
  assert_eq!(first.with_fallback(&middle).with_fallback(&last), first);
  assert_eq!(first.with_fallback(&middle.with_fallback(&last)), first);
}

#[test]
fn ignored_merges_do_nothing() {
  let int_val = val("[7]");
  let ConfigValue::List(items, _) = int_val else {
    panic!("expected list");
  };
  let seven = &items[0];
  let obj_val = val("{ x = 1 }");
  let other_obj = val("{ y = 2 }");
  assert_eq!(seven.with_fallback(&obj_val), *seven);
  assert_eq!(seven.with_fallback(seven), *seven);
  assert_eq!(obj_val.with_fallback(seven), obj_val);
  assert_eq!(obj_val.with_fallback(seven).with_fallback(&other_obj), obj_val);
}

#[test]
fn no_merge_across_array() {
  let winner = cfg("items = [{ a = 1 }, { b = 2 }]");
  let fallback = cfg("items = [{ c = 3 }, { d = 4 }]");
  assert_eq!(winner.with_fallback(&fallback), winner);
}

#[test]
fn no_merge_lists() {
  let winner = cfg("xs = [1, 2]");
  let fallback = cfg("xs = [3, 4, 5]");
  assert_eq!(winner.with_fallback(&fallback), winner);
  assert_eq!(winner.with_fallback(&fallback).get_int_list("xs"), Ok(vec![1, 2]));
}

#[test]
fn lists_with_fallback() {
  let list_a = val("[1, 2]");
  let list_b = val("[3, 4]");
  let obj = val("{ 0 = 9 }");
  assert_eq!(list_a.with_fallback(&list_b), list_a);
  assert_eq!(list_a.with_fallback(&obj), list_a);
  assert_eq!(obj.with_fallback(&list_a), obj);
  assert_eq!(obj.with_fallback(&list_a).with_fallback(&val("{ 1 = 8 }")), obj);
}

#[test]
fn multi_layer_merge_scenario() {
  let app = cfg(
    "service { name = api, ports = [8080], tls { enabled = true } }\n\
     feature.beta = null\n\
     override_obj = 99",
  );
  let env = cfg(
    "service { ports = [80, 443], timeout = 30, tls { cert = env.pem } }\n\
     feature { beta { rollout = 50 }, stable = true }\n\
     override_obj { a = 1 }",
  );
  let reference = cfg(
    "service { name = default, timeout = 10, retries = 3, tls { enabled = false, cert = default.pem, ca = ca.pem } }\n\
     feature { beta { rollout = 10 }, legacy = false }\n\
     override_obj { b = 2 }",
  );
  let left = app.with_fallback(&env).with_fallback(&reference);
  let right = app.with_fallback(&env.with_fallback(&reference));
  assert_eq!(left, right);
  assert_eq!(left.get_string("service.name"), Ok("api".into()));
  assert_eq!(left.get_int_list("service.ports"), Ok(vec![8080]));
  assert_eq!(left.get_int("service.timeout"), Ok(30));
  assert_eq!(left.get_int("service.retries"), Ok(3));
  assert_eq!(left.get_bool("service.tls.enabled"), Ok(true));
  assert_eq!(left.get_string("service.tls.cert"), Ok("env.pem".into()));
  assert_eq!(left.get_string("service.tls.ca"), Ok("ca.pem".into()));
  assert_eq!(left.get_is_null("feature.beta"), Ok(true));
  assert_eq!(left.get_bool("feature.stable"), Ok(true));
  assert_eq!(left.get_bool("feature.legacy"), Ok(false));
  assert_eq!(left.get_int("override_obj"), Ok(99));
}

#[test]
fn any_three_configs_merge_associatively() {
  let samples = [
    cfg(""),
    cfg("k = 1"),
    cfg("k = null"),
    cfg("k = [1, 2]"),
    cfg("k { a = 1 }"),
    cfg("k { b = 2, nested { p = 1 } }"),
    cfg("k = 0\nk { c = 3 }"),
  ];
  let tail = cfg("k { z = 9, nested { q = 2 } }");
  for a in &samples {
    for b in &samples {
      for c in &samples {
        let left = a.with_fallback(b).with_fallback(c);
        let right = a.with_fallback(&b.with_fallback(c));
        assert_eq!(left, right, "direct: ({a}, {b}, {c})");
        assert_eq!(left.with_fallback(&tail), right.with_fallback(&tail), "with tail: ({a}, {b}, {c})");
      }
    }
  }
}
