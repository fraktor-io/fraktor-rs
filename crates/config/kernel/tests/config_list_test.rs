// SPDX-License-Identifier: Apache-2.0

//! Conformance tests for list getters and numerically indexed objects (#1009).

use std::fmt::Debug;

use fraktor_config_kernel::{value::ConfigValue, Config, ConfigError};

fn config(input: &str) -> Config {
  Config::parse_str(input).unwrap_or_else(|err| panic!("{input:?}: {err}"))
}

fn ints(input: &str) -> Result<Vec<i32>, ConfigError> {
  config(input).get_int_list("k")
}

fn wrong_type(expected: &'static str, actual: &'static str) -> ConfigError {
  ConfigError::WrongType { path: "k".into(), expected, actual }
}

#[test]
fn list_getters_convert_each_element() {
  let cfg = config("k = [1, \"2\", 3.0]\nb = [yes, false, \"off\"]\no = [{ p = 1 }, { p = 2 }]\nempty = []");
  assert_eq!(cfg.get_int_list("k"), Ok(vec![1, 2, 3]));
  assert_eq!(cfg.get_long_list("k"), Ok(vec![1, 2, 3]));
  assert_eq!(cfg.get_double_list("k"), Ok(vec![1.0, 2.0, 3.0]));
  assert_eq!(cfg.get_string_list("k").map(|items| items[..2].to_vec()), Ok(vec!["1".into(), "2".into()]));
  assert_eq!(cfg.get_bool_list("b"), Ok(vec![true, false, false]));
  let objects = cfg.get_object_list("o").expect("objects");
  assert_eq!(objects.iter().map(ToString::to_string).collect::<Vec<_>>(), [r#"{"p":1}"#, r#"{"p":2}"#]);
  assert_eq!(cfg.get_list("k").map(|items| items.len()), Ok(3));
  assert_eq!((cfg.get_list("empty"), cfg.get_int_list("empty")), (Ok(vec![]), Ok(vec![])));
}

#[test]
fn list_getters_report_missing_null_and_wrong_types() {
  assert_eq!(config("a = 1").get_list("k"), Err(ConfigError::Missing { path: "k".into() }));
  assert_eq!(ints("k = null"), Err(ConfigError::Null { path: "k".into() }));
  assert_eq!(ints("k = word"), Err(wrong_type("list", "string")));
  assert_eq!(ints("k = [1, true]"), Err(wrong_type("number", "boolean")));
  assert_eq!(ints("k = [1, null]"), Err(wrong_type("number", "null")));
  assert_eq!(config("k = [1]").get_bool_list("k"), Err(wrong_type("boolean", "number")));
  assert_eq!(config("k = [1]").get_object_list("k"), Err(wrong_type("object", "number")));
}

#[test]
fn indexed_objects_read_as_lists_in_numeric_order() {
  assert_eq!(ints("k { 10 = 3, 9 = 2, 0 = 1 }"), Ok(vec![1, 2, 3]));
  assert_eq!(ints("k.2 = 20\nk.0 = 10"), Ok(vec![10, 20]));
  assert_eq!(ints("k { 5 = 1, name = 7, \"-1\" = 8, \"1.5\" = 9 }"), Ok(vec![1]));
  assert_eq!(ints("k = [7, 8]\nk = { 0 = 1 }"), Ok(vec![1]));
}

#[test]
fn objects_without_an_index_key_are_not_lists() {
  assert_eq!(ints("k {}"), Err(wrong_type("list", "object")));
  assert_eq!(ints("k { name = 1 }"), Err(wrong_type("list", "object")));
}

#[test]
fn indexed_objects_stay_objects_until_a_list_is_requested() {
  let cfg = config("k { 0 = a, 1 = b }");
  assert_eq!(cfg.to_string(), r#"{"k":{"0":"a","1":"b"}}"#);
  assert_eq!(cfg.get_string("k.1"), Ok("b".into()));
  assert_eq!(cfg.get_object("k").map(|object| object.len()), Ok(2));
}

#[test]
fn indexed_objects_append_next_to_a_list() {
  assert_eq!(ints("k = [1] { 1 = 3, 0 = 2, x = 9 }"), Ok(vec![1, 2, 3]));
  assert_eq!(ints("k = { 1 = 2, 0 = 1 } [3]"), Ok(vec![1, 2, 3]));
  assert_eq!(ints("k = { 1 = 2 } { 0 = 1 } [3] { 0 = 4 }"), Ok(vec![1, 2, 3, 4]));
  assert_eq!(Config::parse_str("k = [1] { x = 2 }"), Err(wrong_type("list", "object")));
  assert_eq!(Config::parse_str("k = {} [1]"), Err(wrong_type("object", "list")));
}

#[test]
fn object_and_list_values_expose_their_elements() {
  let object = config("c = 3\na = 1\nb = 2").root().clone();
  assert_eq!((object.len(), object.is_empty()), (3, false));
  assert_eq!(object.entries().keys().collect::<Vec<_>>(), ["a", "b", "c"]);
  assert_eq!(object.get("b"), Some(&ConfigValue::parse_str("[2]").map(first).expect("two")));
  assert_eq!(object.get("z"), None);
  let ConfigValue::List(items, _) = ConfigValue::parse_str("[x, y, x]").expect("list") else {
    panic!("expected a list");
  };
  assert_eq!((items.len(), items[0] == items[2], items[0] == items[1]), (3, true, false));
}

fn first(list: ConfigValue) -> ConfigValue {
  match list {
    | ConfigValue::List(items, _) => items.into_iter().next().expect("element"),
    | other => panic!("expected a list, got {other}"),
  }
}

#[test]
fn equivalent_spellings_produce_equal_trees() {
  let groups: [&[&str]; 4] = [
    &[
      r#"{"shop":{"open":true,"tags":["x","y z"],"rate":1.5},"n":[1,2]}"#,
      "shop { open : true, tags : [x, y z], rate : 1.5 }, n : [1, 2]",
      "# comment\nshop.open = true\nshop.tags = [ x\n y z ]\nshop.rate = 1.5 // rate\nn = [1] [2]",
      "shop { open = true } { tags = [x] [\"y z\"] }\nshop { rate = 1.5 }\nn = [\n1\n2\n]",
    ],
    &[r#"{"a":{"b":{"c":1,"d":2}}}"#, "a.b.c = 1\na.b.d = 2", "a { b.c = 1 }\na.b { d = 2 }"],
    &[r#"{"k":"p q"}"#, "k = p q", r#"k = p" q""#, "k = \"\"\"p q\"\"\""],
    &[r#"{"k":[1,2,3]}"#, "k = [1] { 0 = 2, 1 = 3 }", "k = [1, 2] [3]"],
  ];
  for group in groups {
    for spelling in &group[1..] {
      assert_eq!(config(spelling), config(group[0]), "{spelling:?}");
    }
  }
}

#[test]
fn any_index_keys_read_back_in_numeric_order() {
  let keys = [0_i32, 2, 9, 10, 11, 100];
  for mask in 0..1_u32 << keys.len() {
    let chosen: Vec<i32> = keys.iter().enumerate().filter(|(n, _)| mask >> n & 1 == 1).map(|(_, key)| *key).collect();
    let fields: String = chosen.iter().rev().map(|key| format!("{key} = {key}, ")).collect();
    let expected = if chosen.is_empty() { Err(wrong_type("list", "object")) } else { Ok(chosen) };
    assert_eq!(ints(&format!("k {{ {fields} }}")), expected, "{fields:?}");
    assert_eq!(ints(&format!("k {{ {fields} name = 1, \"-3\" = 1 }}")), expected, "{fields:?} with other keys");
  }
}

type Getter<T> = fn(&Config, &str) -> Result<T, ConfigError>;

fn assert_list_agrees<T: PartialEq + Debug>(first: &str, second: &str, list: Getter<Vec<T>>, single: Getter<T>) {
  let read = |value: &str| single(&config(&format!("k = {value}")), "k");
  let expected = read(first).and_then(|one| read(second).map(|two| vec![one, two]));
  assert_eq!(list(&config(&format!("k = [{first}, {second}]")), "k"), expected, "[{first}, {second}]");
}

#[test]
fn any_list_getter_agrees_with_its_single_value_getter() {
  let values = ["1", "\"2\"", "2.5", "3000000000", "true", "yes", "word", "[1]", "{ p = 1 }"];
  for first in values {
    for second in values {
      assert_list_agrees(first, second, Config::get_string_list, Config::get_string);
      assert_list_agrees(first, second, Config::get_bool_list, Config::get_bool);
      assert_list_agrees(first, second, Config::get_int_list, Config::get_int);
      assert_list_agrees(first, second, Config::get_long_list, Config::get_long);
      assert_list_agrees(first, second, Config::get_double_list, Config::get_double);
      assert_list_agrees(first, second, Config::get_object_list, Config::get_object);
    }
  }
}
