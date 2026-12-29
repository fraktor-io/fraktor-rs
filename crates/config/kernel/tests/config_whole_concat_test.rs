// SPDX-License-Identifier: Apache-2.0

//! A reference back to an object that is being resolved, met through a concatenation (#3668). Every value was read from
//! the published `com.typesafe:config:1.4.9` jar as a black box.

use fraktor_config_kernel::{render::RenderOptions, resolve::ResolveOptions, Config, ConfigError};

/// The document with `late` as a fallback, resolved in one pass, in two, and from the text of the first pass.
fn in_every_mode(document: &str, late: &str) -> [(&'static str, Result<String, ConfigError>); 3] {
  let parsed = |text: &str| Config::parse_str(text).unwrap_or_else(|error| panic!("{text}: {error}"));
  let late = parsed(late);
  let finish = |config: Config| config.with_fallback(&late).resolve().map(|config| config.to_string());
  let first = parsed(document).resolve_with(ResolveOptions::default().with_allow_unresolved(true));
  let text = first.clone().map(|config| parsed(&config.render(RenderOptions::concise().with_json(false))));
  [("one pass", finish(parsed(document))), ("two passes", first.and_then(finish)), ("text", text.and_then(finish))]
}

fn has_in_every_mode(document: &str, late: &str, expected: &str) {
  for (mode, value) in in_every_mode(document, late) {
    let value = value.unwrap_or_else(|error| panic!("{mode} of {document}: {error}"));
    assert_eq!(value, expected, "{mode} of {document}");
  }
}

/// `b` is read while a field of `a` is being resolved, so `${?a}` in `b` closes a cycle and is missing.
#[test]
fn an_optional_reference_to_an_object_being_resolved_is_missing() {
  for (document, expected) in [
    ("a = 4, a.x = ${?b.x}, b = {y = 1} ${?a}", r#"{"a":{},"b":{"y":1}}"#),
    ("a = 4, a.x = ${?b.y}, b = {y = 1} ${?a}", r#"{"a":{"x":1},"b":{"y":1}}"#),
    ("a = 4, a = {x = 1, z = ${?b.x}}, b = {y = 1} ${?a}", r#"{"a":{"x":1},"b":{"y":1}}"#),
    ("a = {x = 1, z = ${?b.x}}, b = {x = 7} ${?a}", r#"{"a":{"x":1,"z":7},"b":{"x":7}}"#),
    ("a = {x = 1, z = {w = ${?b.x}}}, b = {y = 1} ${?a}", r#"{"a":{"x":1,"z":{}},"b":{"y":1}}"#),
    ("a.p = {x = 1, z = ${?b.p.x}}, b = {y = 1} ${?a}", r#"{"a":{"p":{"x":1}},"b":{"y":1}}"#),
    (
      "o = {a = {x = 1, z = ${?o.b.x}}, b = {y = 1} ${?o.a}}, c = ${o}",
      r#"{"c":{"a":{"x":1},"b":{"y":1}},"o":{"a":{"x":1},"b":{"y":1}}}"#,
    ),
    (
      "a = {x = 1, z = ${?b.x}}, b.p = 1, b = {y = 1} ${?c}, c = {q = 2} ${?a}",
      r#"{"a":{"x":1},"b":{"p":1,"q":2,"y":1},"c":{"q":2}}"#,
    ),
  ] {
    has_in_every_mode(document, "", expected);
  }
}

/// With `0 = ${?b}` in front, `b` is read first. `a` is resolved for it then, and what leads back to `b` is missing.
#[test]
fn the_field_that_is_read_first_has_the_value_of_the_other() {
  for (document, expected) in [
    ("0 = ${?b}, a = 4, a.x = ${?b.x}, b = {y = 1} ${?a}", r#"{"0":{},"a":{},"b":{}}"#),
    ("0 = ${?b}, a = 4, a.x = ${?b.y}, b = {y = 1} ${?a}", r#"{"0":{},"a":{},"b":{}}"#),
    ("0 = ${?b}, a = 4, a = {x = 1, z = ${?b.x}}, b = {y = 1} ${?a}", r#"{"0":{"x":1},"a":{"x":1},"b":{"x":1}}"#),
    ("b = {y = 1} ${c}, c = {z = ${?b.y}}", r#"{"b":{"y":1},"c":{}}"#),
  ] {
    has_in_every_mode(document, "", expected);
  }
}

/// A required reference fails there, and an optional one further out does not turn the failure into a missing value.
#[test]
fn a_required_reference_to_an_object_being_resolved_fails() {
  for document in [
    "a.x = ${b.y}, b = {y = 1} ${a}",
    "a = 4, a.x = ${b.y}, b = {y = 1} ${a}",
    "a.x = ${?b.y}, b = {y = 1} ${a}",
    "0 = ${b}, a.x = ${b.y}, b = {y = 1} ${a}",
    "a = {x = 1, z = ${?b.x}}, b = {y = 1} ${?c}, c = {q = 1} ${a}",
  ] {
    for (mode, value) in in_every_mode(document, "") {
      assert!(value.is_err(), "{mode} of {document}: {value:?}");
    }
  }
}

/// Without a concatenation on the way, a path reads through the references and merges to the one entry that it names.
#[test]
fn a_path_without_a_concatenation_reads_one_entry() {
  for (document, expected) in [
    ("a = {x = 1, z = ${?b.x}}, b = ${?a}", r#"{"a":{"x":1,"z":1},"b":{"x":1,"z":1}}"#),
    ("a = {x = 1, z = ${?b.x}}, b = {y = 1}, b = ${?a}", r#"{"a":{"x":1,"z":1},"b":{"x":1,"y":1,"z":1}}"#),
    (
      "a = {x = 1, z = ${?b.x}, q = {x = 5}}, b = {y = 1} ${?a.q}",
      r#"{"a":{"q":{"x":5},"x":1,"z":5},"b":{"x":5,"y":1}}"#,
    ),
    (
      "a = {x = 1, z = ${?b.x}}, b = {y = 1} {w = ${?a}, x = 3}",
      r#"{"a":{"x":1,"z":3},"b":{"w":{"x":1,"z":3},"x":3,"y":1}}"#,
    ),
  ] {
    has_in_every_mode(document, "", expected);
  }
}

/// The entry with `${late}` waits for the second pass, and the reference back to `a` is missing all the same.
#[test]
fn a_late_entry_does_not_bring_the_reference_back() {
  for (late, value) in [("late = 5", "5"), ("late = {z = 3}", r#"{"z":3}"#), ("late = {x = 2}", r#"{"x":2}"#)] {
    let document = "a = 4, a = {w = ${late}, x = 1, z = ${?b.x}}, b = {y = 1} ${?a}";
    has_in_every_mode(document, late, &format!(r#"{{"a":{{"w":{value},"x":1}},"b":{{"y":1}},"late":{value}}}"#));
  }
}

/// A path through a merge stack reads every concatenation in it, also the ones below the layer that has the value. When
/// one of them is being resolved already, the value above it does not count.
#[test]
fn a_concatenation_below_the_layer_with_the_value_is_read_as_a_whole() {
  for (document, expected) in [
    ("a = {x = 1, z = ${?b.w}}, b = {y = 1} ${?a}, b = {w = 2}", r#"{"a":{"x":1,"z":2},"b":{"w":2,"y":1}}"#),
    (
      "a = {x = 1, z = ${?b.w}}, b = {y = 1} ${?a}, b = ${?c}, c.w = 2",
      r#"{"a":{"x":1,"z":2},"b":{"w":2,"y":1},"c":{"w":2}}"#,
    ),
    (
      "0 = ${?b}, a = {x = 1, z = ${?b.w}}, b = {y = 1} ${?a}, b = {w = 2}",
      r#"{"0":{"w":2,"x":1,"y":1},"a":{"x":1},"b":{"w":2,"x":1,"y":1}}"#,
    ),
  ] {
    has_in_every_mode(document, "", expected);
  }
  for (mode, value) in in_every_mode("a = {x = 1, z = ${?b.w}}, b = {y = 1} ${a}, b = {w = 2}", "") {
    assert!(value.is_err(), "{mode}: {value:?}");
  }
}

/// `${?c.y}` leads through `c = ${a}` to the object around itself. `${a}` has a value, so `${?c.y}` is the reference that
/// closes the cycle, whether the one on the way is required or not.
#[test]
fn a_path_through_a_required_reference_closes_its_own_cycle() {
  for (document, expected) in [
    ("c = ${a}, a = {y = {z = ${?c.y}, x = 2}}", r#"{"a":{"y":{"x":2}},"c":{"y":{"x":2}}}"#),
    ("c = ${?a}, a = {y = {z = ${?c.y}, x = 2}}", r#"{"a":{"y":{"x":2}},"c":{"y":{"x":2}}}"#),
    (
      "0 = ${?c}, c = ${a}, a = {y = {z = ${?c.y}, x = 2}}",
      r#"{"0":{"y":{"x":2}},"a":{"y":{"x":2}},"c":{"y":{"x":2}}}"#,
    ),
    ("c = ${a}, c = {y = {q = 1}}, a = {y = {z = ${?c.y}, x = 2}}", r#"{"a":{"y":{"x":2}},"c":{"y":{"q":1,"x":2}}}"#),
    (
      "e = ${c}, c = ${a}, a = {y = {z = ${?e.y}, x = 2}}",
      r#"{"a":{"y":{"x":2}},"c":{"y":{"x":2}},"e":{"y":{"x":2}}}"#,
    ),
    ("c = ${a}, a = {y = {k = {z = ${?c.y}, x = 2}}}", r#"{"a":{"y":{"k":{"x":2}}},"c":{"y":{"k":{"x":2}}}}"#),
    ("c = ${a}, a = {y = {z = ${?d}, x = 2}}, d = ${?c.y}", r#"{"a":{"y":{"x":2}},"c":{"y":{"x":2}},"d":{"x":2}}"#),
  ] {
    has_in_every_mode(document, "", expected);
  }
  for document in [
    "c = ${a}, a = {y = {z = ${c.y}, x = 2}}",
    "c = ${a}, a = {y = {z = ${?d}, x = 2}}, d = ${c.y}",
    "c.y = ${a.y}, a = {y = {z = ${?c.y}, x = 2}}",
  ] {
    for (mode, value) in in_every_mode(document, "") {
      assert!(value.is_err(), "{mode} of {document}: {value:?}");
    }
  }
}
