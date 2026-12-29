// SPDX-License-Identifier: Apache-2.0

//! Optional references on a cycle that runs through copied objects. Every value was read from the published
//! `com.typesafe:config:1.4.9` jar as a black box.

use fraktor_config_kernel::{Config, ConfigError};

fn resolved(document: &str) -> Result<String, ConfigError> {
  Config::parse_str(document).expect("the document parses").resolve().map(|config| config.to_string())
}

/// `c = ${b}` copies the entry `b.x`, so `${?c.x}` in it leads back to `b.x`. An optional reference to itself is
/// missing (`HOCON.md:714-717,849-853`), for the reader of the copy as well as in the copy (#3632).
#[test]
fn an_entry_that_refers_to_a_copy_of_itself_is_missing() {
  for (document, expected) in [
    (
      "b = ${a}, c = ${b}, b = {x = ${?c.x}}, a.x = ${?b.x}, c = {x = ${late}}, b = ${late}, late = {z = 3}",
      r#"{"a":{},"b":{"z":3},"c":{"x":{"z":3},"z":3},"late":{"z":3}}"#,
    ),
    ("a.x = ${?c.x}, a = ${?a}, b = {x = 7}, a = {x = ${?b.x}}, b = ${a}", r#"{"a":{},"b":{"x":7}}"#),
    ("b = {x = ${?c.x}}, c = ${b}, c = {x = {z = 3}}", r#"{"b":{},"c":{"x":{"z":3}}}"#),
    ("b = {x = ${?c.x}}, c = ${?b}, c = {x = {z = 3}}", r#"{"b":{},"c":{"x":{"z":3}}}"#),
    ("b = {x = ${?c.x}}, d = ${b}, c = ${d}, c = {x = {z = 3}}", r#"{"b":{},"c":{"x":{"z":3}},"d":{}}"#),
    ("b = {x = ${?c.x}}, c = ${b}, c = {x = {z = 3}}, b = {y = 1}", r#"{"b":{"y":1},"c":{"x":{"z":3},"y":1}}"#),
    // A reader of the entry has no value either, before all other keys and after them.
    ("0 = ${?b.x}, b = {x = ${?c.x}}, c = ${b}, c = {x = {z = 3}}", r#"{"b":{},"c":{"x":{"z":3}}}"#),
    ("zz = ${?b.x}, b = {x = ${?c.x}}, c = ${b}, c = {x = {z = 3}}", r#"{"b":{},"c":{"x":{"z":3}}}"#),
  ] {
    assert_eq!(resolved(document).expect(document), expected, "{document}");
  }
}

/// Looking back comes first. With a value below the entry, or with a reference to the entry itself in place of the
/// object, there is a layer to read, and the reference to it is not missing (`HOCON.md:669-678`).
#[test]
fn an_entry_with_a_layer_to_look_back_to_is_not_missing() {
  let both = r#"{"b":{"x":{"z":3}},"c":{"x":{"z":3}}}"#;
  for document in [
    "b.x = 1, b = {x = ${?c.x}}, c = ${b}, c = {x = {z = 3}}",
    "b.x = ${?c.x}, c.x = ${?b.x}, c.x = {z = 3}",
    "b.x = ${?c.x}, c.x = {z = 3}, b.x = ${?c.x}",
  ] {
    assert_eq!(resolved(document).expect(document), both, "{document}");
  }
  let required = resolved("b.x = ${?c.x}, c.x = ${b.x}, c.x = {z = 3}");
  assert!(
    matches!(required, Err(ConfigError::Cycle { .. } | ConfigError::UnresolvedSubstitution { .. })),
    "{required:?}"
  );
}
