// SPDX-License-Identifier: Apache-2.0

//! A config that a first pass resolves in part, and its text, have the values of one pass (#3631, #3649). Every value
//! was read from the published `com.typesafe:config:1.4.9` jar as a black box.

use fraktor_config_kernel::{render::RenderOptions, resolve::ResolveOptions, Config, ConfigError};

fn parsed(text: &str) -> Config {
  Config::parse_str(text).unwrap_or_else(|error| panic!("{text}: {error}"))
}

/// The document with `late` as a fallback, resolved in one pass, in two, and from the text of the first pass.
fn in_every_mode(document: &str, late: &str) -> [(&'static str, Result<Config, ConfigError>); 3] {
  let late = parsed(late);
  let options = ResolveOptions::default().with_allow_unresolved(true);
  let first = parsed(document).resolve_with(options).expect(document);
  let text = first.render(RenderOptions::concise().with_json(false));
  [
    ("one pass", parsed(document).with_fallback(&late).resolve()),
    ("two passes", first.with_fallback(&late).resolve()),
    ("text", parsed(&text).with_fallback(&late).resolve()),
  ]
}

fn has_in_every_mode(document: &str, late: &str, expected: &str) {
  for (mode, config) in in_every_mode(document, late) {
    let value = config.unwrap_or_else(|error| panic!("{mode} of {document}: {error}"));
    let expected = parsed(expected).with_fallback(&parsed(late)).to_string();
    assert_eq!(value.to_string(), expected, "{mode} of {document}");
  }
}

/// `${?c.x}` reads the list that it stands in, so it is missing. A second pass knows that too, because the copy of the
/// field remembers the optional reference that read it (#3649).
#[test]
fn a_copy_that_an_optional_reference_read_ends_a_cycle() {
  for (document, expected) in [
    (
      "a={x=${?c.x}[2]}, b.x=${a}, a=${?a}, c=${?b}, b.x=${?a.x}, c=${?c.x}",
      r#"{"a":{"x":[2]},"b":{"x":[2]},"c":[2]}"#,
    ),
    ("b = ${?a}, b = ${?b.x}, b.x = {x = [2]}, a.x = ${b}", r#"{"a":{"x":{"x":{"x":[2]}}},"b":{"x":{"x":[2]}}}"#),
  ] {
    has_in_every_mode(document, "", expected);
  }
}

/// An operand that leads back to the field is written as the reference that found it. Its value would be a part of the
/// field in the text (#3631).
#[test]
fn an_operand_that_leads_back_to_its_field_stays_a_reference_in_the_text() {
  for (late, value) in [("5", "5"), ("[9]", "[9]"), ("{z = 3}", r#"{"z":3}"#)] {
    let both = format!(r#"{{"a":{{"x":{value}}},"c":{{"x":{value}}}}}"#);
    let document = "c = {x = ${late}}, a = ${c}, c = ${?a}, a = {x = 1} ${a}";
    has_in_every_mode(document, &format!("late = {late}"), &both);
    let entry = "b = ${?c}, b = ${late} {x = ${?b.x}}, c = ${?b}";
    has_in_every_mode(entry, &format!("late = {{x = {late}}}"), &both.replacen("a", "b", 1));
  }
}

/// The first document of #3631. The jar has no value for it, so only the modes are compared with each other.
#[test]
fn the_text_of_an_operand_beside_a_list_has_the_value_of_one_pass() {
  let document = "c.x = ${late}, c = {x = ${b.x}}, b = {x = [2]} ${c}";
  has_in_every_mode(document, "late = {z = 3}", r#"{"b":{"x":{"z":3}},"c":{"x":{"z":3}}}"#);
}
