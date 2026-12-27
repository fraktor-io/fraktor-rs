// SPDX-License-Identifier: Apache-2.0

//! The `+=` separator (`HOCON.md:719-736`) and the rendering of values that wait for resolution (#3128).
//!
//! `HOCON.md` states no rendering of an unresolved value. The expected texts were observed on the published
//! `com.typesafe:config:1.4.9` with `ConfigRenderOptions.concise`.

use fraktor_config_kernel::{Config, ConfigError};

fn parse(hocon: &str) -> Config {
  Config::parse_str(hocon).unwrap_or_else(|error| panic!("{hocon}: {error}"))
}

fn resolve(hocon: &str) -> String {
  parse(hocon).resolve().unwrap_or_else(|error| panic!("{hocon}: {error}")).to_string()
}

#[test]
fn append_is_an_optional_reference_to_the_field_and_a_list() {
  for (short, long) in [
    ("a += 1", "a = ${?a}[1]"),
    ("a+=x y", "a = ${?a}[x y]"),
    ("a +=\n1", "a = ${?a}[1]"),
    ("a.b += {c = 1}", "a.b = ${?a.b}[{c = 1}]"),
    ("a { b.c += [1] }", "a { b.c = ${?a.b.c}[[1]] }"),
    ("\"x.y\" += ${z}, b = 2", "\"x.y\" = ${?\"x.y\"}[${z}], b = 2"),
    ("a = {b += 1} {b += 2}", "a = {b = ${?a.b}[1]} {b = ${?a.b}[2]}"),
  ] {
    let config = parse(short);
    assert_eq!(config, parse(long), "{short}");
    assert!(!config.is_resolved());
  }
}

#[test]
fn append_adds_to_the_list_before_it() {
  for (hocon, resolved) in [
    ("a += 1", r#"{"a":[1]}"#),
    ("a += 1, a += 2, a += 3", r#"{"a":[1,2,3]}"#),
    ("a = [1], a += 2", r#"{"a":[1,2]}"#),
    ("a = [1], a += 2, b = ${a}, b += 3", r#"{"a":[1,2],"b":[1,2,3]}"#),
    ("a.b = [1], a.b += 2, a.b += [3]", r#"{"a":{"b":[1,2,[3]]}}"#),
    ("a = ${x}, a += 2, x = [1]", r#"{"a":[1,2],"x":[1]}"#),
    ("a += 1, a = [7], a += 2", r#"{"a":[7,2]}"#),
    ("a = [1], a += ${?u}", r#"{"a":[1]}"#),
    ("a = [1], a += ${?a}", r#"{"a":[1,[1]]}"#),
    ("a = {0 = 1}, a += 2", r#"{"a":[1,2]}"#),
    ("a = x, a = ${?a}y", r#"{"a":"xy"}"#),
    // A list that holds the reference is no self-referential field (`HOCON.md:680-688`).
    ("a = [1], a = [${?a}]", r#"{"a":[]}"#),
  ] {
    assert_eq!(resolve(hocon), resolved, "{hocon}");
  }
  for hocon in ["a = 1, a += 2", "a = {c = 1}, a += 2", "a = null, a += 1"] {
    assert!(matches!(parse(hocon).resolve(), Err(ConfigError::WrongType { .. })), "{hocon}");
  }
}

#[test]
fn append_across_configurations_reads_the_fallback() {
  let merged = parse("a += 3").with_fallback(&parse("a = [1], a += 2"));
  assert_eq!(merged.resolve().expect("resolved").to_string(), r#"{"a":[1,2,3]}"#);
}

#[test]
fn many_appends_stop_at_the_depth_limit() {
  let hocon = "a += 1\n".repeat(20_000);
  assert!(matches!(parse(&hocon).resolve(), Err(ConfigError::ExpansionExceeded { .. })));
}

#[test]
fn malformed_appends_are_refused() {
  for hocon in [
    "a + = 1",
    "a +",
    "a +=",
    "a + b = 1",
    "a +: 1",
    "a + {}",
    "a ++= 1",
    "a +== 1",
    "+= 1",
    "a = b += c",
    // The path of a substitution cannot name an element of a list.
    "a = [{b += 1}]",
    "a += {b += 1}",
  ] {
    assert!(matches!(Config::parse_str(hocon), Err(ConfigError::Parse { .. })), "{hocon}");
  }
}

#[test]
fn reading_an_unresolved_value_fails_and_its_neighbours_are_read() {
  let config = parse("a = ${b}, b = 1, c { d += 1, e = 2 }, l = [${b}], o = ${?none}");
  for path in ["a", "c.d", "o"] {
    let not_resolved = Err(ConfigError::NotResolved { path: path.to_string() });
    assert_eq!(config.get_value(path).map(|_| ()), not_resolved);
    assert_eq!(config.get_list(path).map(|_| ()), not_resolved);
    assert_eq!(config.has_path(path).map(|_| ()), not_resolved);
  }
  assert_eq!(config.get_list("l"), Err(ConfigError::NotResolved { path: "l".to_string() }));
  assert_eq!((config.get_int("b"), config.get_int("c.e")), (Ok(1), Ok(2)));
}

#[test]
fn unresolved_values_render_as_the_concise_options_do() {
  for (hocon, rendered) in [
    ("a = ${b}", "{\"a\":${b}}"),
    ("a = ${?b.\"c d\"}", "{\"a\":${?b.\"c d\"}}"),
    ("a += 1.50", "{\"a\":${?a}[1.5]}"),
    ("a = [1], a += 2", "{\"a\":[1],\"a\":${?a}[2]}"),
    ("a.b = 1, a.b = ${x}, a.c = 2", "{\"a\":{\"b\":1,\"b\":${x},\"c\":2}}"),
    ("a = {b = 1}, a = ${x}, a = {c = 2}", "{\"a\":{\"b\":1},\"a\":${x},\"a\":{\"c\":2}}"),
    ("a = [1, ${x}, {b = ${y}, b = {c = 1}}]", "{\"a\":[1,${x},{\"b\":${y},\"b\":{\"c\":1}}]}"),
    ("a = ${x}${y}", "{\"a\":${x}${y}}"),
    ("a = ${x} ${y}", "{\"a\":${x}\" \"${y}}"),
    ("a = 1.50 ${y} 2", "{\"a\":\"1.50 \"${y}\" 2\"}"),
    ("a = 1.50${y}", "{\"a\":1.5${y}}"),
    ("a = true ${y}", "{\"a\":\"true \"${y}}"),
    ("a = ${x} t \"u\"${y}", "{\"a\":${x}\" t u\"${y}}"),
    ("a = {x = 1} ${y}  [2]", "{\"a\":{\"x\":1}${y}[2]}"),
    ("a = ${x} {b = ${y}, b = {c = 1}}", "{\"a\":${x}{\"b\":${y},\"b\":{\"c\":1}}}"),
  ] {
    let config = parse(hocon);
    assert_eq!(config.to_string(), rendered, "{hocon}");
    assert_eq!(parse(rendered).to_string(), rendered, "the text reads as the same configuration");
  }
}
