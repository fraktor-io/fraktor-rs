// SPDX-License-Identifier: Apache-2.0

//! The `+=` separator and self-referential concatenations (`HOCON.md:719-736` of `config` v1.4.9, #1016).
//!
//! Each row names the upstream `ConcatenationTest` or `TokenizerTest` case whose shape it covers. The documents are our
//! own. Values that `HOCON.md` leaves open were observed on the published `com.typesafe:config:1.4.9`.

use fraktor_config_kernel::{resolve::ResolveOptions, Config, ConfigError};

fn resolve(hocon: &str) -> Result<Config, ConfigError> {
  Config::parse_str(hocon).unwrap_or_else(|error| panic!("{hocon}: {error}")).resolve()
}

fn assert_resolves(rows: &[(&str, &str, &str)]) {
  for (case, hocon, expected) in rows {
    let resolved = resolve(hocon).unwrap_or_else(|error| panic!("{case}: {hocon}: {error}"));
    assert_eq!(resolved.to_string(), *expected, "{case}: {hocon}");
  }
}

#[test]
fn a_self_referential_concatenation_joins_the_earlier_definition() {
  assert_resolves(&[
    ("listConcatSelfReferential", "l = [p], l = ${l} [q, r], l = [o] ${l} [s]", r#"{"l":["o","p","q","r","s"]}"#),
    (
      "objectConcatSelfReferential",
      "db = {host = h}, db = ${db} {port = 1}, db = ${db} {pool = 2}",
      r#"{"db":{"host":"h","pool":2,"port":1}}"#,
    ),
    (
      "objectConcatSelfReferentialOverride",
      "db = {port = 1}, db = {port = 2, pool = 3} ${db}",
      r#"{"db":{"pool":3,"port":1}}"#,
    ),
  ]);
}

#[test]
fn an_append_adds_one_element_to_the_list_below_it() {
  assert_resolves(&[
    ("emptyArrayPlusEquals", "roles = [], roles += seed", r#"{"roles":["seed"]}"#),
    ("missingArrayPlusEquals", "roles += seed", r#"{"roles":["seed"]}"#),
    ("shortArrayPlusEquals", "roles = [seed], roles += shard", r#"{"roles":["seed","shard"]}"#),
    ("plusEqualsNestedPath", "s.db.ports = [80], s.db.ports += 81", r#"{"s":{"db":{"ports":[80,81]}}}"#),
    (
      "plusEqualsNestedObjects",
      "s { db { ports = [80] } }, s { db { ports += 81 } }",
      r#"{"s":{"db":{"ports":[80,81]}}}"#,
    ),
    ("plusEqualsSingleNestedObject", "s { db { ports = [80], ports += 81 } }", r#"{"s":{"db":{"ports":[80,81]}}}"#),
    (
      "substitutionPlusEqualsSubstitution",
      "l = ${first}, l += ${next}, first = [80], next = 81",
      r#"{"first":[80],"l":[80,81],"next":81}"#,
    ),
  ]);
}

#[test]
fn repeated_appends_keep_the_order_of_their_definitions() {
  assert_resolves(&[
    ("plusEqualsMultipleTimes", "l += z, l += y, l += x, l += z", r#"{"l":["z","y","x","z"]}"#),
    ("plusEqualsMultipleTimesNested", "s { l += z, l += y }, s.l += x", r#"{"s":{"l":["z","y","x"]}}"#),
    ("plusEqualsAnObjectMultipleTimes", "l += {n = 3}, l += {n = 2}, l += {}", r#"{"l":[{"n":3},{"n":2},{}]}"#),
    (
      "plusEqualsAnObjectMultipleTimesNested",
      "s { l += {n = 3}, l += {n = 2} }, s.l += {n = 1}",
      r#"{"s":{"l":[{"n":3},{"n":2},{"n":1}]}}"#,
    ),
  ]);
}

#[test]
fn an_append_to_a_value_that_is_no_list_is_a_type_error() {
  for (case, hocon) in [
    ("numberPlusEquals", "s.port = 80, s.port += 81"),
    ("stringPlusEquals", "s.port = http, s.port += 81"),
    ("objectPlusEquals", "s.port = {http = 80}, s.port += 81"),
    ("objectPlusEquals behind a reference", "s.port = ${o}, s.port += 81, o = {http = 80}"),
  ] {
    match resolve(hocon) {
      | Err(ConfigError::WrongType { path, .. }) => assert_eq!(path, "s.port", "{case}: {hocon}"),
      | other => panic!("{case}: {hocon}: {other:?}"),
    }
  }
}

/// Upstream refuses these as well, with its own words for the limitation.
#[test]
fn an_append_inside_a_list_is_a_parse_error() {
  for (case, hocon) in [
    ("plusEqualsMultipleTimesNestedInArray", "l = [{n += 3, n += 2}]"),
    ("plusEqualsMultipleTimesNestedInPlusEquals", "l += {n += 3, n += 2}"),
  ] {
    match Config::parse_str(hocon) {
      | Err(error @ ConfigError::Parse { .. }) => {
        assert!(error.to_string().contains("'+=' has no place inside a list"), "{case}: {hocon}: {error}");
      },
      | other => panic!("{case}: {hocon}: {other:?}"),
    }
  }
}

/// The appends stand in an object that is merged over a substitution, so the list below them comes from its value.
#[test]
fn an_append_reads_the_list_that_a_substitution_brings_from_below() {
  assert_resolves(&[
    (
      "arrayConcatenationInDoubleNestedDelayedMerge",
      "base { l = [z] }, web = ${base}, web { l += y, l += x }",
      r#"{"base":{"l":["z"]},"web":{"l":["z","y","x"]}}"#,
    ),
    (
      "arrayConcatenationInDoubleNestedDelayedMerge, read through a field that sorts first",
      "base { l = [z] }, web = ${base}, web { l += y, l += x }, all = ${web.l}",
      r#"{"all":["z","y","x"],"base":{"l":["z"]},"web":{"l":["z","y","x"]}}"#,
    ),
  ]);
}

#[test]
fn a_partial_resolve_evaluates_an_append() {
  let config = Config::parse_str("l = [z], l += y, open = ${gone}").expect("the document parses");
  let options = ResolveOptions::default().with_allow_unresolved(true);
  let partial = config.resolve_with(options).expect("partial resolve");
  assert_eq!(partial.to_string(), r#"{"l":["z","y"],"open":${gone}}"#);
}

/// One document that holds every kind of token, written with each amount of space around its tokens. Upstream lists the
/// tokens of the same three spellings; here the spelling must not change the configuration.
#[test]
fn every_kind_of_token_reads_the_same_with_and_without_spaces() {
  #[rustfmt::skip]
  let tokens = [
    "{", "s", ":", "{", "text", "=", r#""foo""#, ",", "raw", ":", r#""""bar""""#, "}", ",",
    "l", "=", "[", "true", ",", "3.14", ",", "false", ",", "42", ",", "null", "]", ",",
    "l", "+=", "${s.text}", ",", "l", "+=", "${?s.gone}", ",", "l", "+=", r#"${"c.d"}"#, ",", r#""c.d""#, "=", "word",
    "}", "\n",
  ];
  let expected = r#"{"c.d":"word","l":[true,3.14,false,42,null,"foo","word"],"s":{"raw":"bar","text":"foo"}}"#;
  let unspaced = Config::parse_str(&tokens.concat()).expect("the document without spaces parses");
  for (case, space) in [
    ("tokenizeAllTypesNoSpaces", ""),
    ("tokenizeAllTypesWithSingleSpaces", " "),
    ("tokenizeAllTypesWithMultipleSpaces", "   "),
  ] {
    let config = Config::parse_str(&tokens.join(space)).unwrap_or_else(|error| panic!("{case}: {error}"));
    assert_eq!(config, unspaced, "{case}");
    assert_eq!(config.resolve().expect("resolved").to_string(), expected, "{case}");
  }
}
