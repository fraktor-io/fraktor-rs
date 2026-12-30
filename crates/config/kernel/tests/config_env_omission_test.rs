// SPDX-License-Identifier: Apache-2.0

//! The variable of a nested field that comes to nothing (#3527).
//!
//! `HOCON.md:893-915` leaves open when such a field still hides the variable of its name. Except for the required
//! cycle below, the expected values were observed on the published `com.typesafe:config:1.4.9`. The field `g.c`
//! is read by fields that are resolved before `g`, as `a` and `b`, or after it, as `h`, `i` and `m`.

use std::collections::BTreeMap;

use fraktor_config_kernel::{resolve::ResolveOptions, Config, ConfigError};
use fraktor_config_port::{EnvError, EnvProvider};

struct MemoryEnv(BTreeMap<&'static str, &'static str>);

impl EnvProvider for MemoryEnv {
  fn get(&self, name: &str) -> Result<Option<String>, EnvError> {
    Ok(self.0.get(name).map(|value| (*value).to_owned()))
  }

  fn names_with_prefix(&self, prefix: &str) -> Result<Vec<String>, EnvError> {
    Ok(self.0.keys().filter(|name| name.starts_with(prefix)).map(|name| (*name).to_owned()).collect())
  }
}

fn resolve(hocon: &str) -> Result<Config, ConfigError> {
  let env = MemoryEnv(BTreeMap::from([("g.c", "GC"), ("g.d", "GD"), ("g.e.c", "GEC"), ("k.c", "KC")]));
  Config::parse_str(hocon)
    .unwrap_or_else(|error| panic!("{hocon}: {error}"))
    .resolve_with_env(ResolveOptions::default(), &env)
}

fn assert_resolves(rows: &[(&str, &str)]) {
  let different: Vec<_> = rows
    .iter()
    .filter_map(|(hocon, expected)| {
      let actual = resolve(hocon).map_or_else(|error| error.to_string(), |config| config.to_string());
      (actual != *expected).then(|| format!("{hocon}\n  expected {expected}\n  actual   {actual}"))
    })
    .collect();
  assert!(different.is_empty(), "{}", different.join("\n"));
}

#[test]
fn the_object_around_a_field_loses_it_once_the_object_is_resolved() {
  assert_resolves(&[
    ("g.c = ${?unset}, h = ${?g.c}", r#"{"g":{},"h":"GC"}"#),
    ("g.c = ${?unset}, h = ${g.c}", r#"{"g":{},"h":"GC"}"#),
    ("g.c = ${?unset}, a = ${?g.c}", r#"{"g":{}}"#),
    ("g.e.c = ${?unset}, h = ${?g.e.c}", r#"{"g":{"e":{}},"h":"GEC"}"#),
    // `g.e` is resolved before `g.i`, and `g` is not.
    ("g.e.c = ${?unset}, g.i = ${g.e.c}", r#"{"g":{"e":{},"i":"GEC"}}"#),
    ("g.c = ${?unset}, g.i = ${?g.c}", r#"{"g":{}}"#),
    // `a` has the whole of `g` resolved, so `b` finds nothing there.
    ("g.c = ${?unset}, a = ${?g}, b = ${?g.c}", r#"{"a":{},"b":"GC","g":{}}"#),
    ("x = ${?unset}, h = ${?x}", "{}"),
  ]);
}

#[test]
fn an_object_that_comes_from_elsewhere_loses_the_field_as_well() {
  assert_resolves(&[
    ("k = {c = ${?unset}}, g = ${k}, h = ${?g.c}", r#"{"g":{},"h":"GC","k":{}}"#),
    ("k = {c = ${?unset}}, g = ${k}, h = ${g.c}", r#"{"g":{},"h":"GC","k":{}}"#),
    ("k = {c = ${?unset}}, g = ${k}, h = ${?k.c}, i = ${?g.c}", r#"{"g":{},"h":"KC","i":"GC","k":{}}"#),
    ("k.c = ${?unset}, a = ${?g}, b = ${?g.c}, g = ${k}", r#"{"a":{},"b":"GC","g":{},"k":{}}"#),
    ("g = {c = ${?unset}} {d = 1}, h = ${?g.c}", r#"{"g":{"d":1},"h":"GC"}"#),
    ("g = {c = ${?unset}}, g = ${?unset}, h = ${?g.c}", r#"{"g":{},"h":"GC"}"#),
    // The copy of `b` in `g` has lost `c`, and `g.d` is evaluated above it.
    ("b.c = ${?unset}, g = ${b}, g.d = ${?g.c}", r#"{"b":{},"g":{"d":"GC"}}"#),
  ]);
}

#[test]
fn the_first_reader_settles_the_path_for_the_later_ones() {
  assert_resolves(&[
    ("g.c = ${?unset}, a = ${?g.c}, h = ${?g.c}", r#"{"g":{}}"#),
    ("g.c = ${?unset}, a = ${?g.c}, h = [${?g.c}]", r#"{"g":{},"h":[]}"#),
    ("g.c = ${?unset}, a = ${?g.c}, h = ${?g.c}x", r#"{"g":{},"h":"x"}"#),
    ("g.c = ${?unset}, g.d = ${?g.c}, h = ${?g.c}", r#"{"g":{}}"#),
    ("g.c = ${?g.c}, h = ${?g.c}", r#"{"g":{}}"#),
    ("g.c = ${?h}, h = ${?g.c}", r#"{"g":{}}"#),
    ("g.c = ${?unset}, h = ${?g.c}, i = ${?g.c}", r#"{"g":{},"h":"GC","i":"GC"}"#),
  ]);
  for hocon in ["g.c = ${?unset}, a = ${?g.c}, h = ${g.c}", "g.c = ${?g.c}, h = ${g.c}"] {
    match resolve(hocon) {
      | Err(ConfigError::UnresolvedSubstitution { path, .. }) => assert_eq!(path, "g.c", "{hocon}"),
      | other => panic!("{hocon}: {other:?}"),
    }
  }
}

#[test]
fn a_reference_in_a_merge_layer_neither_settles_the_path_nor_obeys() {
  assert_resolves(&[
    ("g.c = ${?unset}, a = ${?g.c}, h = ${?unset}, h = ${?g.c}", r#"{"g":{},"h":"GC"}"#),
    ("g.c = ${?unset}, a = ${?g.c}, h = 1, h = ${?g.c}", r#"{"g":{},"h":"GC"}"#),
    ("g.c = ${?unset}, a = ${?g.c}, h = ${?g.c}x, h = ${?unset}", r#"{"g":{},"h":"GCx"}"#),
    ("g.c = ${?unset}, a = ${?unset}, a = ${?g.c}, h = ${?g.c}", r#"{"g":{},"h":"GC"}"#),
    ("g.c = ${?g.c}, h = ${?g.c}, h = ${?unset}", r#"{"g":{},"h":"GC"}"#),
    ("g.c = ${?unset}, g.c = ${?g.c}, h = ${?g.c}", r#"{"g":{},"h":"GC"}"#),
    ("g.c = ${?unset}, a = ${?g.c}, h = ${?unset}, h = ${?g.c}, i = ${?g.c}", r#"{"g":{},"h":"GC"}"#),
    // Without a second definition of `h`, the same references obey.
    ("g.c = ${?unset}, a = ${?g.c}, h = ${?g.c}", r#"{"g":{}}"#),
  ]);
}

#[test]
fn a_list_or_an_object_in_a_merge_layer_obeys_again() {
  assert_resolves(&[
    ("g.c = ${?unset}, a = ${?g.c}, h = [${?g.c}], h = ${?unset}", r#"{"g":{},"h":[]}"#),
    ("g.c = ${?unset}, a = ${?g.c}, h = ${?unset}, h = {k = ${?g.c}}", r#"{"g":{},"h":{}}"#),
    ("g.c = ${?unset}, a = ${?unset}, a = {k = ${?g.c}}, h = ${?g.c}", r#"{"a":{},"g":{}}"#),
    // A stack of its own inside the object takes no part again.
    ("g.c = ${?unset}, a = ${?g.c}, h = {k = ${?unset}, k = ${?g.c}}", r#"{"g":{},"h":{"k":"GC"}}"#),
  ]);
}

#[test]
fn what_a_merge_layer_refers_to_takes_no_part_either() {
  assert_resolves(&[
    ("g.c = ${?unset}, a = ${?g.c}, h = ${?m}, h = ${?unset}, m = ${?g.c}", r#"{"g":{},"h":"GC","m":"GC"}"#),
    ("g.c = ${?unset}, a = ${?g.c}, h = ${?m}, h = ${?unset}, m = [${?g.c}]", r#"{"g":{},"h":["GC"],"m":["GC"]}"#),
    (
      "g.c = ${?unset}, a = ${?g.c}, h = ${?m}, h = ${?unset}, m = {k = ${?n}}, n = ${?g.c}",
      r#"{"g":{},"h":{"k":"GC"},"m":{"k":"GC"},"n":"GC"}"#,
    ),
  ]);
}

#[test]
fn an_omission_from_a_merge_layer_is_not_the_one_of_the_next_reader() {
  assert_resolves(&[
    ("g.c = ${?unset}, a = ${?m}, a = ${?unset}, m = ${?g.c}", r#"{"g":{},"m":"GC"}"#),
    ("g.c = ${?unset}, a = ${?m}, m = ${?unset}, m = ${?g.c}", r#"{"g":{},"m":"GC"}"#),
    ("g.c = ${?unset}, a = ${?m}, b = ${?m}, m = ${?unset}, m = ${?g.c}", r#"{"g":{},"m":"GC"}"#),
    (
      "g.c = ${?unset}, a = ${?n}, h = ${?n}, m = ${?unset}, m = ${?g.c}, n = ${?m}",
      r#"{"g":{},"h":"GC","m":"GC","n":"GC"}"#,
    ),
    ("g.c = ${?unset}, a = ${?m}, h = ${m}, m = ${?unset}, m = ${?g.c}", r#"{"g":{},"h":"GC","m":"GC"}"#),
    // A value stays, although the variable is visible by now.
    ("g.c = ${?unset}, a = ${?m}, a = ${?unset}, m = ${?g.c}x", r#"{"a":"x","g":{},"m":"x"}"#),
  ]);
}

/// `HOCON.md:714-717,849-853` permits only an optional reference to omit a cycle. The 1.4.9 jar reads `GC` here.
#[test]
fn a_required_self_reference_in_a_replacing_object_cannot_read_its_variable() {
  match resolve("g = 9, g.c = ${g.c}") {
    | Err(ConfigError::Cycle { chain }) => assert_eq!(chain, ["g.c", "g.c"]),
    | other => panic!("expected a cycle at g.c, got {other:?}"),
  }
}

#[test]
fn an_object_over_another_value_never_hides_the_variable_by_a_field_without_a_value() {
  assert_resolves(&[
    ("g = 9, g.c = ${?unset}, a = ${?g.c}", r#"{"a":"GC","g":{}}"#),
    ("g = 9, g.c = ${?unset}, a = ${g.c}", r#"{"a":"GC","g":{}}"#),
    ("g = 9, g.c = ${?g.c}", r#"{"g":{"c":"GC"}}"#),
    ("g = [1], g.c = ${?g.c}", r#"{"g":{"c":"GC"}}"#),
    ("g = null, g.c = ${?unset}, g.d = ${?g.c}", r#"{"g":{"d":"GC"}}"#),
    ("g.e = 5, g.e.c = ${?unset}, a = ${?g.e.c}", r#"{"a":"GEC","g":{"e":{}}}"#),
    ("g = 9, g.c = 5, a = ${g.c}", r#"{"a":5,"g":{"c":5}}"#),
    // The object itself is what `h` reads, and it has a value.
    ("g = 9, g.c = ${?unset}, h = ${?g}", r#"{"g":{},"h":{}}"#),
  ]);
}

/// `0` and `p` have the same rank in the order of the fields, so the one that the document names first is resolved first.
#[test]
fn a_field_keeps_the_place_of_its_first_definition() {
  let env = MemoryEnv(BTreeMap::from([("p.c", "PC")]));
  for (hocon, expected) in [
    ("0 = ${?a}, p.c = ${?unset}, 0 = ${?p.c}", r#"{"p":{}}"#),
    ("p.c = ${?unset}, 0 = ${?a}, 0 = ${?p.c}", r#"{"0":"PC","p":{}}"#),
    ("0 = ${?a}, p.x = 5, 0 = ${?p.c}, p.c = ${?unset}", r#"{"p":{"x":5}}"#),
    ("p.x = 5, 0 = ${?p.c}, p.c = ${?unset}", r#"{"0":"PC","p":{"x":5}}"#),
  ] {
    let resolved = Config::parse_str(hocon).expect(hocon).resolve_with_env(ResolveOptions::default(), &env);
    assert_eq!(resolved.expect(hocon).to_string(), expected, "{hocon}");
  }
}

/// Each field reads the one below it twice, and none of them has a value until `g` is resolved.
#[test]
fn a_deep_chain_of_omissions_stays_within_the_step_budget() {
  let links: Vec<String> = (1..=30).rev().map(|n| format!("m{n} = ${{?m{0}}}, m{n} = ${{?m{0}}}", n - 1)).collect();
  let hocon = format!("g.c = ${{?unset}}, a = ${{?m30}}, {}, m0 = ${{?unset}}", links.join(", "));
  assert_eq!(resolve(&hocon).expect("no field has a value").to_string(), r#"{"g":{}}"#);
}

/// The environment is not read for a field that has a value.
#[test]
fn a_value_in_an_object_over_another_value_does_not_read_the_environment() {
  struct Broken;
  impl EnvProvider for Broken {
    fn get(&self, _name: &str) -> Result<Option<String>, EnvError> {
      Err(EnvError::Unavailable { reason: "denied".to_owned() })
    }

    fn names_with_prefix(&self, _prefix: &str) -> Result<Vec<String>, EnvError> {
      Err(EnvError::Unavailable { reason: "denied".to_owned() })
    }
  }
  let parsed = Config::parse_str("g = 9, g.c = 5, a = ${g.c}").expect("a document");
  let resolved = parsed.resolve_with_env(ResolveOptions::default(), &Broken).expect("a value");
  assert_eq!(resolved.to_string(), r#"{"a":5,"g":{"c":5}}"#);
}
