// SPDX-License-Identifier: Apache-2.0

//! Substitutions of included documents, which look at the place of the `include` statement first and from the root
//! second ("Include semantics: substitution" in `HOCON.md:1008-1049` of `config` v1.4.9, #1021).
//!
//! Tests name the upstream `ConfigSubstitutionTest` or `ConfigTest` cases that they cover. The documents are our own.
//! Values that `HOCON.md` leaves open were observed on the published `com.typesafe:config:1.4.9`.

use std::collections::BTreeMap;

use fraktor_config_kernel::{
  include::IncludeOptions,
  resolve::ResolveOptions,
  value::{ConfigObject, ConfigPath, ConfigValue, Origin, Unresolved},
  Config, ConfigError,
};
use fraktor_config_port::{
  ConfigSource, EnvError, EnvProvider, IncludeError, IncludeOutcome, IncludeRequest, IncludeResolver, SourceSyntax,
};

/// Documents and variables by name.
struct Named(BTreeMap<&'static str, &'static str>);

impl IncludeResolver for Named {
  fn resolve(&self, request: &IncludeRequest) -> Result<IncludeOutcome, IncludeError> {
    let source = |text: &&str| ConfigSource::new(request.target(), SourceSyntax::Conf, *text);
    Ok(self.0.get(request.target()).map_or(IncludeOutcome::Missing, |text| IncludeOutcome::Found(vec![source(text)])))
  }
}

impl EnvProvider for Named {
  fn get(&self, name: &str) -> Result<Option<String>, EnvError> {
    Ok(self.0.get(name).map(ToString::to_string))
  }

  fn names_with_prefix(&self, prefix: &str) -> Result<Vec<String>, EnvError> {
    Ok(self.0.keys().filter(|name| name.starts_with(prefix)).map(ToString::to_string).collect())
  }
}

fn parse(root: &str, documents: &[(&'static str, &'static str)]) -> Config {
  let root = ConfigSource::new("root", SourceSyntax::Conf, root);
  let documents = Named(documents.iter().copied().collect());
  Config::parse_source(&root, &documents, IncludeOptions::default()).unwrap_or_else(|error| panic!("{error}"))
}

/// Loads `root`, whose statement `include "f"` stands for `included`.
fn resolve(root: &str, included: &'static str) -> Result<String, ConfigError> {
  parse(root, &[("f", included)]).resolve().map(|config| config.to_string())
}

fn assert_rows(rows: &[(&str, &'static str, &str)]) {
  for (root, included, json) in rows {
    assert_eq!(resolve(root, included), Ok((*json).to_owned()), "{root} with {included}");
  }
}

/// `useRelativeToSameFileWhenRelativized`.
#[test]
fn a_value_beside_the_reference_wins_over_the_root() {
  assert_rows(&[
    ("x = root, a { include \"f\" }", "x = here, y = ${x}", r#"{"a":{"x":"here","y":"here"},"x":"root"}"#),
    ("x = root, a.b { include \"f\" }", "x = here, y = ${x}", r#"{"a":{"b":{"x":"here","y":"here"}},"x":"root"}"#),
    ("x = root, a { include \"f\", x = later }", "x = 1, y = ${x}", r#"{"a":{"x":"later","y":"later"},"x":"root"}"#),
    ("x = root, a { x = above, include \"f\" }", "y = ${x}", r#"{"a":{"x":"above","y":"above"},"x":"root"}"#),
    ("x = root, a { include \"f\" }", "x = null, y = ${x}", r#"{"a":{"x":null,"y":null},"x":"root"}"#),
    ("x = root, a { include \"f\" }", "l = [${x}, ${o}], x = 1, o { k = ${x} }", {
      r#"{"a":{"l":[1,{"k":1}],"o":{"k":1},"x":1},"x":"root"}"#
    }),
    ("o { p = 1 }, a { include \"f\" }", "o { q = 2 }, y = ${o}", { r#"{"a":{"o":{"q":2},"y":{"q":2}},"o":{"p":1}}"# }),
  ]);
}

/// `useRelativeToRootWhenRelativized`.
#[test]
fn a_reference_falls_back_to_the_root() {
  assert_rows(&[
    ("x = root, a { include \"f\" }", "y = ${x}", r#"{"a":{"y":"root"},"x":"root"}"#),
    ("x { k = root }, a { include \"f\" }", "x { j = 1 }, y = ${x.k}", {
      r#"{"a":{"x":{"j":1},"y":"root"},"x":{"k":"root"}}"#
    }),
    ("x { k = root }, a { include \"f\" }", "x = 1, y = ${x.k}", r#"{"a":{"x":1,"y":"root"},"x":{"k":"root"}}"#),
    ("k = root, a { include \"f\" }, b { k = 7 }", "x = ${b}, y = ${x.k}", {
      r#"{"a":{"x":{"k":7},"y":7},"b":{"k":7},"k":"root"}"#
    }),
    ("x = root, a { include \"f\" }", "y = ${?nowhere}, z = ${?x}", r#"{"a":{"z":"root"},"x":"root"}"#),
    ("x = root, include \"f\"", "y = ${x}", r#"{"x":"root","y":"root"}"#),
  ]);
  let missing = resolve("a { include \"f\" }", "\ny = ${x}");
  match missing {
    | Err(ConfigError::UnresolvedSubstitution { origin, path }) => {
      assert_eq!((origin.description(), origin.line(), path.as_str()), ("f", 2, "a.x"));
    },
    | other => panic!("{other:?}"),
  }
}

/// The path of the statement counts as a whole, so nothing is looked up at the objects around it.
#[test]
fn nested_includes_look_at_their_own_place_and_at_the_root_only() {
  let documents = [("f", "x = middle, b { include \"g\" }"), ("g", "y = ${x}")];
  let load = |root: &str| parse(root, &documents).resolve().map(|config| config.to_string());
  assert_eq!(load("x = root, a { include \"f\" }"), Ok(r#"{"a":{"b":{"y":"root"},"x":"middle"},"x":"root"}"#.into()));
  assert_eq!(
    load("x = root, a { include \"f\", b.x = here }"),
    Ok(r#"{"a":{"b":{"x":"here","y":"here"},"x":"middle"},"x":"root"}"#.into())
  );
  assert!(load("a { include \"f\" }").is_err());
}

/// A field that has a definition without a value is found, so the root is not asked.
#[test]
fn a_definition_without_a_value_hides_the_root() {
  let included = "x = ${?nowhere}, y = ${?x}";
  assert_eq!(resolve("x = root, a { include \"f\" }", included), Ok(r#"{"a":{},"x":"root"}"#.into()));
  let required = resolve("x = root, a { include \"f\" }", "x = ${?nowhere}, y = ${x}");
  assert!(matches!(required, Err(ConfigError::UnresolvedSubstitution { .. })), "{required:?}");
}

/// Self-references and `+=` read what stands below them at the place of the statement.
#[test]
fn a_self_reference_looks_back_at_its_own_place() {
  assert_rows(&[
    ("x = r, a { x = b, include \"f\" }", "x = ${x}c", r#"{"a":{"x":"bc"},"x":"r"}"#),
    ("x = r, a { include \"f\" }", "x = b, x = ${x}c", r#"{"a":{"x":"bc"},"x":"r"}"#),
    ("x = r, a { include \"f\" }", "x = ${?x}c", r#"{"a":{"x":"c"},"x":"r"}"#),
    ("x = [9], a { x = [1], include \"f\" }", "x += 2", r#"{"a":{"x":[1,2]},"x":[9]}"#),
    ("x = [9], a { include \"f\" }", "x += 2", r#"{"a":{"x":[2]},"x":[9]}"#),
    ("x = [9], a { include \"f\" }", "x += 1, x += 2", r#"{"a":{"x":[1,2]},"x":[9]}"#),
    ("x = [9], a { include \"f\", x = ${?nowhere} }", "x += 2", r#"{"a":{"x":[9,2]},"x":[9]}"#),
    ("x { k = 9 }, a { x { j = 1 }, include \"f\" }", "x = ${x} { s = 2 }", {
      r#"{"a":{"x":{"j":1,"s":2}},"x":{"k":9}}"#
    }),
    ("x { k = 9 }, a { x { j = 1 }, include \"f\" }", "x = ${?x.k}", r#"{"a":{"x":9},"x":{"k":9}}"#),
    ("x { k = 9 }, a { include \"f\" }", "x = ${?x.k}", r#"{"a":{},"x":{"k":9}}"#),
    ("x { r = 1 }, a { include \"f\" }", "x = ${?x} { l = 1 }", r#"{"a":{"x":{"l":1}},"x":{"r":1}}"#),
    ("x { r = 1 }, a { include \"f\" }", "x = ${?x} { l = 1 }, x = { m = 1 }", {
      r#"{"a":{"x":{"l":1,"m":1,"r":1}},"x":{"r":1}}"#
    }),
    ("x { r = 1 }, a { include \"f\" }", "x = ${?x}, x = ${?x} { m = 1 }", {
      r#"{"a":{"x":{"m":1,"r":1}},"x":{"r":1}}"#
    }),
  ]);
}

#[test]
fn a_cycle_beside_the_statement_is_no_reason_to_ask_the_root() {
  let root = "x = 1, y = 2, a { include \"f\" }";
  for included in ["x = ${y}, y = ${x}", "x = ${x}"] {
    let result = resolve(root, included);
    assert!(matches!(result, Err(ConfigError::Cycle { .. })), "{included}: {result:?}");
  }
  assert_eq!(resolve(root, "x = ${?y}, y = ${?x}"), Ok(r#"{"a":{},"x":1,"y":2}"#.into()));
  let through_root = resolve("y = ${a.x}, a { include \"f\" }", "x = ${y}");
  assert!(matches!(through_root, Err(ConfigError::Cycle { .. })), "{through_root:?}");
}

/// The object in the merge stack of `x` is the value that `y` reads, once `x` is evaluated (#3636). The lookup of `y`
/// inside of `x` finds nothing beside the statement nor at the root, but that is no answer for later. All values were
/// observed on `com.typesafe:config:1.4.9`.
#[test]
fn an_optional_cycle_beside_the_statement_keeps_the_object_in_its_stack() {
  assert_rows(&[
    ("a { include \"f\" }", "x = ${?y}, x = { k = 1 }, y = ${?x}", r#"{"a":{"x":{"k":1},"y":{"k":1}}}"#),
    ("a { include \"f\" }", "y = ${?x}, x = ${?y}, x = { k = 1 }", r#"{"a":{"x":{"k":1},"y":{"k":1}}}"#),
    ("a { include \"f\" }", "x = ${?y}, x = { k = 1 }, y = ${?x.k}", r#"{"a":{"x":{"k":1},"y":1}}"#),
    ("a { include \"f\" }", "x = { k = 1 }, x = ${?y}, y = ${?x}", r#"{"a":{"x":{"k":1},"y":{"k":1}}}"#),
    ("a { include \"f\", x { t = 5 } }", "x = ${?y}, x = { k = 1 }, y = ${?x}", {
      r#"{"a":{"x":{"k":1,"t":5},"y":{"k":1,"t":5}}}"#
    }),
    ("a.b { include \"f\" }, y = 7", "x = ${?y}, x = { k = 1 }, y = ${?x}", {
      r#"{"a":{"b":{"x":{"k":1},"y":{"k":1}}},"y":7}"#
    }),
    ("x = 9, a { include \"f\" }", "x = ${?y}, x = { k = 1 }, y = ${?x.k}", r#"{"a":{"x":{"k":1},"y":1},"x":9}"#),
    ("x { r = 2 }, a { include \"f\" }", "x = ${?y}, x = { k = 1 }, y = ${?x}", {
      r#"{"a":{"x":{"k":1,"r":2},"y":{"r":2}},"x":{"r":2}}"#
    }),
    ("include \"f\"", "x = ${?y}, x = { k = 1 }, y = ${?x.k}", r#"{"x":{"k":1},"y":1}"#),
  ]);
}

/// The cycle can lead through a path expression into the field that is being evaluated (#3636). Observed on
/// `com.typesafe:config:1.4.9`.
#[test]
fn an_optional_cycle_through_a_path_keeps_the_object_in_its_stack() {
  let included = "x = ${?z}, x = { k = 1 }, y = ${?x}, z = ${?y.k}";
  assert_rows(&[
    ("a { include \"f\" }", included, r#"{"a":{"x":{"k":1},"y":{"k":1},"z":1}}"#),
    ("include \"f\"", included, r#"{"x":{"k":1},"y":{"k":1},"z":1}"#),
  ]);
}

/// `config` 1.4.9 refuses the required form of the same document: nothing stands below `x = ${?y}` when `y` is read
/// for it, and `y` cannot go without a value (`HOCON.md:849-853`, #3636).
#[test]
fn a_required_cycle_beside_the_statement_is_unresolved_although_its_stack_has_an_object() {
  for included in ["x = ${?y}, x = { k = 1 }, y = ${x}", "x = ${?y}, x = { k = 1 }, y = ${x.k}"] {
    let result = resolve("a { include \"f\" }", included);
    assert!(matches!(result, Err(ConfigError::UnresolvedSubstitution { .. })), "{included}: {result:?}");
  }
  assert_rows(&[("a { include \"f\" }", "x = { k = 1 }, x = ${?y}, y = ${x}", {
    r#"{"a":{"x":{"k":1},"y":{"k":1}}}"#
  })]);
}

/// `fallbackToEnvWhenRelativized`.
#[test]
fn the_environment_comes_last_under_the_name_in_the_document() {
  let env = Named(BTreeMap::from([("HOST", "env"), ("a.HOST", "wrong"), ("PORT_0", "p0"), ("PORT_1", "p1")]));
  let load = |root: &str, included: &'static str| {
    let config = parse(root, &[("f", included)]);
    config.resolve_with_env(ResolveOptions::default(), &env).map(|config| config.to_string())
  };
  for (root, included, json) in [
    ("a { include \"f\" }", "h = ${HOST}", r#"{"a":{"h":"env"}}"#),
    ("a { include \"f\" }", "h = ${PORT[]}", r#"{"a":{"h":["p0","p1"]}}"#),
    ("HOST = root, a { include \"f\" }", "h = ${HOST}", r#"{"HOST":"root","a":{"h":"root"}}"#),
    ("a { HOST = here, include \"f\" }", "h = ${HOST}", r#"{"a":{"HOST":"here","h":"here"}}"#),
    ("a { HOST = null, include \"f\" }", "h = ${HOST}", r#"{"a":{"HOST":null,"h":null}}"#),
    ("a { include \"f\" }", "HOST = ${?HOST}c", r#"{"a":{"HOST":"c"}}"#),
  ] {
    assert_eq!(load(root, included), Ok(json.into()), "{root} with {included}");
  }
}

/// `test10DelayedMergeRelativizing`.
#[test]
fn every_layer_of_a_merge_stack_keeps_its_own_place() {
  assert_rows(&[
    (
      "base { z = root }, a { include \"f\" }, b { base { z = other }, include \"f\" }",
      "o = ${base}, o = { w = 2 }, v = ${o.z}",
      concat!(
        r#"{"a":{"o":{"w":2,"z":"root"},"v":"root"},"b":{"base":{"z":"other"},"#,
        r#""o":{"w":2,"z":"other"},"v":"other"},"base":{"z":"root"}}"#
      ),
    ),
    (
      "q { n = 1 }, a { o = ${q}, include \"f\", o = ${q} { m = 3 } }",
      "q { n = 2, l = 4 }, o = ${q}",
      r#"{"a":{"o":{"l":4,"m":3,"n":1},"q":{"l":4,"n":2}},"q":{"n":1}}"#,
    ),
  ]);
}

#[test]
fn a_reference_that_stays_unresolved_can_be_resolved_later() {
  let config = parse("a { include \"f\" }", &[("f", "y = ${x}")]);
  let partial = config.resolve_with(ResolveOptions::default().with_allow_unresolved(true)).expect("partial");
  let Some(ConfigValue::Object(object)) = partial.root().get("a") else {
    panic!("{partial}");
  };
  let Some(ConfigValue::Unresolved(Unresolved::Substitution { path, include_keys, .. })) = object.get("y") else {
    panic!("{partial}");
  };
  assert_eq!((path.render(), *include_keys), ("a.x".to_owned(), 1));
  let fallback = |text: &str| Config::parse_str(text).expect("fallback");
  assert_eq!(
    partial.with_fallback(&fallback("x = root")).resolve().map(|config| config.to_string()),
    Ok(r#"{"a":{"y":"root"},"x":"root"}"#.into())
  );
  assert_ne!(config, parse("a { y = ${a.x} }", &[]), "only the included reference falls back to the root");
}

/// The definition of `a.y` is gone after the first step, so the second one asks the root.
#[test]
fn a_partial_resolve_drops_a_definition_without_a_value() {
  let config = parse("y = 5, a { include \"f\" }", &[("f", "y = ${?nowhere}, x = ${y}")]);
  assert!(matches!(config.resolve(), Err(ConfigError::UnresolvedSubstitution { .. })));
  let partial = config.resolve_with(ResolveOptions::default().with_allow_unresolved(true)).expect("partial");
  assert_eq!(partial.resolve().map(|config| config.to_string()), Ok(r#"{"a":{"x":5},"y":5}"#.into()));
}

/// An included value that another field refers to is read at the place of its own statement.
#[test]
fn a_copied_value_keeps_the_place_of_its_statement() {
  assert_rows(&[
    ("c { z = [1] }, a { include \"f\" }, b = ${a}, b.c.t = 1, v = ${b.c.z}", "c { z += 6 }", {
      r#"{"a":{"c":{"z":[6]}},"b":{"c":{"t":1,"z":[6]}},"c":{"z":[1]},"v":[6]}"#
    }),
    ("c { z = [1] }, a { c.z = [2], include \"f\" }, b = ${a}, b.c.t = 1, v = ${b.c.z}", "c { z += 6 }", {
      r#"{"a":{"c":{"z":[2,6]}},"b":{"c":{"t":1,"z":[2,6]}},"c":{"z":[1]},"v":[2,6]}"#
    }),
    ("n = 1, a { include \"f\" }, b = ${a.c}, b = { m = 2 }, n = 3, v = ${b.k}", "c { k = ${n} }", {
      r#"{"a":{"c":{"k":3}},"b":{"k":3,"m":2},"n":3,"v":3}"#
    }),
  ]);
}

/// The field is public, so a caller can build a reference with more keys than its path has.
#[test]
fn a_number_of_keys_that_the_path_does_not_have_is_an_error() {
  let reference = |include_keys: usize| {
    let path = ConfigPath::from_segments(vec!["x".to_owned()]).expect("path");
    let origin = Origin::new("built", 1);
    let value =
      Unresolved::Substitution { path, include_keys, optional: true, list_suffix: false, origin: origin.clone() };
    Config::from_object(ConfigObject::new(BTreeMap::from([("y".to_owned(), ConfigValue::Unresolved(value))]), origin))
  };
  assert_eq!(reference(0).resolve().map(|config| config.to_string()), Ok("{}".into()));
  for include_keys in [1, 2, usize::MAX] {
    let result = reference(include_keys).resolve();
    assert!(matches!(result, Err(ConfigError::BadPath { .. })), "{include_keys}: {result:?}");
  }
}

#[test]
fn a_path_that_gets_too_deep_at_its_place_is_an_error() {
  let place = vec!["a"; 40].join(".");
  let root = ConfigSource::new("root", SourceSyntax::Conf, format!("{place} {{ include \"f\" }}"));
  for text in [format!("y = ${{{place}}}"), format!("{place} += 1")] {
    struct One(String);
    impl IncludeResolver for One {
      fn resolve(&self, _: &IncludeRequest) -> Result<IncludeOutcome, IncludeError> {
        Ok(IncludeOutcome::Found(vec![ConfigSource::new("f", SourceSyntax::Conf, self.0.as_str())]))
      }
    }
    match Config::parse_source(&root, &One(text), IncludeOptions::default()) {
      | Err(ConfigError::Parse { origin, .. }) => assert_eq!(origin.description(), "f"),
      | other => panic!("{other:?}"),
    }
  }
}

/// The object being resolved, the concatenation that leads back to it, or both stand in the included document (#3668).
#[test]
fn an_included_reference_to_an_object_being_resolved_is_missing() {
  let (reader, joined) = ("a = {include \"f\"}, b = {y = 1} ${?a}", "b = {y = 1} ${?a}");
  assert_rows(&[
    (reader, "x = 1, z = ${?b.x}", r#"{"a":{"x":1},"b":{"y":1}}"#),
    (reader, "x = 1, z = ${?b.y}", r#"{"a":{"x":1,"z":1},"b":{"y":1}}"#),
    ("a = {x = 1, z = ${?b.x}}, include \"f\"", joined, r#"{"a":{"x":1},"b":{"y":1}}"#),
    ("a = {include \"f\"}", "p = {x = 1, z = ${?q.x}}, q = {y = 1} ${?p}", r#"{"a":{"p":{"x":1},"q":{"y":1}}}"#),
  ]);
  for (root, included) in [
    ("a = {include \"f\"}", "p = {x = 1, z = ${?q.y}}, q = {y = 1} ${p}"),
    ("a = {x = 1, z = ${?b.y}}, include \"f\"", "b = {y = 1} ${a}"),
  ] {
    let refused = resolve(root, included);
    assert!(matches!(refused, Err(ConfigError::Cycle { .. })), "{root} with {included}: {refused:?}");
  }
}
