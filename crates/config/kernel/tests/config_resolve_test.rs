// SPDX-License-Identifier: Apache-2.0

//! CFG-10 substitution resolution conformance tests covering all 46 inventory cases (#1013).

use std::collections::BTreeMap;

use fraktor_config_kernel::{
  resolve::ResolveOptions,
  value::{ConcatPart, ConfigValue, Unresolved},
  Config, ConfigError,
};

fn resolve(input: &str) -> Config {
  Config::parse_str(input).expect("parse").resolve().expect("resolve")
}

fn resolve_err(input: &str) -> ConfigError {
  Config::parse_str(input).expect("parse").resolve().expect_err("expected resolve error")
}

fn resolve_partially(input: &str) -> Config {
  let options = ResolveOptions::default().with_allow_unresolved(true);
  Config::parse_str(input).expect("parse").resolve_with(options).expect("partial resolve")
}

// ConfigSubstitutionTest: resolveTrivialKey, resolveTrivialPath, resolveInt, resolveBool,
// resolveNull, resolveString, resolveDouble, resolveObject, chainSubstitutions,
// substitutionsLookForward.
#[test]
fn resolve_scalars_paths_objects_chains_and_forward_references() {
  let c = resolve(
    r#"
    trivial_ref = ${trivial}
    trivial = 42
    nested.path.val = 99
    from_path = ${nested.path.val}
    i = 7
    i_ref = ${i}
    b = true
    b_ref = ${b}
    n = null
    n_ref = ${n}
    s = "hello"
    s_ref = ${s}
    d = 3.5
    d_ref = ${d}
    obj = { x = 1, y = "two" }
    obj_ref = ${obj}
    chain1 = ${chain2}
    chain2 = ${chain3}
    chain3 = "end"
    "#,
  );
  assert_eq!(c.get_int("trivial_ref").unwrap(), 42);
  assert_eq!(c.get_int("from_path").unwrap(), 99);
  assert_eq!(c.get_int("i_ref").unwrap(), 7);
  assert!(c.get_bool("b_ref").unwrap());
  assert!(c.get_is_null("n_ref").unwrap());
  assert_eq!(c.get_string("s_ref").unwrap(), "hello");
  assert_eq!(c.get_double("d_ref").unwrap(), 3.5);
  assert_eq!(c.get_int("obj_ref.x").unwrap(), 1);
  assert_eq!(c.get_string("obj_ref.y").unwrap(), "two");
  assert_eq!(c.get_string("chain1").unwrap(), "end");
  assert_eq!(c.get_string("chain2").unwrap(), "end");
}

// ConfigSubstitutionTest: resolveIntInString, resolveNullInString, resolveBoolInString,
// resolveStringInString, resolveDoubleInString, resolveMissingInString.
#[test]
fn resolve_substitutions_inside_string_concatenations() {
  let c = resolve(
    r#"
    i = 42
    n = null
    b = false
    s = "world"
    d = 2.5
    s_i = "v="${i}"!"
    s_n = "v="${n}"!"
    s_b = "v="${b}"!"
    s_s = "hello "${s}"!"
    s_d = "v="${d}"!"
    s_opt = "a"${?missing}"b"
    "#,
  );
  assert_eq!(c.get_string("s_i").unwrap(), "v=42!");
  assert_eq!(c.get_string("s_n").unwrap(), "v=null!");
  assert_eq!(c.get_string("s_b").unwrap(), "v=false!");
  assert_eq!(c.get_string("s_s").unwrap(), "hello world!");
  assert_eq!(c.get_string("s_d").unwrap(), "v=2.5!");
  assert_eq!(c.get_string("s_opt").unwrap(), "ab");

  let err = resolve_err(r#"bad = "prefix"${missing}"suffix""#);
  assert!(matches!(err, ConfigError::UnresolvedSubstitution { ref path, .. } if path == "missing"), "err={err:?}");
}

// Exact digits outside the `i64` range survive resolution, both alone and inside a concatenation.
#[test]
fn resolution_keeps_exact_digits_of_integers_outside_the_i64_range() {
  let c = resolve(
    r#"
    big = 18446744073709551616
    ref = ${big}
    text = "n="${big}" end"
    list = [${big}, -9223372036854775809]
    "#,
  );
  assert_eq!(c.get_value("ref").unwrap(), c.get_value("big").unwrap());
  assert_eq!(c.get_string("ref").unwrap(), "18446744073709551616");
  assert_eq!(c.get_string("text").unwrap(), "n=18446744073709551616 end");
  assert_eq!(c.get_string_list("list").unwrap(), ["18446744073709551616", "-9223372036854775809"]);

  let digits = "9".repeat(200);
  let long = Config::parse_str(&format!("big = {digits}\nref = ${{big}}")).expect("parse");
  let err = long.resolve_with(ResolveOptions::default().with_max_bytes(64)).unwrap_err();
  assert!(matches!(err, ConfigError::ExpansionExceeded { .. }), "{err:?}");
}

// ConfigSubstitutionTest: resolveMissingThrows, missingInArray, missingInObject.
#[test]
fn resolve_missing_required_substitutions_fail_naming_path() {
  let err1 = resolve_err("a = ${missing.key}");
  assert!(
    matches!(err1, ConfigError::UnresolvedSubstitution { ref path, .. } if path == "missing.key"),
    "err1={err1:?}"
  );

  let err2 = resolve_err("arr = [1, ${nope}, 3]");
  assert!(matches!(err2, ConfigError::UnresolvedSubstitution { ref path, .. } if path == "nope"), "err2={err2:?}");

  let err3 = resolve_err("obj = { inner = ${absent} }");
  assert!(matches!(err3, ConfigError::UnresolvedSubstitution { ref path, .. } if path == "absent"), "err3={err3:?}");
}

// ConfigSubstitutionTest: throwOnIncrediblyTrivialCycle, throwOnTwoKeyCycle, throwOnCycles,
// throwOnFourKeyCycle, throwOnOptionalReferenceToNonOptionalCycle.
#[test]
fn resolve_required_cycles_report_chain() {
  let trivial = resolve_err("a = ${a}");
  assert!(matches!(trivial, ConfigError::Cycle { ref chain } if chain == &["a", "a"]), "trivial={trivial:?}");

  let two = resolve_err("a = ${b}\nb = ${a}");
  assert!(
    matches!(two, ConfigError::Cycle { ref chain } if chain.len() == 3 && chain.first() == chain.last()),
    "two={two:?}"
  );

  let three = resolve_err("a = ${b}\nb = ${c}\nc = ${a}");
  assert!(
    matches!(three, ConfigError::Cycle { ref chain } if chain.len() == 4 && chain.first() == chain.last()),
    "three={three:?}"
  );

  let four = resolve_err("a = ${b}\nb = ${c}\nc = ${d}\nd = ${a}");
  assert!(
    matches!(four, ConfigError::Cycle { ref chain } if chain.len() == 5 && chain.first() == chain.last()),
    "four={four:?}"
  );

  let opt_to_req_cycle = resolve_err("a = ${b}\nb = ${a}\nc = ${?a}");
  assert!(
    matches!(opt_to_req_cycle, ConfigError::Cycle { ref chain } if chain.len() == 3 && !chain.iter().any(|k| k == "c")),
    "opt_to_req_cycle={opt_to_req_cycle:?}"
  );
}

// ConfigSubstitutionTest: optionalLinkCyclesActLikeUndefined.
#[test]
fn optional_link_cycles_act_like_undefined() {
  let both_opt = resolve("a = ${?b}\nb = ${?a}\nkeep = 1");
  assert!(!both_opt.has_path("a").unwrap());
  assert!(!both_opt.has_path("b").unwrap());
  assert_eq!(both_opt.get_int("keep").unwrap(), 1);

  let mixed = resolve_err("a = ${b}\nb = ${?a}");
  assert!(
    matches!(mixed, ConfigError::UnresolvedSubstitution { ref path, .. } if path == "b"),
    "optional link in cycle should act as undefined, not Cycle: {mixed:?}"
  );
}

/// Renames the keys `a`, `b` and `c` of `template` in all six ways. Fields are resolved in the
/// order of their names, so every renaming enters the cycle at another place.
fn renamed_keys(template: &str) -> Vec<String> {
  ["abc", "acb", "bac", "bca", "cab", "cba"]
    .iter()
    .map(|names| {
      let rename = |c: char| "abc".find(c).map_or(c, |index| names.as_bytes()[index] as char);
      template.chars().map(rename).collect()
    })
    .collect()
}

// HOCON.md:714-717 and HOCON.md:851-853: a cycle is a missing value for its optional link, so what
// remains is a required substitution without a value.
#[test]
fn a_path_lookup_through_an_optional_link_of_a_cycle_is_unresolved_for_every_key_order() {
  for template in [
    "a = ${?b}\nb = ${c.k}\nc = ${a.c}",
    "a = ${b}\nb = ${?c.k}\nc = ${a.c}",
    "a = ${b}\nb = ${c.k}\nc = ${?a.c}",
    "a = ${?b}\nb = ${?c.k}\nc = ${a.c}",
    "a = ${b.k}\nb = ${?c}\nc = ${b}",
    "a = {} ${?b}\nb = ${c.k}\nc = ${a.c}",
  ] {
    for doc in renamed_keys(template) {
      let err = resolve_err(&doc);
      assert!(matches!(err, ConfigError::UnresolvedSubstitution { .. }), "doc={doc:?} err={err:?}");
    }
  }
}

#[test]
fn cycles_of_optional_links_only_leave_no_field_for_every_key_order() {
  for template in ["a = ${?b}\nb = ${?a}", "a = ${?b}\nb = ${?c}\nc = ${?a}", "a = ${?b}\nb = ${?c.k}\nc = ${?a.c}"] {
    for doc in renamed_keys(template) {
      assert!(resolve(&doc).root().entries().is_empty(), "doc={doc:?}");
    }
  }
}

// An optional reference that leads into a cycle of required links is no link of that cycle.
#[test]
fn cycles_of_required_links_only_stay_cycles_for_every_key_order() {
  for template in [
    "a = ${b}\nb = ${a}",
    "a = ${b}\nb = ${c.k}\nc = ${a.c}",
    "a = ${?b.k}\nb = ${c}\nc = ${b}",
    "a = ${?b.k}\nb = ${b}",
  ] {
    for doc in renamed_keys(template) {
      let err = resolve_err(&doc);
      assert!(matches!(err, ConfigError::Cycle { .. }), "doc={doc:?} err={err:?}");
    }
  }
}

// HOCON.md:630-634 and HOCON.md:847-850: the dropped link uncovers the value below it.
#[test]
fn an_optional_link_dropped_from_a_cycle_uncovers_the_earlier_value() {
  for doc in renamed_keys("a = { c = { k = { z = 1 } } }\na = ${?b}\nb = ${c.k}\nc = ${a.c}") {
    let resolved = resolve(&doc);
    for key in ["a", "b", "c"] {
      let rendered = resolved.get_value(key).unwrap().render_json();
      assert!(rendered.contains(r#""z":1"#), "doc={doc:?} {key}={rendered}");
    }
  }
}

// ConfigSubstitutionTest: avoidSideEffectCycles, ignoreHiddenUndefinedSubst,
// objectDoesNotHideUndefinedSubst, ignoreHiddenCircularSubst, complexResolve.
#[test]
fn side_effect_cycles_hidden_substitutions_and_complex_resolve() {
  let no_cycle = resolve("a = { x = 1, y = ${a.x} }\nb = ${a}");
  assert_eq!(no_cycle.get_int("a.y").unwrap(), 1);
  assert_eq!(no_cycle.get_int("b.y").unwrap(), 1);

  let hidden_undef = resolve("a = ${missing}\na = 42");
  assert_eq!(hidden_undef.get_int("a").unwrap(), 42);

  let hidden_cycle = resolve("a = ${a}\na = 7");
  assert_eq!(hidden_cycle.get_int("a").unwrap(), 7);

  let obj_keeps_undef = resolve_err("a = { x = ${missing} }\na = { y = 42 }");
  assert!(
    matches!(obj_keeps_undef, ConfigError::UnresolvedSubstitution { ref path, .. } if path == "missing"),
    "obj_keeps_undef={obj_keeps_undef:?}"
  );

  let complex = resolve(
    r#"
    base = { host = "localhost", port = 8080 }
    alias = ${base}
    url = "http://"${alias.host}":"${alias.port}
    items = [${alias.host}, ${?absent}, ${base.port}]
    gone = ${?absent}
    "#,
  );
  assert_eq!(complex.get_string("url").unwrap(), "http://localhost:8080");
  assert_eq!(complex.get_string_list("items").unwrap(), vec!["localhost", "8080"]);
  assert!(!complex.has_path("gone").unwrap());
}

// ConfigSubstitutionTest: optionalOverrideNotProvided, optionalOverrideProvided,
// optionalOverrideOfObjectNotProvided, optionalOverrideOfObjectProvided,
// optionalVanishesFromArray, optionalUsedInArray.
#[test]
fn optional_overrides_and_optional_array_elements() {
  let not_provided = resolve("a = 42\na = ${?missing}");
  assert_eq!(not_provided.get_int("a").unwrap(), 42);

  let provided = resolve("b = 99\na = 42\na = ${?b}");
  assert_eq!(provided.get_int("a").unwrap(), 99);

  let obj_not_provided = resolve("a = { x = 1 }\na = ${?missing}");
  assert_eq!(obj_not_provided.get_int("a.x").unwrap(), 1);

  let obj_provided_merge = resolve("b = { y = 2 }\na = { x = 1 }\na = ${?b}");
  assert_eq!(obj_provided_merge.get_int("a.x").unwrap(), 1);
  assert_eq!(obj_provided_merge.get_int("a.y").unwrap(), 2);

  let obj_provided_scalar = resolve("b = 5\na = { x = 1 }\na = ${?b}");
  assert_eq!(obj_provided_scalar.get_int("a").unwrap(), 5);

  let arr_vanish = resolve("a = [1, ${?missing}, 2, ${?also_missing}]");
  assert_eq!(arr_vanish.get_int_list("a").unwrap(), vec![1, 2]);

  let arr_used = resolve("v = 10\na = [1, ${?v}, 2]");
  assert_eq!(arr_used.get_int_list("a").unwrap(), vec![1, 10, 2]);
}

// ConfigTest: test02SubstitutionsWithWeirdPaths, isResolvedWorks,
// allowUnresolvedDoesAllowUnresolved, allowUnresolvedDoesAllowUnresolvedArrayElements.
#[test]
fn weird_paths_is_resolved_and_allow_unresolved_options() {
  let weird = resolve(
    r#"
    "a.b"."c d" = "weird-ok"
    ref = ${"a.b"."c d"}
    "#,
  );
  assert_eq!(weird.get_string("ref").unwrap(), "weird-ok");

  let unresolved = Config::parse_str("a = 1\nb = ${a}").unwrap();
  assert!(!unresolved.is_resolved());
  let resolved = unresolved.resolve().unwrap();
  assert!(resolved.is_resolved());

  let allow_opts = ResolveOptions::default().with_allow_unresolved(true);
  let partial = Config::parse_str("a = 1\nb = ${a}\nc = ${missing}").unwrap().resolve_with(allow_opts).unwrap();
  assert!(!partial.is_resolved());
  assert_eq!(partial.get_int("b").unwrap(), 1);
  assert!(matches!(partial.get_int("c"), Err(ConfigError::NotResolved { ref path }) if path == "c"));

  let partial_arr = Config::parse_str("a = 1\nl = [${a}, ${missing}]").unwrap().resolve_with(allow_opts).unwrap();
  assert!(!partial_arr.is_resolved());
  assert!(matches!(partial_arr.get_list("l"), Err(ConfigError::NotResolved { ref path }) if path == "l"));
}

// ConfigValueTest: configReferenceEquality, configConcatenationEquality,
// configDelayedMergeEquality, configDelayedMergeObjectEquality, notResolvedThrown.
// PublicApiTest: canUseSomeValuesWithoutResolving.
#[test]
fn unresolved_value_equality_not_resolved_error_and_partial_reads() {
  let c1 =
    Config::parse_str("r = ${a.b}\no = ${?a.b}\nc = \"x\"${a}\nd = 1\nd = ${?b}\ndo = { k = 1 }\ndo = ${?b}").unwrap();
  let c2 =
    Config::parse_str("r = ${a.b}\no = ${?a.b}\nc = \"x\"${a}\nd = 1\nd = ${?b}\ndo = { k = 1 }\ndo = ${?b}").unwrap();
  let c3 = Config::parse_str("r = ${a.c}\nc = \"y\"${a}\nd = 2\nd = ${?b}").unwrap();

  assert_eq!(c1.root().get("r"), c2.root().get("r"));
  assert_ne!(c1.root().get("r"), c1.root().get("o"));
  assert_ne!(c1.root().get("r"), c3.root().get("r"));
  assert_eq!(c1.root().get("c"), c2.root().get("c"));
  assert_ne!(c1.root().get("c"), c3.root().get("c"));
  assert_eq!(c1.root().get("d"), c2.root().get("d"));
  assert_ne!(c1.root().get("d"), c3.root().get("d"));
  assert_eq!(c1.root().get("do"), c2.root().get("do"));

  let mixed = Config::parse_str("ready = 123\nnested = { ok = \"yes\", pending = ${ready} }\nref = ${ready}").unwrap();
  assert_eq!(mixed.get_int("ready").unwrap(), 123);
  assert_eq!(mixed.get_string("nested.ok").unwrap(), "yes");
  assert!(matches!(mixed.get_int("ref"), Err(ConfigError::NotResolved { ref path }) if path == "ref"));
  assert!(matches!(mixed.get_value("ref"), Err(ConfigError::NotResolved { ref path }) if path == "ref"));
  assert!(matches!(mixed.has_path("ref"), Err(ConfigError::NotResolved { ref path }) if path == "ref"));
  assert!(matches!(
    mixed.get_int("nested.pending"),
    Err(ConfigError::NotResolved { ref path }) if path == "nested.pending"
  ));
}

#[test]
fn expansion_budget_rejects_fan_out_and_step_or_depth_overflow() {
  let fan_out = Config::parse_str(
    r#"
    a = "xxxxxxxx"
    b = ${a}${a}
    c = ${b}${b}
    d = ${c}${c}
    e = ${d}${d}
    "#,
  )
  .unwrap();
  let err_bytes = fan_out.resolve_with(ResolveOptions::default().with_max_bytes(64)).unwrap_err();
  assert!(matches!(err_bytes, ConfigError::ExpansionExceeded { limit: 64 }), "err_bytes={err_bytes:?}");

  let err_steps = fan_out.resolve_with(ResolveOptions::default().with_max_steps(3)).unwrap_err();
  assert!(matches!(err_steps, ConfigError::ExpansionExceeded { limit: 3 }), "err_steps={err_steps:?}");

  let deep = Config::parse_str("a = ${b}\nb = ${c}\nc = ${d}\nd = 1").unwrap();
  let err_depth = deep.resolve_with(ResolveOptions::default().with_max_depth(2)).unwrap_err();
  assert!(matches!(err_depth, ConfigError::ExpansionExceeded { limit: 2 }), "err_depth={err_depth:?}");
}

#[test]
fn whitespace_between_substitutions_counts_only_for_simple_values() {
  let c = resolve(
    r#"
    l1 = [1], l2 = [2, 3]
    o1 = { p = 1, q = 1 }, o2 = { q = 2 }
    s1 = left, s2 = right
    lists = ${l1} ${l2}	[4]
    objects = ${o1} { r = 3 } ${o2}
    strings = ${s1}  ${s2} end
    list_then_omitted = [7] ${?none}
    omitted_then_list = ${?none} [8]
    omitted_between = ${l1} ${?none} ${l2}
    omitted_then_object = ${?none} ${o2}
    text_around_omitted = x ${?none} y
    text_before_omitted = x ${?none}
    text_after_omitted = ${?none} y
    only_gap = ${?none} ${?nothing}
    no_gap = ${?none}${?nothing}
    "#,
  );
  assert_eq!(c.get_int_list("lists").unwrap(), vec![1, 2, 3, 4]);
  assert_eq!(c.get_value("objects").unwrap().render_json(), r#"{"p":1,"q":2,"r":3}"#);
  assert_eq!(c.get_string("strings").unwrap(), "left  right end");
  assert_eq!(c.get_int_list("list_then_omitted").unwrap(), vec![7]);
  assert_eq!(c.get_int_list("omitted_then_list").unwrap(), vec![8]);
  assert_eq!(c.get_int_list("omitted_between").unwrap(), vec![1, 2, 3]);
  assert_eq!(c.get_int("omitted_then_object.q").unwrap(), 2);
  assert_eq!(c.get_string("text_around_omitted").unwrap(), "x  y");
  assert_eq!(c.get_string("text_before_omitted").unwrap(), "x ");
  assert_eq!(c.get_string("text_after_omitted").unwrap(), " y");
  assert_eq!(c.get_string("only_gap").unwrap(), " ");
  assert!(!c.has_path("no_gap").unwrap());
}

#[test]
fn quoted_whitespace_between_list_or_object_substitutions_is_an_error() {
  for (input, actual_left) in [("v = [1]\nk = ${v}\" \"${v}", "list"), ("v = { p = 1 }\nk = ${v} \" \" ${v}", "object")]
  {
    let err = resolve_err(input);
    assert!(
      matches!(err, ConfigError::WrongType { ref path, expected, actual: "string" } if path == "k" && expected == actual_left),
      "{input:?}: {err:?}"
    );
  }
}

#[test]
fn partial_resolution_keeps_the_whitespace_and_omitted_parts_of_a_concatenation() {
  let partial = resolve_partially("have = [1]\nk = ${have} ${?maybe} ${later}");
  let Some(ConfigValue::Unresolved(Unresolved::Concatenation(parts, _))) = partial.root().get("k") else {
    panic!("k must stay a concatenation: {partial:?}");
  };
  assert_eq!(parts.iter().map(ConcatPart::gap).collect::<Vec<_>>(), ["", " ", " "]);
  assert_eq!(parts[0].value().type_name(), "list");

  let done = partial.with_fallback(&Config::parse_str("later = [3], maybe = [2]").unwrap()).resolve().unwrap();
  assert_eq!(done.get_int_list("k").unwrap(), vec![1, 2, 3]);
}

#[test]
fn an_object_that_ignores_fallbacks_drops_unresolved_ones() {
  let base = Config::parse_str("late = { z = 9 }\nk = ${late}").unwrap();
  let closed = Config::parse_str("k = 0\nk = { p = 1 }").unwrap();
  assert_eq!(closed.with_fallback(&base).resolve().unwrap().get_value("k").unwrap().render_json(), r#"{"p":1}"#);

  let open = Config::parse_str("k = { p = 1 }").unwrap();
  let merged = open.with_fallback(&base).resolve().unwrap();
  assert_eq!(merged.get_value("k").unwrap().render_json(), r#"{"p":1,"z":9}"#);

  let same_line = resolve("late = { z = 9 }\nk = { m = ${late} } { m = 0, m { p = 1 } }");
  assert_eq!(same_line.get_value("k").unwrap().render_json(), r#"{"m":{"p":1}}"#);
}

#[test]
fn resolution_keeps_which_objects_ignore_fallbacks() {
  let more = Config::parse_str("k = { z = 9 }").unwrap();

  let resolved = resolve("one = 1\nk = 0\nk = { p = ${one} }");
  assert_eq!(resolved.with_fallback(&more).get_value("k").unwrap().render_json(), r#"{"p":1}"#);

  let below_omitted = Config::parse_str("k = 0\nk = { p = 1 }\nk = ${?none}").unwrap().with_fallback(&more);
  assert_eq!(below_omitted.resolve().unwrap().get_value("k").unwrap().render_json(), r#"{"p":1}"#);

  let hidden_missing = Config::parse_str("k = 0\nk = { p = 1 }\nk = ${?none}")
    .unwrap()
    .with_fallback(&Config::parse_str("k = ${missing}").unwrap());
  assert_eq!(hidden_missing.resolve().unwrap().get_int("k.p").unwrap(), 1);
}

/// An object that has replaced a value merges with nothing below it, and its copy is the same value
/// (`HOCON.md:207-212,228-238`). The published `com.typesafe:config:1.4.9` jar gives this value (#3631).
#[test]
fn a_copy_of_an_object_that_has_replaced_a_value_merges_with_nothing_below() {
  let c = resolve("src = 0\nsrc = { p = 1, n = 0, n { a = 1 } }\nk = { z = 9, n { b = 2 } }\nk = ${src}");
  assert_eq!(c.get_value("k").unwrap().render_json(), r#"{"n":{"a":1},"p":1}"#);
}

#[test]
fn partial_resolution_keeps_every_layer_of_a_delayed_merge() {
  let later = Config::parse_str("late = { m = 2, x = 0 }").unwrap();
  for (input, expected) in [
    ("k = { z = 3 }\nk = ${late}", r#"{"m":2,"x":0,"z":3}"#),
    ("k = { z = 3 }\nk = ${late}\nk = { x = 1 }", r#"{"m":2,"x":1,"z":3}"#),
    ("k = { z = 3 }\nk = ${?none}\nk = ${late}\nk = { x = 1 }", r#"{"m":2,"x":1,"z":3}"#),
    ("k = 5\nk = ${late}\nk = { x = 1 }", r#"{"m":2,"x":1}"#),
    ("one = 1\nk = { z = 3 }\nk = ${late}\nk = { x = ${one} }", r#"{"m":2,"x":1,"z":3}"#),
  ] {
    let partial = resolve_partially(input);
    assert!(!partial.is_resolved(), "{input:?}");
    let done = partial.with_fallback(&later).resolve().unwrap();
    assert_eq!(done.get_value("k").unwrap().render_json(), expected, "{input:?}");
  }
}

#[test]
fn a_value_keeps_its_unresolved_fallback_until_resolution() {
  let doc = |text: &str| Config::parse_str(text).unwrap();
  let (open, closed) = (doc("k = { p = 1 }"), doc("k = 0\nk = { p = 1 }"));
  let unresolved = doc("k = ${late}");
  let fallback = unresolved.root().get("k").unwrap();

  assert_eq!(open.root().get("k").unwrap().with_fallback(fallback).type_name(), "unresolved");
  assert_eq!(closed.root().get("k").unwrap().with_fallback(fallback).render_json(), r#"{"p":1}"#);
}

#[test]
fn partial_resolution_keeps_a_reference_below_an_unresolved_substitution_as_written() {
  let partial = resolve_partially("a = ${missing}\nb = ${a.x.y}\nc = ${?a.x.z}");
  for (key, written, is_optional) in [("b", "a.x.y", false), ("c", "a.x.z", true)] {
    let Some(ConfigValue::Unresolved(Unresolved::Substitution { path, optional, .. })) = partial.root().get(key) else {
      panic!("{key} must stay a substitution: {partial:?}");
    };
    assert_eq!((path.render().as_str(), *optional), (written, is_optional));
  }

  let done = partial.with_fallback(&Config::parse_str("missing.x.y = 1").unwrap()).resolve().unwrap();
  assert_eq!(done.get_int("b").unwrap(), 1);
  assert!(!done.has_path("c").unwrap());
}

#[test]
fn partial_resolution_keeps_a_reference_into_merge_layers_with_an_unresolved_one() {
  let partial = resolve_partially("a = { x = { p = 1 } }\na = ${missing}\nb = ${a.x}");
  let done = partial.with_fallback(&Config::parse_str("missing.x.q = 2").unwrap()).resolve().unwrap();
  assert_eq!(done.get_value("b").unwrap().render_json(), r#"{"p":1,"q":2}"#);
}

#[test]
fn partial_resolution_accepts_paths_whose_joined_length_exceeds_the_depth_limit() {
  let absent = vec!["m"; 40].join(".");
  let below = vec!["x"; 40].join(".");
  let partial = resolve_partially(&format!("a = ${{{absent}}}\nb = ${{a.{below}}}"));
  assert!(!partial.is_resolved());
  assert!(matches!(partial.get_int("b"), Err(ConfigError::NotResolved { ref path }) if path == "b"));
}

// HOCON.md:714-717: the dropped link leaves a missing value. A lookup below a key stays as written.
// A reference to a whole key takes over what that key holds, so its path is one of the document too.
#[test]
fn partial_resolution_keeps_references_into_a_cycle_with_an_optional_link_as_written() {
  for template in [
    "a = ${?b}\nb = ${c.k}\nc = ${a.c}",
    "a = ${b}\nb = ${?c.k}\nc = ${a.c}",
    "a = ${b}\nb = ${c.k}\nc = ${?a.c}",
    "a = ${?b}\nb = ${?c.k}\nc = ${a.c}",
  ] {
    for doc in renamed_keys(template) {
      let written = references(&Config::parse_str(&doc).unwrap());
      let partial = resolve_partially(&doc);
      let kept = references(&partial);
      assert!(!kept.is_empty(), "doc={doc:?}");
      assert_eq!(kept.len(), partial.root().entries().len(), "doc={doc:?} {partial:?}");
      for (key, (path, is_optional)) in &written {
        match kept.get(key) {
          | None => assert!(is_optional, "doc={doc:?} {key} is gone: {partial:?}"),
          | Some(reference) if path.contains('.') => {
            assert_eq!(reference, &(path.clone(), *is_optional), "doc={doc:?}")
          },
          | Some((path, _)) => assert!(written.values().any(|(known, _)| known == path), "doc={doc:?} {key}={path}"),
        }
      }
    }
  }
}

/// The path of every field that is a substitution, and whether that substitution is optional.
fn references(config: &Config) -> BTreeMap<String, (String, bool)> {
  let entries = config.root().entries().iter();
  entries
    .filter_map(|(key, value)| match value {
      | ConfigValue::Unresolved(Unresolved::Substitution { path, optional, .. }) => {
        Some((key.clone(), (path.render(), *optional)))
      },
      | _ => None,
    })
    .collect()
}
