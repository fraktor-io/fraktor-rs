// SPDX-License-Identifier: Apache-2.0

//! CFG-10 substitution resolution conformance tests covering all 46 inventory cases (#1013).

use fraktor_config_kernel::{resolve::ResolveOptions, Config, ConfigError};

fn resolve(input: &str) -> Config {
  Config::parse_str(input).expect("parse").resolve().expect("resolve")
}

fn resolve_err(input: &str) -> ConfigError {
  Config::parse_str(input).expect("parse").resolve().expect_err("expected resolve error")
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
