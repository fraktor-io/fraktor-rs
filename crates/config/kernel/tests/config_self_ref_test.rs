// SPDX-License-Identifier: Apache-2.0

//! Self-referential substitution resolution conformance tests covering all 42 CFG-12 inventory
//! cases (#1015).

use fraktor_config_kernel::{resolve::ResolveOptions, Config, ConfigError};

fn resolve(hocon: &str) -> Config {
  Config::parse_str(hocon).expect("parse").resolve().expect("resolve")
}

fn resolve_err(hocon: &str) -> ConfigError {
  Config::parse_str(hocon).expect("parse").resolve().expect_err("expected resolve error")
}

/// The two layers as duplicate definitions of one document, and as a programmatic fallback merge.
fn parsed_and_merged(prior: &str, definition: &str) -> [Config; 2] {
  let document = Config::parse_str(&format!("{prior}\n{definition}")).expect("parse");
  let fallback = Config::parse_str(prior).expect("parse prior");
  [document, Config::parse_str(definition).expect("parse definition").with_fallback(&fallback)]
}

// ConfigSubstitutionTest (3): substSelfReference, substSelfReferenceUndefined,
// substSelfReferenceOptional.
#[test]
fn direct_self_reference_defined_undefined_and_optional() {
  // substSelfReference
  let defined = resolve("a = 1\na = ${a}");
  assert_eq!(defined.get_int("a").unwrap(), 1);

  // Also via programmatic with_fallback
  let base = Config::parse_str("a = 7").unwrap();
  let top = Config::parse_str("a = ${a}").unwrap();
  assert_eq!(top.with_fallback(&base).resolve().unwrap().get_int("a").unwrap(), 7);

  // substSelfReferenceUndefined
  let undef = resolve_err("a = ${a}");
  assert!(matches!(undef, ConfigError::Cycle { .. } | ConfigError::UnresolvedSubstitution { .. }), "undef={undef:?}");

  // substSelfReferenceOptional
  let opt_absent = resolve("a = ${?a}\nkeep = 1");
  assert!(!opt_absent.has_path("a").unwrap());
  assert_eq!(opt_absent.get_int("keep").unwrap(), 1);

  let opt_present = resolve("a = 5\na = ${?a}");
  assert_eq!(opt_present.get_int("a").unwrap(), 5);
}

// ConfigSubstitutionTest (5): substSelfReferenceAlongPath, substSelfReferenceAlongLongerPath,
// substSelfReferenceAlongPathMoreComplex, substSelfReferenceAlongAPath,
// substSelfReferenceAlongAPathInsideObject.
#[test]
fn self_reference_along_nested_paths() {
  // substSelfReferenceAlongPath
  let along = resolve("a = { b = 1 }\na = ${a} { b = ${a.b} }");
  assert_eq!(along.get_int("a.b").unwrap(), 1);

  let along_val = resolve("a = { b = 1 }\na = ${a.b}");
  assert_eq!(along_val.get_int("a").unwrap(), 1);

  // substSelfReferenceAlongLongerPath
  let longer = resolve("a.b.c = 1\na.b.c = ${a.b.c}");
  assert_eq!(longer.get_int("a.b.c").unwrap(), 1);

  let longer_nested = resolve("a = { b = { c = 2 } }\na = ${a.b.c}");
  assert_eq!(longer_nested.get_int("a").unwrap(), 2);

  // substSelfReferenceAlongPathMoreComplex
  let complex = resolve(
    r#"
    a = { b = { c = 1, d = 2 } }
    a = ${a} { b = { c = ${a.b.c}, e = 3 } }
    "#,
  );
  assert_eq!(complex.get_int("a.b.c").unwrap(), 1);
  assert_eq!(complex.get_int("a.b.d").unwrap(), 2);
  assert_eq!(complex.get_int("a.b.e").unwrap(), 3);

  // substSelfReferenceAlongPathMoreComplex: a substitution that is the definition itself reads the
  // layers below, also along a path that a later layer overrides (HOCON.md, `foo : ${foo.a}`).
  let overridden = resolve("s = { t = { u = 7 } }\ns = ${s.t}\ns = { t = 8 }\nfrom_s = ${s.u}\nlast_t = ${s.t}");
  assert_eq!(overridden.get_value("s").unwrap().render_json(), r#"{"t":8,"u":7}"#);
  assert_eq!(overridden.get_int("from_s").unwrap(), 7);
  assert_eq!(overridden.get_int("last_t").unwrap(), 8);

  // What it finds there is the content of an object again, so that content looks forward.
  let forward_again = resolve("s = { n = 1, t = { u = ${s.n} } }\ns = ${s.t}\ns = { n = 2 }\nfrom_s = ${s.u}");
  assert_eq!(forward_again.get_int("s.u").unwrap(), 2);
  assert_eq!(forward_again.get_int("from_s").unwrap(), 2);

  let repeated = resolve("s = { t = { t = { u = 7 } } }\ns = ${s.t}\ns = ${s.t}\nfrom_s = ${s.u}");
  assert_eq!(repeated.get_int("s.u").unwrap(), 7);
  assert_eq!(repeated.get_int("from_s").unwrap(), 7);

  // substSelfReferenceAlongAPath
  let dotted = resolve("a.b = 1\na = { b = ${a.b} }");
  assert_eq!(dotted.get_int("a.b").unwrap(), 1);

  // substSelfReferenceAlongAPathInsideObject: a path inside an object looks forward.
  let forward = resolve("s = { t = { u = 7 } }\ns = { v = ${s.t} }\ns = { t = 8 }");
  assert_eq!(forward.get_int("s.v").unwrap(), 8);

  let inside_obj = resolve("a = {\n  b = 1\n  b = ${a.b}\n}");
  assert_eq!(inside_obj.get_int("a.b").unwrap(), 1);
}

// ConfigSubstitutionTest (3): substSelfReferenceIndirect, substSelfReferenceDoubleIndirect,
// substSelfReferenceIndirectStackCycle.
#[test]
fn indirect_self_references_and_indirect_stack_cycle() {
  // substSelfReferenceIndirect (both key orders to verify no memo leakage)
  let ind1 = resolve("a = 1\nb = ${a}\na = ${b}");
  assert_eq!(ind1.get_int("a").unwrap(), 1);
  assert_eq!(ind1.get_int("b").unwrap(), 1);

  let ind2 = resolve("x = ${y}\ny = 1\ny = ${x}");
  assert_eq!(ind2.get_int("x").unwrap(), 1);
  assert_eq!(ind2.get_int("y").unwrap(), 1);

  // substSelfReferenceDoubleIndirect
  let dbl = resolve("a = 42\nb = ${a}\nc = ${b}\na = ${c}");
  assert_eq!(dbl.get_int("a").unwrap(), 42);
  assert_eq!(dbl.get_int("b").unwrap(), 42);
  assert_eq!(dbl.get_int("c").unwrap(), 42);

  // substSelfReferenceIndirectStackCycle
  let cyc = resolve_err("a = ${b}\nb = ${a}\na = ${b}");
  assert!(matches!(cyc, ConfigError::Cycle { .. }), "cyc={cyc:?}");
}

// ConfigSubstitutionTest (2): substSelfReferenceObject, substSelfReferenceObjectAlongPath.
#[test]
fn self_reference_on_objects_and_object_paths() {
  // substSelfReferenceObject
  let obj = resolve("a = { x = 1 }\na = ${a} { y = 2 }");
  assert_eq!(obj.get_int("a.x").unwrap(), 1);
  assert_eq!(obj.get_int("a.y").unwrap(), 2);

  // Forward reference into a self-referential object
  let fwd = resolve("aa = ${z.x}\nab = ${z.y}\nz = { x = 1 }\nz = ${z} { y = 2 }");
  assert_eq!(fwd.get_int("aa").unwrap(), 1);
  assert_eq!(fwd.get_int("ab").unwrap(), 2);

  // substSelfReferenceObjectAlongPath
  let obj_path = resolve("a.b = { x = 1 }\na.b = ${a.b} { y = 2 }");
  assert_eq!(obj_path.get_int("a.b.x").unwrap(), 1);
  assert_eq!(obj_path.get_int("a.b.y").unwrap(), 2);
}

// ConfigSubstitutionTest (6): substSelfReferenceInConcat, substSelfReferenceIndirectInConcat,
// substOptionalSelfReferenceInConcat, substOptionalIndirectSelfReferenceInConcat,
// substTwoOptionalSelfReferencesInConcat, substTwoOptionalSelfReferencesInConcatWithPriorValue.
#[test]
fn self_references_in_concatenations() {
  // substSelfReferenceInConcat
  let path_cfg = resolve("path = \"/usr/bin\"\npath = ${path}\":/bin\"");
  assert_eq!(path_cfg.get_string("path").unwrap(), "/usr/bin:/bin");

  // substSelfReferenceIndirectInConcat (both key orders)
  let ind_concat = resolve("a = \"foo\"\nb = ${a}\na = ${b}\"bar\"");
  assert_eq!(ind_concat.get_string("a").unwrap(), "foobar");
  assert_eq!(ind_concat.get_string("b").unwrap(), "foobar");

  let ind_concat_rev = resolve("x = ${y}\ny = \"foo\"\ny = ${x}\"bar\"");
  assert_eq!(ind_concat_rev.get_string("x").unwrap(), "foobar");
  assert_eq!(ind_concat_rev.get_string("y").unwrap(), "foobar");

  // substOptionalSelfReferenceInConcat
  let opt_concat_no_prior = resolve("a = ${?a}\"bar\"");
  assert_eq!(opt_concat_no_prior.get_string("a").unwrap(), "bar");
  let opt_concat_prior = resolve("a = \"foo\"\na = ${?a}\"bar\"");
  assert_eq!(opt_concat_prior.get_string("a").unwrap(), "foobar");

  // substOptionalIndirectSelfReferenceInConcat
  let opt_ind_no_prior = resolve("b = ${?a}\na = ${?b}\"bar\"");
  assert_eq!(opt_ind_no_prior.get_string("a").unwrap(), "bar");
  assert_eq!(opt_ind_no_prior.get_string("b").unwrap(), "bar");
  let opt_ind_prior = resolve("a = \"foo\"\nb = ${?a}\na = ${?b}\"bar\"");
  assert_eq!(opt_ind_prior.get_string("a").unwrap(), "foobar");
  assert_eq!(opt_ind_prior.get_string("b").unwrap(), "foobar");

  // substTwoOptionalSelfReferencesInConcat
  let two_opt_absent = resolve("a = ${?a}${?a}\nkeep = 1");
  assert!(!two_opt_absent.has_path("a").unwrap());
  assert_eq!(two_opt_absent.get_int("keep").unwrap(), 1);
  let two_opt_mid = resolve("a = ${?a}\"x\"${?a}");
  assert_eq!(two_opt_mid.get_string("a").unwrap(), "x");

  // substTwoOptionalSelfReferencesInConcatWithPriorValue
  let two_opt_prior = resolve("a = \"foo\"\na = ${?a}${?a}");
  assert_eq!(two_opt_prior.get_string("a").unwrap(), "foofoo");
  let two_opt_sep = resolve("a = \"foo\"\na = ${?a}\"-\"${?a}");
  assert_eq!(two_opt_sep.get_string("a").unwrap(), "foo-foo");
}

// ConfigSubstitutionTest (7): substSelfReferenceMiddleOfStack,
// substSelfReferenceObjectMiddleOfStack, substOptionalSelfReferenceMiddleOfStack,
// substSelfReferenceBottomOfStack, substOptionalSelfReferenceBottomOfStack,
// substSelfReferenceTopOfStack, substOptionalSelfReferenceTopOfStack.
#[test]
fn self_reference_at_top_middle_and_bottom_of_merge_stack() {
  // substSelfReferenceMiddleOfStack
  let mid_hidden = resolve("a = 1\na = ${a}\na = 2");
  assert_eq!(mid_hidden.get_int("a").unwrap(), 2);

  let mid_obj_concat = resolve("a = { x = 1 }\na = ${a} { y = 2 }\na = { z = 3 }");
  assert_eq!(mid_obj_concat.get_int("a.x").unwrap(), 1);
  assert_eq!(mid_obj_concat.get_int("a.y").unwrap(), 2);
  assert_eq!(mid_obj_concat.get_int("a.z").unwrap(), 3);

  // substSelfReferenceObjectMiddleOfStack
  let mid_obj = resolve("a = { x = 1 }\na = ${a}\na = { y = 2 }");
  assert_eq!(mid_obj.get_int("a.x").unwrap(), 1);
  assert_eq!(mid_obj.get_int("a.y").unwrap(), 2);

  // substOptionalSelfReferenceMiddleOfStack
  let mid_opt = resolve("a = { x = 1 }\na = ${?a}\na = { y = 2 }");
  assert_eq!(mid_opt.get_int("a.x").unwrap(), 1);
  assert_eq!(mid_opt.get_int("a.y").unwrap(), 2);

  let mid_opt_missing = resolve("a = ${?missing}\na = ${?a}\na = { y = 2 }");
  assert_eq!(mid_opt_missing.get_int("a.y").unwrap(), 2);

  // substSelfReferenceBottomOfStack
  let bot_err = resolve_err("a = ${a}\na = { y = 2 }");
  assert!(
    matches!(bot_err, ConfigError::Cycle { .. } | ConfigError::UnresolvedSubstitution { .. }),
    "bot_err={bot_err:?}"
  );

  // substOptionalSelfReferenceBottomOfStack
  let bot_opt = resolve("a = ${?a}\na = { y = 2 }");
  assert_eq!(bot_opt.get_int("a.y").unwrap(), 2);

  // substSelfReferenceTopOfStack
  let top = resolve("a = { x = 1 }\na = { y = 2 }\na = ${a}");
  assert_eq!(top.get_int("a.x").unwrap(), 1);
  assert_eq!(top.get_int("a.y").unwrap(), 2);

  // substOptionalSelfReferenceTopOfStack
  let top_opt = resolve("a = { x = 1 }\na = { y = 2 }\na = ${?a}");
  assert_eq!(top_opt.get_int("a.x").unwrap(), 1);
  assert_eq!(top_opt.get_int("a.y").unwrap(), 2);
}

// ConfigSubstitutionTest (6): substInChildFieldNotASelfReference1..5,
// mutuallyReferringNotASelfReference.
#[test]
fn child_field_and_mutually_referring_substitutions_are_not_self_references() {
  // substInChildFieldNotASelfReference1: sibling reference inside merged object
  let c1 = resolve("a = { b = 1 }\na = { c = ${a.b} }");
  assert_eq!(c1.get_int("a.b").unwrap(), 1);
  assert_eq!(c1.get_int("a.c").unwrap(), 1);

  // substInChildFieldNotASelfReference2: earlier child references later overridden sibling
  let c2 = resolve("a = { b = 1, c = ${a.b} }\na = { b = 2 }");
  assert_eq!(c2.get_int("a.b").unwrap(), 2);
  assert_eq!(c2.get_int("a.c").unwrap(), 2);

  // substInChildFieldNotASelfReference3: later child references later overridden sibling
  let c3 = resolve("a = { b = 1 }\na = { b = 2, c = ${a.b} }");
  assert_eq!(c3.get_int("a.b").unwrap(), 2);
  assert_eq!(c3.get_int("a.c").unwrap(), 2);

  // substInChildFieldNotASelfReference4: child inside self-concatenated object sees final sibling
  let c4 = resolve("a = { b = 1 }\na = ${a} { b = 2, c = ${a.b} }");
  assert_eq!(c4.get_int("a.b").unwrap(), 2);
  assert_eq!(c4.get_int("a.c").unwrap(), 2);

  // substInChildFieldNotASelfReference5: child field referring to its own enclosing merged object is a cycle
  let c5 = resolve_err("a = { x = 1 }\na = { y = ${a} }");
  assert!(matches!(c5, ConfigError::Cycle { .. }), "c5={c5:?}");

  // mutuallyReferringNotASelfReference: two objects referencing each other's distinct fields
  let mutual = resolve("a = { x = 1, y = ${b.x} }\nb = { x = 2, y = ${a.x} }");
  assert_eq!(mutual.get_int("a.y").unwrap(), 2);
  assert_eq!(mutual.get_int("b.y").unwrap(), 1);
}

// ConfigSubstitutionTest (5): substSelfReferenceMultipleTimes,
// substSelfReferenceInConcatMultipleTimes, substSelfReferenceInArray, substSelfReferenceInObject,
// selfReferentialObjectNotAffectedByOverriding.
#[test]
fn repeated_self_references_and_containers_that_never_look_backward() {
  // substSelfReferenceMultipleTimes
  let multi = resolve("a = 1\na = ${a}\na = ${a}\na = ${a}");
  assert_eq!(multi.get_int("a").unwrap(), 1);

  // substSelfReferenceInConcatMultipleTimes
  let multi_concat = resolve("a = \"x\"\na = ${a}\"y\"\na = ${a}\"z\"");
  assert_eq!(multi_concat.get_string("a").unwrap(), "xyz");

  // substSelfReferenceInArray and substSelfReferenceInObject: an array or an object is not a
  // self-referential definition, so the prior value does not break the cycle.
  for (prior, container) in [
    ("a = 1", "a = [${a}, 2]"),
    ("a = 1", "a = { x = ${a} }"),
    ("a = 1", "a = [{ x = ${a} }]"),
    ("a = 1", "a = { x = [${a}] }"),
    ("a = [1]", "a = [${a}]"),
    ("a = { y = 1 }", "a = { x = ${a} }"),
    ("a = 1", "a = { x = ${a} }\na = { y = 2 }"),
    // A self-reference above the container reads the container, which is still a cycle.
    ("a = 1", "a = [${a}]\na = ${a} [2]"),
    ("a = 1", "a = { x = ${a} }\na = ${a}"),
    ("a = { y = 1 }", "a = { x = ${a} }\na = ${a} { z = 2 }"),
  ] {
    for config in parsed_and_merged(prior, container) {
      let err = config.resolve().expect_err("a container must not look backward");
      assert!(matches!(err, ConfigError::Cycle { .. }), "prior=`{prior}` container=`{container}` err={err:?}");
    }
  }

  // An optional reference treats that cycle as a missing value.
  for (container, expected) in [("a = [${?a}, 2]", "[2]"), ("a = { x = ${?a}, y = 3 }", r#"{"y":3}"#)] {
    for config in parsed_and_merged("a = 1", container) {
      let resolved = config.resolve().expect("optional cycle");
      assert_eq!(resolved.get_value("a").unwrap().render_json(), expected, "container=`{container}`");
    }
  }

  // The array hides the object below it, so a child path finds nothing there.
  for config in parsed_and_merged("a = { b = 10 }", "a = [${a.b}, 20]") {
    let err = config.resolve().expect_err("the array hides `a.b`");
    assert!(matches!(err, ConfigError::UnresolvedSubstitution { ref path, .. } if path == "a.b"), "err={err:?}");
  }

  // selfReferentialObjectNotAffectedByOverriding
  for config in parsed_and_merged("a = 1", "a = { x = 42, y = ${a.x} }") {
    assert_eq!(config.resolve().unwrap().get_value("a").unwrap().render_json(), r#"{"x":42,"y":42}"#);
  }
}

// Inside the merged object `a.b` is a non-object, so `a.b.c` is absent. The reference must not fall
// back to the layer that `b` hides (PR #2984 review).
#[test]
fn child_path_hidden_by_a_non_object_does_not_read_lower_layers() {
  let prior = "a = { b = { c = 1 } }";
  for definition in
    ["a = ${a} { b = 2, x = ${a.b.c} }", "a = ${a} { b = null, x = ${a.b.c} }", "a = ${a} { b = [2], x = [${a.b.c}] }"]
  {
    for config in parsed_and_merged(prior, definition) {
      let err = config.resolve().expect_err("`a.b.c` is hidden");
      assert!(
        matches!(err, ConfigError::UnresolvedSubstitution { ref path, .. } if path == "a.b.c"),
        "definition=`{definition}` err={err:?}"
      );
    }
  }

  let optional = resolve("a = { b = { c = 1 } }\na = ${a} { b = 2, x = ${?a.b.c} }");
  assert_eq!(optional.get_value("a").unwrap().render_json(), r#"{"b":2}"#);

  let visible = resolve("a = { b = { c = 1 } }\na = ${a} { b = { d = 2 }, x = ${a.b.c} }");
  assert_eq!(visible.get_int("a.x").unwrap(), 1);
}

// ConfigSubstitutionTest (5): substitutionHiddenByObjectFromSubstitutionIsNotEvaluated,
// substitutionHiddenByLiteralNonObjectIsNotEvaluated,
// substitutionInsideObjectHiddenByLiteralNonObjectIsNotEvaluated,
// substitutionInsideObjectHiddenByNonObjectFromSubstitutionIsNotEvaluated,
// partiallyShadowedObjectWithInnerDelayedMergeResolves.
#[test]
fn hidden_and_partially_shadowed_substitutions_are_not_evaluated() {
  // substitutionHiddenByObjectFromSubstitutionIsNotEvaluated
  let hidden_by_sub_obj = resolve("b = { x = 1 }\na = { x = ${missing} }\na = ${b}");
  assert_eq!(hidden_by_sub_obj.get_int("a.x").unwrap(), 1);

  // substitutionHiddenByLiteralNonObjectIsNotEvaluated
  let hidden_by_lit = resolve("a = ${missing}\na = 42");
  assert_eq!(hidden_by_lit.get_int("a").unwrap(), 42);

  // substitutionInsideObjectHiddenByLiteralNonObjectIsNotEvaluated
  let inner_hidden_by_lit = resolve("a = { x = ${missing} }\na = 42");
  assert_eq!(inner_hidden_by_lit.get_int("a").unwrap(), 42);

  // substitutionInsideObjectHiddenByNonObjectFromSubstitutionIsNotEvaluated
  let inner_hidden_by_sub = resolve("b = 42\na = { x = ${missing} }\na = ${b}");
  assert_eq!(inner_hidden_by_sub.get_int("a").unwrap(), 42);

  // partiallyShadowedObjectWithInnerDelayedMergeResolves
  let partial_shadow = resolve("b = { x = 1 }\na = { x = ${missing}, y = 2 }\na = ${b}");
  assert_eq!(partial_shadow.get_int("a.x").unwrap(), 1);
  assert_eq!(partial_shadow.get_int("a.y").unwrap(), 2);
}

// The definition is a concatenation and so is self-referential, unlike `a = { x = ${a} }`. The
// whole-path reference inside its object reads the layers below (PR #2984 review).
#[test]
fn parent_self_reference_inside_merged_concat_object_reads_prior_layers() {
  let direct = resolve("a = { y = 1 }\na = ${a} { x = ${a} }");
  assert_eq!(direct.get_int("a.y").unwrap(), 1);
  assert_eq!(direct.get_int("a.x.y").unwrap(), 1);
  assert!(!direct.has_path("a.x.x").unwrap());

  let nested = resolve("a = { y = 1 }\na = ${a} { b = { x = ${a} } }");
  assert_eq!(nested.get_int("a.b.x.y").unwrap(), 1);

  let in_list = resolve("a = { y = 1 }\na = ${a} { x = [${a.y}, 2], z = ${?a} }");
  assert_eq!(in_list.get_int_list("a.x").unwrap(), vec![1, 2]);
  assert_eq!(in_list.get_int("a.z.y").unwrap(), 1);

  // Each layer reads only the layers below its own definition.
  let stacked = resolve("a = { y = 1 }\na = ${a} { p = ${a} }\na = ${a} { q = ${a} }");
  assert_eq!(stacked.get_int("a.p.y").unwrap(), 1);
  assert_eq!(stacked.get_int("a.q.p.y").unwrap(), 1);
  assert!(!stacked.has_path("a.p.p").unwrap());
  assert!(!stacked.has_path("a.q.q").unwrap());

  // A child path still reads the merged object, next to the whole-path reference.
  let mixed = resolve("a = { b = 1 }\na = ${a} { b = 2, c = ${a.b}, d = ${a} }");
  assert_eq!(mixed.get_int("a.c").unwrap(), 2);
  assert_eq!(mixed.get_int("a.d.b").unwrap(), 1);

  let no_prior = resolve_err("a = ${?a} { x = ${a} }");
  assert!(matches!(no_prior, ConfigError::Cycle { .. }), "no_prior={no_prior:?}");
}

#[test]
fn self_reference_layers_do_not_shrink_the_substitution_depth() {
  // Three active nodes (`a`, `b`, `c`) below two self-referential layers fit a depth of four.
  let within = Config::parse_str("a = 0\na = ${b}\na = ${a}\"y\"\na = ${a}\"z\"\nb = ${c}\nc = \"x\"").expect("parse");
  let resolved = within.resolve_with(ResolveOptions::default().with_max_depth(4)).expect("chain within the depth");
  assert_eq!(resolved.get_string("a").unwrap(), "xyz");
}

#[test]
fn substitution_depth_counts_the_nodes_above_a_self_reference_window() {
  // Six active nodes: `a1`, `a2`, `a3`, `z`, `z1`, `z2`.
  let chain =
    Config::parse_str("a1 = ${a2}\na2 = ${a3}\na3 = ${z}\nz = 0\nz = ${z1}\nz1 = ${z2}\nz2 = 1").expect("parse");
  let exact = chain.resolve_with(ResolveOptions::default().with_max_depth(6)).expect("depth equal to the chain");
  assert_eq!(exact.get_int("a1").unwrap(), 1);
  // Four leaves no node for the window; five leaves one.
  for depth in [4, 5] {
    let err = chain.resolve_with(ResolveOptions::default().with_max_depth(depth)).expect_err("chain beyond the depth");
    assert_eq!(err, ConfigError::ExpansionExceeded { limit: depth as u64 });
  }
}

// `HOCON.md` lines 778-788: a hidden substitution is never evaluated. The layer that holds it may be
// reached through self-references (PR #2984 review).
#[test]
fn fields_hidden_above_a_self_reference_are_not_evaluated() {
  for (hocon, expected) in [
    ("a = { x = ${a.x} }\na = ${?a}\na = { x = 1 } { y = ${a.x} }", r#"{"x":1,"y":1}"#),
    ("a = { x = ${a.x} }\na = ${?a}\na = { x = 1 }", r#"{"x":1}"#),
    // Every layer between the hiding value and the hidden one passes the hidden fields on.
    ("a = { x = ${a.x}, z = 3 }\na = ${a}\na = ${?a}\na = { x = 1 }", r#"{"x":1,"z":3}"#),
    // The hiding value is itself in the middle of the stack that the self-reference reads.
    ("a = { x = ${a.x} }\na = { x = 1 }\na = ${a}\na = { y = 2 }", r#"{"x":1,"y":2}"#),
    // One field is hidden above the self-reference and one in the layers that it reads.
    ("a = { x = ${a.x}, y = ${a.y} }\na = { y = 2 }\na = ${a}\na = { x = 1 }", r#"{"x":1,"y":2}"#),
    // A nested object hides only the fields it has.
    ("a = { x = { p = ${a.x.p}, q = 2 } }\na = ${a}\na = { x = { p = 1 } }", r#"{"x":{"p":1,"q":2}}"#),
    ("a = { x = { p = ${a.x.p} } }\na.x = ${a.x}\na = ${?a}\na = { x = { p = 1 } }", r#"{"x":{"p":1}}"#),
    // The self-reference is a part of a concatenation.
    ("a = { x = ${a.x} }\na = ${?a} { z = 3 }\na = { x = 1 }", r#"{"x":1,"z":3}"#),
    ("a = { x = ${a.x} } ${?missing}\na = { x = 1 }", r#"{"x":1}"#),
    // The self-reference is indirect.
    ("a = { x = ${a.x} }\na = ${b}\na = { x = 1 }\nb = ${a}", r#"{"x":1}"#),
  ] {
    let resolved = Config::parse_str(hocon).expect("parse").resolve();
    let rendered = resolved.map(|config| config.get_value("a").unwrap().render_json());
    assert_eq!(rendered.as_deref(), Ok(expected), "hocon=`{hocon}`");
  }

  // Only definitions of `a` are hidden. The value of another path is read as a whole, so a cycle in it
  // is still a cycle.
  let other_path = resolve_err("a = ${b}\na = { x = 1 }\nb = { x = ${a} }");
  assert!(matches!(other_path, ConfigError::Cycle { .. }), "other_path={other_path:?}");
  let whole = resolve("a = { z = ${?a} }\na = { y = 7 }\na = { z = { z = [1] } }");
  assert_eq!(whole.get_value("a").unwrap().render_json(), r#"{"y":7,"z":{"z":[1]}}"#);
  let shared = resolve("a = { x = ${b} }\na = { x = { p = 1 } } ${?missing}\nb = { p = 2, q = 3, r = ${?missing} }");
  assert_eq!(shared.get_value("a").unwrap().render_json(), r#"{"x":{"p":1,"q":3}}"#);
  assert_eq!(shared.get_value("b").unwrap().render_json(), r#"{"p":2,"q":3}"#);

  // A field that nothing hides is still evaluated.
  let visible = resolve_err("a = { x = ${a.x} }\na = ${?a}\na = { y = 1 }");
  assert!(matches!(visible, ConfigError::Cycle { .. }), "visible={visible:?}");

  // The keys of a hidden list-like object still take part in the concatenation that reads it.
  let list_like = resolve("a = { 0 = 5 }\na = [1] ${?a}\na = { 0 = 1 }");
  assert_eq!(list_like.get_value("a").unwrap().render_json(), r#"{"0":1}"#);
}

// `HOCON.md` lines 714-717: an optional substitution treats a cycle as a missing value, also when it
// reads the layers below a definition (PR #2984 review).
#[test]
fn optional_references_break_cycles_that_pass_through_a_window() {
  for (hocon, a, b) in [
    ("a = ${b}\na = { x = 1 } ${b}\nb = ${?a}\nb = {}", r#"{"x":1}"#, "{}"),
    ("b = ${?a}\nb = {}\na = ${b}\na = { x = 1 } ${b}", r#"{"x":1}"#, "{}"),
    // The optional reference is an element of an array, which never looks backward.
    ("a = ${b}\na = ${b}\nb = [${?a}]\nb = ${b} [1]", "[1]", "[1]"),
  ] {
    let resolved = Config::parse_str(hocon).expect("parse").resolve();
    let config = resolved.unwrap_or_else(|err| panic!("hocon=`{hocon}` err={err:?}"));
    assert_eq!(config.get_value("a").unwrap().render_json(), a, "hocon=`{hocon}`");
    assert_eq!(config.get_value("b").unwrap().render_json(), b, "hocon=`{hocon}`");
  }

  // Earlier definitions that are all missing give nothing to look back to, as if there were none.
  assert_eq!(resolve("a=${?missing}\na=${?b}\"q\"\nb=${a}").root().to_string(), r#"{"a":"q","b":"q"}"#);
  for (definitions, expected) in [
    ("a=${?b}\"q\"\nb=${a}", r#"{"a":"q","b":"q"}"#),
    ("b=${?a}\"q\"\na=${b}", r#"{"a":"q","b":"q"}"#),
    ("a=${?b}\"q\"\nb=${c}\nc=${a}", r#"{"a":"q","b":"q","c":"q"}"#),
    ("a=[${?b}]${?b}\nb=${a}", r#"{"a":[],"b":[]}"#),
  ] {
    assert_eq!(resolve(definitions).root().to_string(), expected, "definitions=`{definitions}`");
    for prior in ["a=${?missing}\nb=${?missing}", "a=${?missing}\na=${?missing}\nb=${?b}", "a=${?a}"] {
      for config in parsed_and_merged(prior, definitions) {
        let resolved = config.resolve().map(|config| config.root().to_string());
        assert_eq!(resolved.as_deref(), Ok(expected), "prior=`{prior}` definitions=`{definitions}`");
      }
    }
  }

  // Without the `?` the same cycle is an error.
  let required = resolve_err("a = ${b}\na = { x = 1 } ${b}\nb = ${a}\nb = {}");
  assert!(matches!(required, ConfigError::Cycle { .. }), "required={required:?}");

  let missing_prior = resolve_err("a=${?missing}\na=${b}\"q\"\nb=${a}");
  assert!(matches!(missing_prior, ConfigError::Cycle { .. }), "missing_prior={missing_prior:?}");

  // An optional reference to a cycle that it is not a part of fails as well.
  for hocon in [
    "a=${?missing}\na=${b}\nb=${a}\nc=${?b}",
    "a = ${c}\na = ${?b}\"z\"\nb = ${a}\nc = ${a}",
    "a = { y = 1 }\na = ${?b}\nb = ${c}\nc = ${b}",
  ] {
    let outside = resolve_err(hocon);
    assert!(matches!(outside, ConfigError::Cycle { .. }), "hocon=`{hocon}` outside={outside:?}");
  }
}

// `HOCON.md` lines 714-717: the parent reference leads back to the field that holds it, so the
// optional substitution is missing and the earlier field value remains (PR #2984 review).
#[test]
fn optional_parent_references_inside_a_window_keep_the_earlier_field() {
  for (prior, definition, expected) in [
    ("a = { x = 1 }", "a = { x = ${?a} }", r#"{"x":1}"#),
    ("a = { x = { y = 1 } }", "a = { x = { y = ${?a} } }", r#"{"x":{"y":1}}"#),
    ("a = { x = { y = 1 } }", "a = { x = ${?a} { z = 2 } }", r#"{"x":{"y":1,"z":2}}"#),
    // Another field lies between the two, and the reference is read first from outside.
    ("a = { x = 1 }", "a = { x = ${?b} }\nb = ${?a}", r#"{"x":1}"#),
    ("a = { x = 1 }", "a = { x = ${?a} }\n0 = ${?a.x}", r#"{"x":1}"#),
    // The parent reference is the lower layer, and an upper one reads it.
    ("a = { x = ${?a} }", "a = { x = ${?a.x} }", "{}"),
  ] {
    for config in parsed_and_merged(prior, definition) {
      let resolved = config.resolve().unwrap_or_else(|err| panic!("definition=`{definition}` err={err:?}"));
      assert_eq!(resolved.get_value("a").unwrap().render_json(), expected, "definition=`{definition}`");
    }
  }

  // Without the `?` the same cycle is an error that names it.
  for config in parsed_and_merged("a = { x = 1 }", "a = { x = ${a} }") {
    let err = config.resolve().expect_err("required cycle through the parent");
    assert_eq!(err, ConfigError::Cycle { chain: vec!["a.x".to_string(), "a".to_string(), "a.x".to_string()] });
  }
}

// `HOCON.md` lines 784-806: one occurrence of a substitution has one result, so both fields get the
// same value, whichever is resolved first (PR #2984 review).
#[test]
fn mutual_references_with_earlier_values_resolve_to_the_same_value() {
  for (hocon, left, right, expected) in [
    ("a = 1\nb = 2\na = ${b}\nb = ${a}", "a", "b", "1"),
    ("a = 1\nb = 2\na = ${?b}\nb = ${?a}", "a", "b", "1"),
    // `0` is resolved first, and reads `b` before `a`.
    ("0 = [${b}, ${a}]\na = 1\nb = 2\na = ${b}\nb = ${a}", "a", "b", "2"),
    ("a = { v = 1 }\nb = { v = 2, w = 3 }\na = ${b}\nb = ${a}", "a", "b", r#"{"v":1,"w":3}"#),
    // A later definition of `a` hides a part of the substitution.
    ("a = { v = 1 }\nb = { v = 2 }\na = ${b}\na = { z = 1 }\nb = ${a}", "a", "b", r#"{"v":1,"z":1}"#),
    // The two fields are resolved inside the window of the object around them.
    ("o = { p = 1, q = 2 }\no = ${o} { p = ${o.q}, q = ${o.p} }", "o.p", "o.q", "1"),
    (
      "o = { p = { v = 1 }, q = { v = 2, w = 3 } }\no = ${o} { p = ${o.q}, q = ${o.p} }",
      "o.p",
      "o.q",
      r#"{"v":1,"w":3}"#,
    ),
  ] {
    let resolved = resolve(hocon);
    assert_eq!(resolved.get_value(left).unwrap().render_json(), expected, "{left} of hocon=`{hocon}`");
    assert_eq!(resolved.get_value(right).unwrap().render_json(), expected, "{right} of hocon=`{hocon}`");
  }

  let three = resolve("a = 1\nb = 2\nc = 3\na = ${b}\nb = ${c}\nc = ${a}");
  assert_eq!(three.root().to_string(), r#"{"a":1,"b":1,"c":1}"#);

  // Equal definitions on one line are still different occurrences, with different layers below.
  let repeated = resolve("a = { x = { x = { k = 1 } } }, a = ${a.x}, a = ${a.x}, b = ${a.k}");
  assert_eq!(repeated.get_value("a").unwrap().render_json(), r#"{"k":1,"x":{"k":1,"x":{"k":1}}}"#);
}

// `HOCON.md` lines 784-806: the optional reference is missing, because it leads back to the field that
// reads `b`. That completes `b`, so the field and `b` have one value (PR #2984 review).
#[test]
fn a_target_completed_by_a_broken_cycle_keeps_its_value() {
  for (hocon, expected) in [
    ("a={x=${b}}\nb=[${?a}]", r#"{"a":{"x":[]},"b":[]}"#),
    ("a={x=${b}}\nb=${?a} { z = 4 }", r#"{"a":{"x":{"z":4}},"b":{"z":4}}"#),
    ("a={x=${b}}\nb=${c}\nc=[${?a}]", r#"{"a":{"x":[]},"b":[],"c":[]}"#),
    // `b` is resolved while the window of `a.x` is open, but does not look into it.
    ("a={x=1}\na={x=${b}}\nb=[${?a}]", r#"{"a":{"x":[]},"b":[]}"#),
    ("a={x=1}\na={x=${b}}\nb=[0]\nb=[${?a}]", r#"{"a":{"x":[]},"b":[]}"#),
    // The root reaches `b` first, and `a.x` completes it on the way.
    ("a={x=1}\na={x=${c}}\nb=[${?a}]\nc=${b}", r#"{"a":{"x":[]},"b":[],"c":[]}"#),
    ("0=[${?a}]\na={x=1}\na={x=${0}}", r#"{"0":[],"a":{"x":[]}}"#),
    ("0={p=[${?a}]}\na={x=1}\na={x=${0}}", r#"{"0":{"p":[]},"a":{"x":{"p":[]}}}"#),
    // A child path reads the completed object.
    ("a={x=1}\na={x=${b}}\nb={p=[${?b}]}\nc=${b.p}", r#"{"a":{"x":{"p":[]}},"b":{"p":[]},"c":[]}"#),
    // It does so also when `b.p` had another result before `b` was completed.
    (
      "a={x=1}\na={x=${b}, y=[${?b.p}]}\nb=${?c}\nc={p=[${?a.y}]}\nd=${b.p}",
      r#"{"a":{"x":{"p":[[[]]]},"y":[[]]},"b":{"p":[[[]]]},"c":{"p":[[[]]]},"d":[[[]]]}"#,
    ),
    // `b` looks into a window of `a` that shows no earlier definition, so the reference is missing there
    // too. It does not matter which field is resolved first.
    ("a=${b}\na=${?a}\nb=[${?a}]", r#"{"a":[],"b":[]}"#),
    ("b=${a}\nb=${?b}\na=[${?b}]", r#"{"a":[],"b":[]}"#),
    ("a=${b}\na=${?a}\na=${?a}\nb=[${?a}]", r#"{"a":[],"b":[]}"#),
    // The earlier definition has no value either.
    ("a=${?a}\na=${b}\nb=[${?a}]", r#"{"a":[],"b":[]}"#),
    ("a=${?missing}\na=${b}\nb=[${?a}]", r#"{"a":[],"b":[]}"#),
    // Evaluated again, `b` would merge the array with an object and fail.
    ("a=[${?b}]\na=${?a}\nb=${?a}{q=4}", r#"{"a":[{"q":4}],"b":{"q":4}}"#),
  ] {
    assert_eq!(resolve(hocon).root().to_string(), expected, "hocon=`{hocon}`");
  }

  // A target that is itself the missing link has its value outside the cycle.
  let link = resolve("a = ${?b}\"bar\"\nb = ${?a}");
  assert_eq!(link.root().to_string(), r#"{"a":"bar","b":"bar"}"#);
  // A result that looked backward holds only in the window that it read.
  let backward = resolve("a = \"p\"\na = ${b}\"q\"\nb = ${a}\"r\"");
  assert_eq!(backward.root().to_string(), r#"{"a":"prq","b":"prqr"}"#);
  // A field that the completed object lacks is missing.
  let absent = resolve_err("a={x=1}\na={x=${b}}\nb={p=${?a}, q=2}\nc=${b.p}");
  assert!(matches!(absent, ConfigError::UnresolvedSubstitution { ref path, .. } if path == "b.p"), "absent={absent:?}");
}

// `HOCON.md` lines 883-890: a substitution is resolved once, with the result retained. The reference to
// `a` reads its earlier value while `b` is resolved for `a`, and `b` keeps that result (PR #2984
// review).
#[test]
fn a_target_that_read_an_earlier_value_agrees_with_the_field_that_refers_to_it() {
  for (hocon, expected) in [
    ("a=1\na=${b}\nb=[${a}]", r#"{"a":[1],"b":[1]}"#),
    // The root reaches `b` first, under its own name or from another field.
    ("b=1\nb=${a}\na=[${b}]", r#"{"a":[1],"b":[1]}"#),
    ("0=${b}\na=1\na=${b}\nb=[${a}]", r#"{"0":[1],"a":[1],"b":[1]}"#),
    ("a=1\na=${?b}\nb=[${?a}]", r#"{"a":[1],"b":[1]}"#),
    ("a=1\na=${b}\nb={x=${a}}", r#"{"a":{"x":1},"b":{"x":1}}"#),
    ("a=1\na=${c}\nb=[${a}]\nc=${b}", r#"{"a":[1],"b":[1],"c":[1]}"#),
    // The definition of `b` is a concatenation.
    ("a=[0]\na=${b}\nb=${a}[2]", r#"{"a":[0,2],"b":[0,2]}"#),
    ("a=\"p\"\na=${b}\nb=${a}\"r\"", r#"{"a":"pr","b":"pr"}"#),
    ("a=[0]\na=${b}\na=${a}\nb=${a}[2]", r#"{"a":[0,2],"b":[0,2]}"#),
    // `a` adds to `b`, or a later definition does.
    ("a=1\na=${b}[5]\nb=[${a}]", r#"{"a":[1,5],"b":[1]}"#),
    ("a={v=1}\na=${b}\na={z=1}\nb={x=${a}}", r#"{"a":{"v":1,"x":{"v":1},"z":1},"b":{"x":{"v":1}}}"#),
    // The earlier value is itself a substitution, which the second reference reads again.
    ("a=${q}\na=${b}\nb=[${a}, ${a}]\nq=1", r#"{"a":[1,1],"b":[1,1],"q":1}"#),
  ] {
    let resolved = Config::parse_str(hocon).expect("parse").resolve().map(|config| config.root().to_string());
    assert_eq!(resolved.as_deref(), Ok(expected), "hocon=`{hocon}`");
  }
}

// `HOCON.md` lines 799-806 and 847-848: a mere `${b}` has the final value of `b`. On the way to it, `a`
// reads the earlier `b` for `c`, and that intermediate value is not the result of `a` (PR #2984 review).
#[test]
fn an_alias_between_a_container_and_an_earlier_value_gets_the_final_value() {
  for (hocon, expected) in [
    ("a=${b}\nb=1\nb=${c}\nc=[${a}]", r#"{"a":[1],"b":[1],"c":[1]}"#),
    // The root reaches `b` or `c` first.
    ("b=1\nb=${c}\nc=[${z}]\nz=${b}", r#"{"b":[1],"c":[1],"z":[1]}"#),
    ("c=[${z}]\ny=1\ny=${c}\nz=${y}", r#"{"c":[1],"y":[1],"z":[1]}"#),
    // More aliases, optional ones, and an object.
    ("a=${b}\nb=1\nb=${c}\nc=[${d}]\nd=${a}", r#"{"a":[1],"b":[1],"c":[1],"d":[1]}"#),
    ("a=${b}\nb=1\nb=${d}\nc=[${a}]\nd=${c}", r#"{"a":[1],"b":[1],"c":[1],"d":[1]}"#),
    ("a=${?b}\nb=1\nb=${?c}\nc=[${?a}]", r#"{"a":[1],"b":[1],"c":[1]}"#),
    ("a=${b}\nb=1\nb=${c}\nc={x=${a}}", r#"{"a":{"x":1},"b":{"x":1},"c":{"x":1}}"#),
    // A concatenation instead of the container.
    ("a=${b}\nb=[1]\nb=${c}\nc=${a}[2]", r#"{"a":[1,2],"b":[1,2],"c":[1,2]}"#),
    // The window of `a` belongs to a concatenation, which is no alias.
    ("a=1\na=${b}[5]\nb=[${x}]\nx=${a}", r#"{"a":[1,5],"b":[1],"x":[1,5]}"#),
  ] {
    let resolved = Config::parse_str(hocon).expect("parse").resolve().map(|config| config.root().to_string());
    assert_eq!(resolved.as_deref(), Ok(expected), "hocon=`{hocon}`");
  }
}

// `HOCON.md` lines 847-853: a mere `${b}` has the final value of `b`. The lower object of `b` lacks `x`
// while `a` is resolved for `b`, because `${?a}` closes the cycle there, so that object is not yet the
// value of `a` (PR #2984 review).
#[test]
fn an_alias_does_not_keep_a_lower_object_that_a_broken_cycle_left_incomplete() {
  for (hocon, expected) in [
    ("a=${b}\nb={x=${?a}}\nb=${?a}", r#"{"a":{},"b":{}}"#),
    // The root reaches `b` first, or more aliases lead to it.
    ("b={x=${?z}}\nb=${?z}\nz=${b}", r#"{"b":{},"z":{}}"#),
    ("a=${c}\nc=${b}\nb={x=${?a}}\nb=${?a}", r#"{"a":{},"b":{},"c":{}}"#),
    ("a=${b}\nb={x=${?a}}\nb=${?c}\nc=${?a}", r#"{"a":{},"b":{},"c":{}}"#),
    // The lower object has another field, or stands behind an empty one or a substitution.
    ("a=${b}\nb={x=${?a}, y=1}\nb=${?a}", r#"{"a":{"y":1},"b":{"y":1}}"#),
    ("a=${b}\nb={x=${?a}}\nb={}\nb=${?a}", r#"{"a":{},"b":{}}"#),
    ("a=${b}\nb=${c}\nb=${?a}\nc={x=${?a}}", r#"{"a":{},"b":{},"c":{}}"#),
    // The fields of another object.
    ("o={a=${o.b}, b={x=${?o.a}}}\no.b=${?o.a}", r#"{"o":{"a":{},"b":{}}}"#),
    // `b` is a concatenation, so it keeps the value that it got from the earlier `a`.
    ("a=[0]\na=${b}\na=${a}\nb=${a}[2]", r#"{"a":[0,2],"b":[0,2]}"#),
    ("a={0=1}\na=${b}\nb=${a}[2]", r#"{"a":[1,2],"b":[1,2]}"#),
    ("a={0=1, y=${?b}}\na=${b}\nb=${a}[2]", r#"{"a":[1,2],"b":[1,2]}"#),
  ] {
    let resolved = Config::parse_str(hocon).expect("parse").resolve().map(|config| config.root().to_string());
    assert_eq!(resolved.as_deref(), Ok(expected), "hocon=`{hocon}`");
  }
}

// `HOCON.md` lines 847-853 and 883-890: a mere `${b}` has the final value of `b`. The array of `c` looks
// back at the earlier `b=${a}`, which the later `b=${c}` hides, so the value of that definition is not
// the value of `a` (PR #2984 review).
#[test]
fn an_alias_does_not_keep_the_value_of_an_earlier_alias_definition() {
  for (hocon, expected) in [
    ("a=${b}\nb=1\nb=${a}\nb=${c}\nc=[${b}]", r#"{"a":[1],"b":[1],"c":[1]}"#),
    // The root reaches `b` first.
    ("b=1\nb=${z}\nb=${c}\nc=[${b}]\nz=${b}", r#"{"b":[1],"c":[1],"z":[1]}"#),
    // More aliases lead to the target, to the container, or back to `b`.
    ("a=${d}\nd=${b}\nb=1\nb=${a}\nb=${c}\nc=[${b}]", r#"{"a":[1],"b":[1],"c":[1],"d":[1]}"#),
    ("a=${b}\nb=1\nb=${a}\nb=${d}\nd=${c}\nc=[${b}]", r#"{"a":[1],"b":[1],"c":[1],"d":[1]}"#),
    ("a=${b}\nb=1\nb=${a}\nb=${c}\nc=[${d}]\nd=0\nd=${b}", r#"{"a":[1],"b":[1],"c":[1],"d":[1]}"#),
    ("a=${b}\nb=1\nb=${a}\nb=${b}\nb=${c}\nc=[${b}]", r#"{"a":[1],"b":[1],"c":[1]}"#),
    ("a=${b}\nb=1\nb=${a}\nb=${c}\nc=[{v=${b}}, [${a}]]", r#"{"a":[{"v":1},[1]],"b":[{"v":1},[1]],"c":[{"v":1},[1]]}"#),
    // An object, a concatenation, or an optional reference instead of the array.
    ("a=${b}\nb=1\nb=${a}\nb=${c}\nc={x=${b}}", r#"{"a":{"x":1},"b":{"x":1},"c":{"x":1}}"#),
    ("a=${b}\nb=1\nb=${a}\nb=${c}\nc=${b}x", r#"{"a":"1x","b":"1x","c":"1x"}"#),
    ("a=${b}\nb=[0]\nb=${a}\nb=${c}\nc=${b}[2]", r#"{"a":[0,2],"b":[0,2],"c":[0,2]}"#),
    ("a=${?b}\nb=1\nb=${?a}\nb=${?c}\nc=[${?b}]", r#"{"a":[1],"b":[1],"c":[1]}"#),
    // The fields of one object, and a window of the object around the field.
    ("p.a=${p.b}\np.b=1\np.b=${p.a}\np.b=${c}\nc=[${p.b}]", r#"{"c":[1],"p":{"a":[1],"b":[1]}}"#),
    ("c={b=[${p}]}\np.b=1\np.b=${z}\np=${c}\nz=${p.b}", r#"{"c":{"b":[{"b":1}]},"p":{"b":[{"b":1}]},"z":[{"b":1}]}"#),
    // `a` has an earlier value of its own.
    ("a=0\na=${b}\nb=1\nb=${a}\nb=${c}\nc=[${b}]", r#"{"a":[0],"b":[0],"c":[0]}"#),
    // Mere substitutions alone lead back, so the earlier value is the final one.
    ("a=${b}\nb=1\nb=${a}\nb=${b}", r#"{"a":1,"b":1}"#),
    ("a=${b}\nb=1\nb=${a}\nb=${c}\nc=${b}", r#"{"a":1,"b":1,"c":1}"#),
  ] {
    let resolved = Config::parse_str(hocon).expect("parse").resolve().map(|config| config.root().to_string());
    assert_eq!(resolved.as_deref(), Ok(expected), "hocon=`{hocon}`");
  }

  // An array never looks back at an earlier definition of its own field.
  let cycle = Config::parse_str("a=${b}\nb=1\nb=${a}\nb=[${b}]").expect("parse").resolve();
  assert!(matches!(cycle, Err(ConfigError::Cycle { .. })));
}

// `HOCON.md` lines 784-806 and 847-848: an object is merged with the earlier definitions of its field.
// The earlier `b` reaches `c` through `a`, and `c` adds `z` to it, so `a` has `z` as well.
#[test]
fn an_alias_does_not_miss_the_fields_that_another_alias_merges() {
  for (hocon, expected) in [
    ("a=${b}\nb={y=1}\nb=${c}\nc={z=1}\nc=${a}", r#"{"a":{"y":1,"z":1},"b":{"y":1,"z":1},"c":{"y":1,"z":1}}"#),
    // The root reaches `b` first, or `a` has the earlier definition.
    ("b={y=1}\nb=${c}\nc={z=1}\nc=${x}\nx=${b}", r#"{"b":{"y":1,"z":1},"c":{"y":1,"z":1},"x":{"y":1,"z":1}}"#),
    ("a={k=1}\na=${c}\nc={m=1}\nc=${b}\nb=${a}", r#"{"a":{"k":1,"m":1},"b":{"k":1,"m":1},"c":{"k":1,"m":1}}"#),
    // Two aliases on the way merge, or the earlier definition of `c` is a substitution or optional.
    (
      "a=${b}\nb={y=1}\nb=${d}\nd={w=1}\nd=${c}\nc={z=1}\nc=${a}",
      r#"{"a":{"w":1,"y":1,"z":1},"b":{"w":1,"y":1,"z":1},"c":{"w":1,"y":1,"z":1},"d":{"w":1,"y":1,"z":1}}"#,
    ),
    (
      "a=${b}\nb={x=1}\nb=${c}\nc=${q}\nc=${a}\nq={z=1}",
      r#"{"a":{"x":1,"z":1},"b":{"x":1,"z":1},"c":{"x":1,"z":1},"q":{"z":1}}"#,
    ),
    ("a=${?b}\nb={y=1}\nb=${?c}\nc={z=1}\nc=${?a}", r#"{"a":{"y":1,"z":1},"b":{"y":1,"z":1},"c":{"y":1,"z":1}}"#),
    // A simple value merges with nothing, and nothing merges below one.
    ("a=${b}\nb=1\nb=${c}\nc={z=1}\nc=${a}", r#"{"a":1,"b":1,"c":1}"#),
    ("a=${b}\nb={y=1}\nb=${c}\nc=2\nc=${a}", r#"{"a":{"y":1},"b":{"y":1},"c":{"y":1}}"#),
    // Both fields have an earlier object.
    ("a={k=1}\na=${b}\nb={y=1}\nb=${a}", r#"{"a":{"k":1,"y":1},"b":{"k":1,"y":1}}"#),
  ] {
    let resolved = Config::parse_str(hocon).expect("parse").resolve().map(|config| config.root().to_string());
    assert_eq!(resolved.as_deref(), Ok(expected), "hocon=`{hocon}`");
  }
}

// `HOCON.md` lines 847-848: a substitution has the final value of its path. The merge stack of `z` has
// nothing to do with `a` and `b`, so a reference inside it reads their completed values (PR #2984
// review).
#[test]
fn completed_targets_are_reused_inside_unrelated_windows() {
  for (hocon, expected) in [
    ("b=${a}\nb={}\na={x=${?b}}\nz={}\nz={v=${a}} ${?missing}", r#"{"a":{},"b":{},"z":{"v":{}}}"#),
    // The same document without a window around the reference.
    ("b=${a}\nb={}\na={x=${?b}}\nz={v=${a}}", r#"{"a":{},"b":{},"z":{"v":{}}}"#),
    // The reference is a layer or an array element of the unrelated stack.
    ("b=${a}\nb={}\na={x=${?b}}\nz={}\nz=${a}", r#"{"a":{},"b":{},"z":{}}"#),
    ("b=${a}\nb={}\na={x=${?b}}\nz=[]\nz=${z} [${a}]", r#"{"a":{},"b":{},"z":[{}]}"#),
    // The completed object is a field of another object.
    ("o={b=${o.a}, a={x=${?o.b}}}\no.b={}\nz={}\nz={v=${o.a}} ${?missing}", r#"{"o":{"a":{},"b":{}},"z":{"v":{}}}"#),
    // `a` reads a field of `z` from inside an object there, which looks forward as everywhere else.
    (
      "b=${a}\nb={}\na={x=${?b}, y=${?z.k}}\nz={k=1}\nz={v=${a}} ${?missing}",
      r#"{"a":{"y":1},"b":{"y":1},"z":{"k":1,"v":{"y":1}}}"#,
    ),
    // Evaluated again, `c` would merge an array with an object and fail.
    ("a=[${?c}]\nc=${?a} {y=2}\nz={}\nz={v=${?c}} ${?missing}", r#"{"a":[{"y":2}],"c":{"y":2},"z":{"v":{"y":2}}}"#),
  ] {
    assert_eq!(resolve(hocon).root().to_string(), expected, "hocon=`{hocon}`");
  }

  // The window of the merged field changes `a`, so `a` is evaluated again there. The reference to `a`
  // inside it is still a cycle, and does not read the completed `a`.
  for (hocon, expected) in [
    ("c={x=1}\na=${?b.x}\na={y=${?a}}\nb=${?a}\nb={x=1}", r#"{"a":{},"b":{"x":1},"c":{"x":1}}"#),
    ("c=${?a}\na=${?a}\na={x=${?a}}\nc={}\na=${?c.x}", r#"{"a":{},"c":{}}"#),
    ("c=${?b}\nb={x=${?b}}\nb=${?c.x}\nc=${?b}", r#"{"b":{},"c":{}}"#),
  ] {
    assert_eq!(resolve(hocon).root().to_string(), expected, "hocon=`{hocon}`");
  }

  // `b` reads `a`, so the window of `a` decides, although `b` is completed first.
  let related = resolve("0=${b}\na=\"p\"\na=${b}\"q\"\nb=${a}\"r\"");
  let fields = ["a", "b"].map(|path| related.get_string(path).unwrap());
  assert_eq!(fields, ["prq", "prqr"]);
}
