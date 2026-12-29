// SPDX-License-Identifier: Apache-2.0

//! CFG-11 conformance tests covering all 50 inventory cases for substitutions inside merge stacks
//! and concatenations (#1014).

use fraktor_config_kernel::{Config, ConfigError};

fn resolve(input: &str) -> Config {
  Config::parse_str(input).expect("parse").resolve().expect("resolve")
}

fn resolve_err(input: &str) -> ConfigError {
  Config::parse_str(input).expect("parse").resolve().expect_err("expected resolve error")
}

// ConcatenationTest (6): noSubstitutionsStringConcat, trivialStringConcat,
// twoSubstitutionsStringConcat, stringConcatCannotSpanLines,
// noObjectsSubstitutedInStringConcat, noArraysSubstitutedInStringConcat.
#[test]
fn string_concatenation_with_substitutions_and_type_errors() {
  let c = resolve(
    r#"
    plain = foo bar baz
    num = 42
    other = 43
    triv = "prefix "${num}
    two = ${num}"-"${other}
    "#,
  );
  assert_eq!(c.get_string("plain").unwrap(), "foo bar baz");
  assert_eq!(c.get_string("triv").unwrap(), "prefix 42");
  assert_eq!(c.get_string("two").unwrap(), "42-43");

  // stringConcatCannotSpanLines: newline terminates value concatenation
  let across_lines = Config::parse_str("a = \"foo\"\n\"bar\"");
  assert!(matches!(across_lines, Err(ConfigError::Parse { .. })), "across_lines={across_lines:?}");

  // noObjectsSubstitutedInStringConcat
  let obj_in_str = resolve_err("o = { x = 1 }\nbad = \"hello \"${o}");
  assert!(
    matches!(obj_in_str, ConfigError::WrongType { ref path, expected: "string", actual: "object" } if path == "bad"),
    "obj_in_str={obj_in_str:?}"
  );

  // noArraysSubstitutedInStringConcat
  let arr_in_str = resolve_err("a = [1, 2]\nbad = \"hello \"${a}");
  assert!(
    matches!(arr_in_str, ConfigError::WrongType { ref path, expected: "string", actual: "list" } if path == "bad"),
    "arr_in_str={arr_in_str:?}"
  );
}

// ConcatenationTest (5): listConcatWithSubstitutions, objectConcatWithSubstitutions,
// arrayConcatenationAsPartOfDelayedMerge, arrayConcatenationInDoubleNestedDelayedMerge2,
// arrayConcatenationInTripleNestedDelayedMerge.
#[test]
fn list_and_object_concatenations_including_nested_delayed_merges() {
  let c = resolve(
    r#"
    l1 = [1, 2]
    l2 = [3, 4]
    lists = ${l1} ${l2} [5]
    o1 = { a = 1, b = 1 }
    o2 = { b = 2, c = 3 }
    objs = ${o1} ${o2} { c = 30, d = 4 }

    # arrayConcatenationAsPartOfDelayedMerge
    dm_base = { arr = [1, 2] }
    dm = ${dm_base}
    dm = { arr = [3] ${l2} }

    # arrayConcatenationInDoubleNestedDelayedMerge2
    d1 = { items = [1] }
    d2 = ${d1}
    d2 = { items = ${d1.items} [2] }
    d3 = ${d2}
    d3 = { items = ${d2.items} [3] }

    # arrayConcatenationInTripleNestedDelayedMerge
    t1 = { v = [10] }
    t2 = ${t1}
    t2 = { v = ${t1.v} [20] }
    t3 = ${t2}
    t3 = { v = ${t2.v} [30] }
    t4 = ${t3}
    t4 = { v = ${t3.v} [40] }
    "#,
  );
  assert_eq!(c.get_int_list("lists").unwrap(), vec![1, 2, 3, 4, 5]);
  assert_eq!(c.get_value("objs").unwrap().render_json(), r#"{"a":1,"b":2,"c":30,"d":4}"#);
  assert_eq!(c.get_int_list("dm.arr").unwrap(), vec![3, 3, 4]);
  assert_eq!(c.get_int_list("d3.items").unwrap(), vec![1, 2, 3]);
  assert_eq!(c.get_int_list("t4.v").unwrap(), vec![10, 20, 30, 40]);
}

// ConcatenationTest (11): concatUndefinedSubstitutionWithString,
// concatDefinedOptionalSubstitutionWithString, concatUndefinedSubstitutionWithArray,
// concatDefinedOptionalSubstitutionWithArray, concatUndefinedSubstitutionWithObject,
// concatDefinedOptionalSubstitutionWithObject, concatTwoUndefinedSubstitutions,
// concatSeveralUndefinedSubstitutions, concatTwoUndefinedSubstitutionsWithASpace,
// concatTwoDefinedSubstitutionsWithASpace, concatTwoUndefinedSubstitutionsWithEmptyString.
#[test]
fn optional_substitutions_inside_concatenations() {
  let c = resolve(
    r#"
    s = "bar"
    a = [3, 4]
    o = { y = 2 }
    x = "hello"
    y = "world"

    undef_str = "foo"${?missing}
    def_str = "foo"${?s}
    undef_arr = [1, 2] ${?missing}
    def_arr = [1, 2] ${?a}
    undef_obj = { x = 1 } ${?missing}
    def_obj = { x = 1 } ${?o}
    two_undef = ${?m1}${?m2}
    several_undef = ${?m1}${?m2}${?m3}${?m4}
    two_undef_space = ${?m1} ${?m2}
    two_def_space = ${?x} ${?y}
    two_undef_empty = ${?m1}""${?m2}
    "#,
  );
  assert_eq!(c.get_string("undef_str").unwrap(), "foo");
  assert_eq!(c.get_string("def_str").unwrap(), "foobar");
  assert_eq!(c.get_int_list("undef_arr").unwrap(), vec![1, 2]);
  assert_eq!(c.get_int_list("def_arr").unwrap(), vec![1, 2, 3, 4]);
  assert_eq!(c.get_value("undef_obj").unwrap().render_json(), r#"{"x":1}"#);
  assert_eq!(c.get_value("def_obj").unwrap().render_json(), r#"{"x":1,"y":2}"#);
  assert!(!c.has_path("two_undef").unwrap());
  assert!(!c.has_path("several_undef").unwrap());
  assert_eq!(c.get_string("two_undef_space").unwrap(), " ");
  assert_eq!(c.get_string("two_def_space").unwrap(), "hello world");
  assert_eq!(c.get_string("two_undef_empty").unwrap(), "");
}

// ConcatenationTest (5): concatSubstitutionsThatAreObjectsWithNoSpace,
// concatSubstitutionsThatAreObjectsWithSpace, concatSubstitutionsThatAreListsWithSpace,
// concatSubstitutionsThatAreObjectsWithQuotedSpace,
// concatSubstitutionsThatAreListsWithQuotedSpace.
#[test]
fn object_and_list_substitution_concatenation_whitespace_rules() {
  let c = resolve(
    r#"
    o1 = { a = 1 }
    o2 = { b = 2 }
    l1 = [1, 2]
    l2 = [3, 4]
    obj_nospace = ${o1}${o2}
    obj_space = ${o1} ${o2}
    list_space = ${l1} ${l2}
    "#,
  );
  assert_eq!(c.get_value("obj_nospace").unwrap().render_json(), r#"{"a":1,"b":2}"#);
  assert_eq!(c.get_value("obj_space").unwrap().render_json(), r#"{"a":1,"b":2}"#);
  assert_eq!(c.get_int_list("list_space").unwrap(), vec![1, 2, 3, 4]);

  let obj_quoted_space = resolve_err("o1 = { a = 1 }\no2 = { b = 2 }\nk = ${o1} \" \" ${o2}");
  assert!(
    matches!(obj_quoted_space, ConfigError::WrongType { ref path, expected: "object", actual: "string" } if path == "k"),
    "obj_quoted_space={obj_quoted_space:?}"
  );

  let list_quoted_space = resolve_err("l1 = [1]\nl2 = [2]\nk = ${l1} \" \" ${l2}");
  assert!(
    matches!(list_quoted_space, ConfigError::WrongType { ref path, expected: "list", actual: "string" } if path == "k"),
    "list_quoted_space={list_quoted_space:?}"
  );
}

#[test]
fn a_referenced_object_reads_the_final_child_of_the_merged_object() {
  for (document, expected) in [
    ("a = ${b}, a = {x = 1}, b = {y = ${a.x}}", 1),
    ("a = {x = 1}, a = ${b}, a = {x = 3}, b = {x = 2, y = ${a.x}}", 3),
    ("a = ${c}, a = {x = 4}, c = ${b}, b = {y = ${?a.x}}", 4),
  ] {
    let config = resolve(document);
    for path in ["a.x", "a.y", "b.y"] {
      assert_eq!(config.get_int(path).unwrap(), expected, "{document} at {path}");
    }
  }
}

// ConfigSubstitutionTest (6): avoidDelayedMergeObjectResolveProblem1..6.
#[test]
fn avoid_delayed_merge_object_resolve_problems_1_through_6() {
  // Problem 1: top object layer references sibling key in same top layer
  let p1 = resolve("b = { z = 2 }\na = ${b}\na = { x = 1, y = ${a.x} }");
  assert_eq!(p1.get_int("a.x").unwrap(), 1);
  assert_eq!(p1.get_int("a.y").unwrap(), 1);
  assert_eq!(p1.get_int("a.z").unwrap(), 2);

  // Problem 2: top object layer references key coming from fallback substitution
  let p2 = resolve("b = { x = 1 }\na = ${b}\na = { y = ${a.x} }");
  assert_eq!(p2.get_int("a.x").unwrap(), 1);
  assert_eq!(p2.get_int("a.y").unwrap(), 1);

  // Problem 3: top substitution object references key from fallback object of target
  let p3 = resolve("a = { x = 1 }\na = ${b}\nb = { y = ${a.x} }");
  assert_eq!(p3.get_int("a.x").unwrap(), 1);
  assert_eq!(p3.get_int("a.y").unwrap(), 1);
  assert_eq!(p3.get_int("b.y").unwrap(), 1);

  // Problem 4: top substitution object overrides key and references merged path
  let p4 = resolve("a = { x = 1 }\na = ${b}\nb = { x = 2, y = ${a.x} }");
  assert_eq!(p4.get_int("a.x").unwrap(), 2);
  assert_eq!(p4.get_int("a.y").unwrap(), 2);
  assert_eq!(p4.get_int("b.y").unwrap(), 2);

  // Problem 5: deeply nested delayed merge object cross-reference
  let p5 = resolve("a = { n = { x = 10 } }\na = ${b}\nb = { n = { y = ${a.n.x} } }");
  assert_eq!(p5.get_int("a.n.x").unwrap(), 10);
  assert_eq!(p5.get_int("a.n.y").unwrap(), 10);
  assert_eq!(p5.get_int("b.n.y").unwrap(), 10);

  // Problem 6: a concatenation has a value only as a whole, so an operand cannot read an entry of it (#3668)
  let p6 = Config::parse_str("a = ${b} { x = 7 }\nb = { y = ${a.x} }").expect("parse").resolve();
  assert!(matches!(p6, Err(ConfigError::UnresolvedSubstitution { .. })), "{p6:?}");
  let p6 = resolve("a = ${b} { x = 7 }\nb = { y = ${?a.x} }");
  assert_eq!(p6.to_string(), r#"{"a":{"x":7},"b":{}}"#);
}

// ConfigSubstitutionTest (4): fetchKnownValueFromDelayedMergeObject,
// failToFetchFromDelayedMergeObjectNeedsFullResolve, resolveDelayedMergeObjectEmbrace,
// resolvePlainObjectEmbrace.
#[test]
fn delayed_merge_partial_reads_and_embrace_resolution() {
  let unresolved = Config::parse_str("a = ${b}\na = { known = 42, nested = { leaf = \"ok\" } }").unwrap();

  // fetchKnownValueFromDelayedMergeObject
  assert_eq!(unresolved.get_int("a.known").unwrap(), 42);
  assert_eq!(unresolved.get_string("a.nested.leaf").unwrap(), "ok");

  // failToFetchFromDelayedMergeObjectNeedsFullResolve
  assert!(matches!(unresolved.get_int("a.from_b"), Err(ConfigError::NotResolved { ref path }) if path == "a.from_b"));
  assert!(matches!(
    unresolved.get_object("a.nested"),
    Err(ConfigError::NotResolved { ref path }) if path == "a.nested"
  ));

  let subst_on_top = Config::parse_str("a = { known = 42 }\na = ${b}").unwrap();
  assert!(matches!(subst_on_top.get_int("a.known"), Err(ConfigError::NotResolved { ref path }) if path == "a.known"));

  // resolvePlainObjectEmbrace
  let plain = resolve("a = { x = 1, y = ${a.x} }\ncopy = ${a}");
  assert_eq!(plain.get_int("a.y").unwrap(), 1);
  assert_eq!(plain.get_int("copy.y").unwrap(), 1);

  // resolveDelayedMergeObjectEmbrace
  let delayed = resolve("base = { z = 3 }\na = ${base}\na = { x = 1, y = ${a.x}, w = ${a.z} }\ncopy = ${a}");
  assert_eq!(delayed.get_value("a").unwrap().render_json(), r#"{"w":3,"x":1,"y":1,"z":3}"#);
  assert_eq!(delayed.get_value("copy").unwrap().render_json(), r#"{"w":3,"x":1,"y":1,"z":3}"#);
}

// ConfigTest (7): mergeOverrideObjectAndSubstitution, mergeObjectThenSubstitutionThenObject,
// mergeSubstitutionThenObjectThenSubstitution, mergeSubstitutedValues,
// mergeObjectWithSubstituted, mergeHidesCycles, mergeWithObjectInFrontKeepsCycles.
#[test]
fn merge_stacks_with_substitutions_and_cycle_visibility() {
  // mergeOverrideObjectAndSubstitution
  let obj_over_prim_sub = resolve("s = 1\na = ${s}\na = { x = 2 }");
  assert_eq!(obj_over_prim_sub.get_value("a").unwrap().render_json(), r#"{"x":2}"#);
  let prim_sub_over_obj = resolve("s = 1\na = { x = 2 }\na = ${s}");
  assert_eq!(prim_sub_over_obj.get_int("a").unwrap(), 1);

  // mergeObjectThenSubstitutionThenObject
  let obj_sub_obj_merge = resolve("s = { m = 2 }\na = { x = 1 }\na = ${s}\na = { y = 3 }");
  assert_eq!(obj_sub_obj_merge.get_value("a").unwrap().render_json(), r#"{"m":2,"x":1,"y":3}"#);
  let obj_sub_obj_block = resolve("s = 99\na = { x = 1 }\na = ${s}\na = { y = 3 }");
  assert_eq!(obj_sub_obj_block.get_value("a").unwrap().render_json(), r#"{"y":3}"#);

  // mergeSubstitutionThenObjectThenSubstitution
  let sub_obj_sub =
    resolve("s1 = { a = 1, b = 1 }\ns2 = { b = 2, c = 2 }\nk = ${s1}\nk = { b = 10, d = 4 }\nk = ${s2}");
  assert_eq!(sub_obj_sub.get_value("k").unwrap().render_json(), r#"{"a":1,"b":2,"c":2,"d":4}"#);
  let sub_obj_sub_prim = resolve("s1 = { a = 1 }\ns2 = 7\nk = ${s1}\nk = { b = 2 }\nk = ${s2}");
  assert_eq!(sub_obj_sub_prim.get_int("k").unwrap(), 7);

  // mergeSubstitutedValues & mergeObjectWithSubstituted
  let merged_subs = resolve("x = { p = 1, q = 1 }\ny = { q = 2, r = 3 }\na = ${x}\na = ${y}");
  assert_eq!(merged_subs.get_value("a").unwrap().render_json(), r#"{"p":1,"q":2,"r":3}"#);
  let obj_with_sub = Config::parse_str("a = { p = 1 }")
    .unwrap()
    .with_fallback(&Config::parse_str("s = { q = 2 }\na = ${s}").unwrap())
    .resolve()
    .unwrap();
  assert_eq!(obj_with_sub.get_value("a").unwrap().render_json(), r#"{"p":1,"q":2}"#);

  // mergeHidesCycles
  let hides_cycle = resolve("v = 42\na = ${a}\na = ${v}");
  assert_eq!(hides_cycle.get_int("a").unwrap(), 42);

  // mergeWithObjectInFrontKeepsCycles
  let keeps_cycle = resolve_err("a = ${a}\na = { x = 1 }");
  assert!(matches!(keeps_cycle, ConfigError::Cycle { .. }), "keeps_cycle={keeps_cycle:?}");
}

// ConfigTest (6): mergeSeriesOfSubstitutions, mergePrimitiveAndTwoSubstitutions,
// mergeObjectAndTwoSubstitutions, mergeObjectSubstitutionObjectSubstitution,
// testNoMergeAcrossUnresolvedArray, test09DelayedMerge.
#[test]
fn multi_layer_substitution_stacks_unresolved_arrays_and_delayed_merge() {
  // mergeSeriesOfSubstitutions
  let series = resolve(
    r#"
    s1 = { a = 1, b = 1, c = 1 }
    s2 = { b = 2, c = 2 }
    s3 = { c = 3, d = 4 }
    k = ${s1}
    k = ${s2}
    k = ${s3}
    "#,
  );
  assert_eq!(series.get_value("k").unwrap().render_json(), r#"{"a":1,"b":2,"c":3,"d":4}"#);

  // mergePrimitiveAndTwoSubstitutions
  let prim_two = resolve("s1 = { x = 1 }\ns2 = { y = 2 }\na = 0\na = ${s1}\na = ${s2}");
  assert_eq!(prim_two.get_value("a").unwrap().render_json(), r#"{"x":1,"y":2}"#);

  // mergeObjectAndTwoSubstitutions
  let obj_two = resolve("s1 = { y = 2 }\ns2 = { z = 3 }\na = { x = 1 }\na = ${s1}\na = ${s2}");
  assert_eq!(obj_two.get_value("a").unwrap().render_json(), r#"{"x":1,"y":2,"z":3}"#);

  // mergeObjectSubstitutionObjectSubstitution
  let alt = resolve("s1 = { b = 2, c = 2 }\ns2 = { d = 4 }\na = { a = 1, b = 1 }\na = ${s1}\na = { c = 3 }\na = ${s2}");
  assert_eq!(alt.get_value("a").unwrap().render_json(), r#"{"a":1,"b":2,"c":3,"d":4}"#);

  // testNoMergeAcrossUnresolvedArray
  let no_merge_arr = resolve("elem = 9\na = { x = 1 }\na = [${elem}]\na = { y = 2 }");
  assert_eq!(no_merge_arr.get_value("a").unwrap().render_json(), r#"{"y":2}"#);
  let no_merge_sub_arr = resolve("elem = 9\narr = [${elem}]\na = { x = 1 }\na = ${arr}\na = { y = 2 }");
  assert_eq!(no_merge_sub_arr.get_value("a").unwrap().render_json(), r#"{"y":2}"#);

  // test09DelayedMerge
  let delayed_09 = resolve(
    r#"
    base = { a = 1, b = 2, nested = { x = 10 } }
    mid = ${base}
    mid = { b = 20, nested = { y = 20 } }
    top = ${mid}
    top = { c = 30, nested = { z = ${top.nested.x} } }
    "#,
  );
  assert_eq!(
    delayed_09.get_value("top").unwrap().render_json(),
    r#"{"a":1,"b":20,"c":30,"nested":{"x":10,"y":20,"z":10}}"#
  );
}

// Memoization inside object concatenation parts must not leak an earlier part's field value into
// a later part at the same key.
#[test]
fn object_concatenation_does_not_leak_memo_between_parts() {
  let c = resolve("one = 1\ntwo = 2\nb = { x = ${one} } { x = ${two} }");
  assert_eq!(c.get_int("b.x").unwrap(), 2);
}

/// Stacks `layers`, winner first, with both groupings of `with_fallback`. Grouping from the left
/// merges known objects at once, and grouping from the right keeps them as layers of the delayed
/// merge.
fn layered(layers: &[&str]) -> [Config; 2] {
  let parsed: Vec<Config> = layers.iter().map(|text| Config::parse_str(text).expect("parse")).collect();
  let from_left = parsed.iter().fold(Config::empty(), |winner, fallback| winner.with_fallback(fallback));
  let from_right = parsed.iter().rfold(Config::empty(), |fallback, winner| winner.with_fallback(&fallback));
  [from_left, from_right]
}

fn assert_missing(config: &Config, path: &str) {
  let read = config.get_value(path);
  assert!(matches!(read, Err(ConfigError::Missing { path: ref p }) if p == path), "path={path} read={read:?}");
  assert!(!config.has_path_or_null(path).unwrap(), "path={path}");
}

fn assert_missing_before_and_after_resolve(config: &Config, path: &str) {
  assert!(!config.is_resolved());
  assert_missing(config, path);
  assert_missing(&config.resolve().unwrap(), path);
}

// HOCON.md "Config object merging and file merging": a null in the winning layer hides the
// fallbacks at its key, so nothing below that key may be read from a later layer.
#[test]
fn delayed_merge_partial_read_honors_null_over_fallback_layers() {
  let base = "b = { n = { x = 2 } }";
  for config in layered(&["a = { n = null }", "a = { n = { x = 1 } }", "a = ${b}", base]) {
    assert_missing_before_and_after_resolve(&config, "a.n.x");
    assert!(config.get_is_null("a.n").unwrap());
  }
  for config in layered(&["a = { n = null }", "a = ${b}", base]) {
    assert_missing_before_and_after_resolve(&config, "a.n.x");
  }
  for config in layered(&["a = { n = { y = 0 } }", "a = { n = null }", "a = ${b}", base]) {
    assert_missing_before_and_after_resolve(&config, "a.n.x");
    assert_eq!(config.get_value("a.n").unwrap().render_json(), r#"{"y":0}"#);
  }

  // An absent key, unlike null, lets the next layer supply the value.
  for config in layered(&["a = { m = 0 }", "a = { n = { x = 1 } }", "a = ${b}", base]) {
    assert_eq!(config.get_int("a.n.x").unwrap(), 1);
  }
}

// HOCON.md "Config object merging and file merging": an object hides a non-object fallback, so a
// key the object lacks is missing and not a type error of the hidden layer.
#[test]
fn delayed_merge_partial_read_hides_non_object_below_object() {
  let base = "b = { n = { x = 2 } }";
  for hidden in ["a = { n = 5 }", "a = { n = [1, 2] }"] {
    for config in layered(&["a = { n = { y = 0 } }", hidden, "a = ${b}", base]) {
      assert_missing_before_and_after_resolve(&config, "a.n.x");
      assert_eq!(config.get_value("a.n").unwrap().render_json(), r#"{"y":0}"#);
    }
    // A pending layer above the hidden one can still supply the key.
    for config in layered(&["a = { n = { y = 0 } }", "a = { n = ${c} }", hidden, "c = { x = 3 }"]) {
      assert!(matches!(config.get_int("a.n.x"), Err(ConfigError::NotResolved { ref path }) if path == "a.n.x"));
      assert_eq!(config.resolve().unwrap().get_int("a.n.x").unwrap(), 3);
    }
  }

  // A non-object that wins over every other layer is still a type error at its own path.
  for config in layered(&["a = { n = 5 }", "a = { n = { x = 1 } }", "a = ${b}", base]) {
    let read = config.get_int("a.n.x");
    assert!(
      matches!(read, Err(ConfigError::WrongType { ref path, expected: "object", actual: "number" }) if path == "a.n"),
      "read={read:?}"
    );
  }
}
