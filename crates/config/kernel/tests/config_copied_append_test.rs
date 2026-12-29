// SPDX-License-Identifier: Apache-2.0

//! Appends that a reference copies into another field (`HOCON.md:669-678,719-736,738-761` of `config` v1.4.9, #3541).
//!
//! `c.x.z += 6` is `c.x.z = ${?c.x.z} [6]`, and this reference is a self-reference of `c.x.z` alone. So the append adds
//! its element once, whichever field has the copy and whichever key is read first. The documents are our own. Unless a
//! test says otherwise, the values were observed on the published `com.typesafe:config:1.4.9`.

use fraktor_config_kernel::{resolve::ResolveOptions, Config, ConfigError};

fn parse(hocon: &str) -> Config {
  Config::parse_str(hocon).unwrap_or_else(|error| panic!("{hocon}: {error}"))
}

fn assert_resolves(rows: &[(&str, &str)]) {
  for (hocon, expected) in rows {
    let resolved = parse(hocon).resolve().unwrap_or_else(|error| panic!("{hocon}: {error}"));
    assert_eq!(resolved.to_string(), *expected, "{hocon}");
  }
}

/// Resolves `fields` with a reader of `a.x` that comes before all other keys, with one that comes after them, and
/// without one. Every document has the values of `expected`, and the reader has `copy`.
fn assert_same_for_every_reader(fields: &str, copy: &str, expected: &str) {
  assert_resolves(&[(fields, &format!("{{{expected}}}"))]);
  for mark in ["", "?"] {
    assert_resolves(&[
      (&format!("0 = ${{{mark}a.x}}, {fields}"), &format!(r#"{{"0":{copy},{expected}}}"#)),
      (&format!("zz = ${{{mark}a.x}}, {fields}"), &format!(r#"{{{expected},"zz":{copy}}}"#)),
      (
        &format!("0 = ${{{mark}a.x}}, 1 = ${{{mark}a.x}}, {fields}"),
        &format!(r#"{{"0":{copy},"1":{copy},{expected}}}"#),
      ),
    ]);
  }
}

#[test]
fn an_append_behind_a_reference_back_to_the_reader_adds_its_element_once() {
  assert_same_for_every_reader(
    "a = ${c}, a = {m = 1}, c = {x = {z += 6}} ${?a}",
    r#"{"z":[6]}"#,
    r#""a":{"m":1,"x":{"z":[6]}},"c":{"x":{"z":[6]}}"#,
  );
}

#[test]
fn an_append_of_a_field_that_is_read_through_the_field_above_it_closes_no_cycle() {
  assert_resolves(&[
    ("a = ${b}, b = {x = {j += 6}}, a = ${a}, a = {x = {j += 8}}", r#"{"a":{"x":{"j":[8]}},"b":{"x":{"j":[6]}}}"#),
    (
      "a = ${b}, b = {x = {y = {j += 6}}}, a = ${a}, a = {x = {y = {j += 8}}}",
      r#"{"a":{"x":{"y":{"j":[8]}}},"b":{"x":{"y":{"j":[6]}}}}"#,
    ),
  ]);
}

#[test]
fn an_append_in_two_fields_that_refer_to_each_other_adds_its_element_once() {
  assert_same_for_every_reader(
    "a = {x = {}}, a = ${c}, c = {x = {z += 6}}, c = ${a}",
    r#"{"z":[6]}"#,
    r#""a":{"x":{"z":[6]}},"c":{"x":{"z":[6]}}"#,
  );
}

#[test]
fn a_copied_append_keeps_its_field_at_every_depth_and_behind_every_reference() {
  for (append, value) in [
    ("{y = {z += 6}}", r#"{"y":{"z":[6]}}"#),
    ("{z += 6, w += 7}", r#"{"w":[7],"z":[6]}"#),
    ("{z = ${?c.x.z} [6]}", r#"{"z":[6]}"#),
    ("{z += 6, w = 7}", r#"{"w":7,"z":[6]}"#),
  ] {
    assert_same_for_every_reader(
      &format!("a = ${{c}}, a = {{m = 1}}, c = {{x = {append}}} ${{?a}}"),
      value,
      &format!(r#""a":{{"m":1,"x":{value}}},"c":{{"x":{value}}}"#),
    );
    assert_same_for_every_reader(
      &format!("a = ${{b}}, a = {{m = 1}}, b = ${{c}}, c = {{x = {append}}} ${{?a}}"),
      value,
      &format!(r#""a":{{"m":1,"x":{value}}},"b":{{"x":{value}}},"c":{{"x":{value}}}"#),
    );
  }
}

#[test]
fn a_copied_stack_of_appends_reads_its_own_lower_layers() {
  assert_same_for_every_reader(
    "a = ${c}, a = {m = 1}, c = {x = {z += 5}}, c = {x = {z += 6}} ${?a}",
    r#"{"z":[5,6]}"#,
    r#""a":{"m":1,"x":{"z":[5,6]}},"c":{"x":{"z":[5,6]}}"#,
  );
}

#[test]
fn a_copied_append_inside_the_same_object_adds_its_element_once() {
  assert_same_for_every_reader(
    "a = {y = {j += 4}}, a = ${a}, a = {x = ${a.y}}",
    r#"{"j":[4]}"#,
    r#""a":{"x":{"j":[4]},"y":{"j":[4]}}"#,
  );
}

#[test]
fn a_copy_that_comes_back_to_its_field_reads_the_layers_below() {
  assert_resolves(&[(
    "a.j = {z += 2}, a.j = ${b.j}, b = ${a}, a = ${a.j}",
    r#"{"a":{"j":{"z":[2]},"z":[2]},"b":{"j":{"z":[2]},"z":[2]}}"#,
  )]);
}

/// `${?a.x}` inside `a.x` refers to an object that it is part of, so it closes a cycle and is missing
/// (`HOCON.md:684-694,714-717`). An earlier reader does not change that. The published library agrees without a reader,
/// and gives `z` a value when `0` or `zz` is there.
#[test]
fn a_copied_reference_to_the_object_around_it_is_missing_for_every_reader() {
  assert_same_for_every_reader("a = {x = {z = ${?a.x}, w = 4}}, a = ${a}", r#"{"w":4}"#, r#""a":{"x":{"w":4}}"#);
}

/// A partial resolve leaves the copied append behind. It is still an append of `c`, so resolving in two steps gives
/// what one step gives (`HOCON.md:625-628`). The published library was not observed for these documents.
#[test]
fn a_partial_resolve_keeps_the_field_of_a_copied_append() {
  for (hocon, late, expected) in [
    (
      "a = ${c.x}, c.x = {k += 1}, c.x = ${late}",
      "late = {z = 1}",
      r#"{"a":{"k":[1],"z":1},"c":{"x":{"k":[1],"z":1}},"late":{"z":1}}"#,
    ),
    (
      "0 = ${a.x}, a = ${c}, a = {m = 1}, c = {x = {z += 6}} ${late}",
      "late = {n = 2}",
      r#"{"0":{"z":[6]},"a":{"m":1,"n":2,"x":{"z":[6]}},"c":{"n":2,"x":{"z":[6]}},"late":{"n":2}}"#,
    ),
  ] {
    let partial = parse(hocon).resolve_with(ResolveOptions::default().with_allow_unresolved(true));
    let partial = partial.unwrap_or_else(|error| panic!("{hocon}: {error}"));
    assert!(!partial.is_resolved(), "{hocon}: `late` is not there yet");
    let resolved = partial.with_fallback(&parse(late)).resolve();
    assert_eq!(resolved.map(|config| config.to_string()), Ok(expected.to_owned()), "{hocon}");
    assert_resolves(&[(&format!("{hocon}, {late}"), expected)]);
  }
}

/// A getter reads a value that no later layer can change, also in a copy that still waits for `late`.
#[test]
fn a_getter_reads_a_settled_value_of_a_copy_after_a_partial_resolve() {
  let hocon = "a = ${c}, c = ${late}, c = {n = 1, x = {z += 6}}";
  let partial = parse(hocon).resolve_with(ResolveOptions::default().with_allow_unresolved(true));
  let partial = partial.unwrap_or_else(|error| panic!("{hocon}: {error}"));
  for field in ["a", "c"] {
    assert_eq!(partial.get_int(&format!("{field}.n")), Ok(1), "{hocon}");
    let path = format!("{field}.x.z");
    assert_eq!(partial.get_int_list(&path), Err(ConfigError::NotResolved { path }), "{hocon}");
  }
}

/// `${c.x.z}` has nothing below it, so it reads itself (`HOCON.md:714-717`), and a copy does not hide that.
#[test]
fn a_required_reference_to_a_field_without_lower_layers_stays_a_cycle() {
  for reader in ["", "0 = ${a.x}, ", "zz = ${?a.x}, "] {
    let hocon = format!("{reader}a = ${{c}}, a = {{m = 1}}, c = {{x = {{z = ${{c.x.z}} [6]}}}} ${{?a}}");
    match parse(&hocon).resolve() {
      | Err(ConfigError::Cycle { chain }) => assert_eq!(chain, ["c.x.z", "c.x.z"], "{hocon}"),
      | other => panic!("{hocon}: {other:?}"),
    }
  }
}

/// `b = ${b}` resolves to the overridden value of `b` (`HOCON.md:744-756`). So it changes nothing, and an append in
/// `b` that comes back through another field still adds its element once (#3568).
#[test]
fn an_identity_layer_does_not_evaluate_an_append_once_more() {
  let reader = |fields: &str, copy: &str, expected: &str| {
    assert_same_for_every_reader(fields, copy, expected);
    assert_resolves(&[(&format!("0 = ${{b.x}}, {fields}"), &format!(r#"{{"0":{copy},{expected}}}"#))]);
  };
  let both = r#""a":{"x":[2]},"b":{"x":[2]}"#;
  reader("a = ${b}, b = {x = ${?a.x} [2]}, b = ${b}", "[2]", both);
  reader("a = ${b}, b = {x = ${?a.x} [2]}, b = ${?b}, b = ${b}", "[2]", both);
  reader("b = {x = ${?a.x} [2]}, b = ${b}, a = ${b}", "[2]", both);
  reader("b.x = ${?a.x} [2], a = ${?b}, b = ${?b}", "[2]", both);
  let below = r#""a":{"x":[1,2]},"b":{"x":[1,2]}"#;
  assert_resolves(&[
    ("a = {x = [1]}, a = ${b}, b = {x = ${?a.x} [2]}, b = ${b}", &format!("{{{below}}}")),
    ("a = ${b}, b = {x = [1]}, b = {x = ${?b.x} [2]}, b = ${b}", &format!("{{{below}}}")),
    ("b = {x = {y = ${?a.x.y} [2]}}, b = ${b}, a = ${b}", r#"{"a":{"x":{"y":[2]}},"b":{"x":{"y":[2]}}}"#),
    ("a.y = ${?c.y} [4], a = ${?a}, c = ${?c}, c = ${?a}", r#"{"a":{"y":[4]},"c":{"y":[4]}}"#),
  ]);
}

/// An entry of optional references may have no value. Reading it through another field, or through an identity layer, is
/// no failure (`HOCON.md:630-642`).
#[test]
fn a_copied_entry_without_a_value_is_left_out() {
  assert_resolves(&[
    ("0 = ${?c.x}, b = {x = ${?m}${?m}}, c = ${b}", r#"{"b":{},"c":{}}"#),
    ("c = ${b}, c = {y = 1}, d = ${?c.x}, b = {x = ${?m}${?m}}", r#"{"b":{},"c":{"y":1}}"#),
    ("0 = ${?c.x}, b = {x = ${?m}${?m}}, b = {x = ${?n}${?m}}, c = ${b}", r#"{"b":{},"c":{}}"#),
    ("b = {x = ${?b.x}}, c = ${b}, b = ${b}, c = ${?c.x}", r#"{"b":{},"c":{}}"#),
    ("b = {x = ${?m}${?m}}, b = ${b}, c = ${b}, 0 = ${?c.x}", r#"{"b":{},"c":{}}"#),
  ]);
}

#[test]
fn a_copied_reference_in_a_cycle_keeps_the_fallback_in_its_own_field() {
  assert_resolves(&[
    ("a.x = ${?c.x}, a = ${?a}, b.x = 7, a.x = ${?b.x}, b = ${a}", r#"{"a":{},"b":{"x":7}}"#),
    ("a.x = ${?c.x}, b.x = 7, a.x = ${?b.x}, b = ${a}", r#"{"a":{"x":7},"b":{"x":7}}"#),
  ]);
}

/// While `a` is evaluated, `${a}` in `c` stands for the layers below, and that is all of it. So what the lookup made of
/// `c.x` is complete, and the reference to `b.x` in it does not read the lower layer of `b` (#3568).
#[test]
fn a_value_from_an_exhausted_outer_stack_reads_no_layer_of_the_stack_that_it_is_copied_to() {
  let appended = r#"{"a":[2],"b":{"x":[2]},"c":{"x":[2]}}"#;
  for mark in ["", "?"] {
    for lower in ["{x = 1}", "[1]"] {
      let start = format!("b.x = {lower}, a.x = ${{{mark}b.x}}, b = ${{c}}");
      assert_resolves(&[
        (&format!("{start}, c = ${{a}}, c.x += 2, a = ${{b.x}}"), appended),
        (&format!("{start}, c = ${{a}}, c.x = ${{?c.x}} [2], a = ${{b.x}}"), appended),
        (&format!("{start}, c.x = [5], c = ${{a}}, a = ${{b.x}}"), r#"{"a":[5],"b":[5],"c":[5]}"#),
        (&format!("{start}, c = ${{a}}, c.x = 3, a = ${{b.x}}"), r#"{"a":3,"b":{"x":3},"c":{"x":3}}"#),
      ]);
    }
    let start = format!("b.x = [1], a.x = ${{{mark}b.x}}, b = ${{c}}");
    assert_resolves(&[(&format!("{start}, c = ${{a}}, a = ${{b.x}}"), r#"{"a":[1],"b":[1],"c":[1]}"#)]);
  }
}

/// What the outer field holds itself is its own share of the stack, and still reads the layers below.
#[test]
fn a_value_of_the_outer_field_itself_still_reads_the_layers_below() {
  assert_resolves(&[
    ("b.x = [1], a.x = ${?b.x} [2], b = ${a}, a = ${b.x}", r#"{"a":[1,2],"b":[1,2]}"#),
    ("a.x = [7], c = ${a}, c.x += 2, a = ${c.x}", r#"{"a":[7,2],"c":{"x":[7,2]}}"#),
    ("b.x = [1], a.x = [7], b = ${a}, b.x += 2, a = ${b.x}", r#"{"a":[7,2],"b":{"x":[7,2]}}"#),
    ("a.x = [7], b.x = ${c.x}, c = ${a}, c.x += 2, a = ${b.x}", r#"{"a":[7,2],"b":{"x":[7,2]},"c":{"x":[7,2]}}"#),
    ("a.x = [7], b = ${c.x}, c = ${a}, c.x += 2, a = ${b}", r#"{"a":[7,2],"b":[7,2],"c":{"x":[7,2]}}"#),
    ("a = {x = ${b.x}}, b = ${c}, a = ${b}, c.x = 1, b = ${c.x}, c = ${a}", r#"{"a":1,"b":1,"c":1}"#),
  ]);
}

/// A cycle has a reference on it. A copy that a partial resolve left inside `c.x.x` has an entry of the same name, and
/// no reference leads from one to the other (`HOCON.md:669-694`, #3568).
#[test]
fn a_partial_resolve_leaves_no_cycle_in_a_copy_of_the_object_around_it() {
  for (hocon, expected) in [
    ("c.x = {x = ${late}}, c.x = ${late}, c.x = ${c}", r#"{"c":{"x":{"x":{"x":{"z":3},"z":3},"z":3}},"late":{"z":3}}"#),
    (
      "c.x = {x = {x = ${late}}}, c.x = ${late}, c.x = ${c}",
      r#"{"c":{"x":{"x":{"x":{"x":{"z":3},"z":3},"z":3},"z":3}},"late":{"z":3}}"#,
    ),
  ] {
    let partial = parse(hocon).resolve_with(ResolveOptions::default().with_allow_unresolved(true));
    let partial = partial.unwrap_or_else(|error| panic!("{hocon}: {error}"));
    let resolved = partial.with_fallback(&parse("late = {z = 3}")).resolve();
    assert_eq!(resolved.map(|config| config.to_string()), Ok(expected.to_owned()), "{hocon}");
    assert_resolves(&[(&format!("{hocon}, late = {{z = 3}}"), expected)]);
  }
}
