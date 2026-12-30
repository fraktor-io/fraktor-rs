// SPDX-License-Identifier: Apache-2.0

//! Self-referential substitutions (`HOCON.md:653-717` and `:738-856` of `config` v1.4.9, #1015).
//!
//! Each row names the upstream `ConfigSubstitutionTest` cases whose shape it covers. The documents are our own.
//! Values that `HOCON.md` leaves open were observed on the published `com.typesafe:config:1.4.9`.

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

fn assert_cycles(rows: &[(&str, &str, &[&str])]) {
  for (case, hocon, expected) in rows {
    match resolve(hocon) {
      | Err(ConfigError::Cycle { chain }) => assert_eq!(chain, *expected, "{case}: {hocon}"),
      | other => panic!("{case}: {hocon}: {other:?}"),
    }
  }
}

#[test]
fn a_self_reference_reads_the_earlier_definition() {
  assert_resolves(&[
    ("substSelfReference", "port = 80, port = ${port}", r#"{"port":80}"#),
    ("substSelfReferenceAlongPath", "db.port = 80, db.port = ${db.port}", r#"{"db":{"port":80}}"#),
    ("substSelfReferenceAlongLongerPath", "s.db.port = 80, s.db.port = ${s.db.port}", r#"{"s":{"db":{"port":80}}}"#),
    ("substSelfReferenceObject", "db = {port = 80}, db = ${db}", r#"{"db":{"port":80}}"#),
    ("substSelfReferenceObjectAlongPath", "s.db = {port = 80}, s.db = ${s.db}", r#"{"s":{"db":{"port":80}}}"#),
    ("substSelfReferenceMultipleTimes", "n = no, n = ${n}, n = ${n}, n = ${n}, n = ${n}", r#"{"n":"no"}"#),
    ("substSelfReferenceInConcat", "path = /usr, path = ${path}\":/bin\"", r#"{"path":"/usr:/bin"}"#),
    (
      "substSelfReferenceInConcatMultipleTimes",
      "path = a, path = ${path}\":b\", path = ${path}\":c\", path = \"z:\"${path}",
      r#"{"path":"z:a:b:c"}"#,
    ),
  ]);
}

#[test]
fn an_optional_self_reference_without_an_earlier_definition_is_missing() {
  assert_resolves(&[
    ("substSelfReferenceOptional", "ghost = ${?ghost}, kept = 1", r#"{"kept":1}"#),
    ("substOptionalSelfReferenceInConcat", "path = ${?path}/bin", r#"{"path":"/bin"}"#),
    ("substTwoOptionalSelfReferencesInConcat", "path = ${?path}/bin${?path}", r#"{"path":"/bin"}"#),
    (
      "substTwoOptionalSelfReferencesInConcatWithPriorValue",
      "path = /a, path = ${?path}/b${?path}",
      r#"{"path":"/a/b/a"}"#,
    ),
  ]);
  for (first, second) in [("a", "b"), ("b", "a")] {
    let hocon = format!("{first} = ${{?{second}}}tail, {second} = ${{?{first}}}");
    let resolved = resolve(&hocon).expect("optional references resolve");
    assert_eq!(resolved.get_string(first).unwrap(), "tail", "substOptionalIndirectSelfReferenceInConcat: {hocon}");
  }
}

#[test]
fn a_required_self_reference_without_an_earlier_definition_is_a_cycle() {
  assert_cycles(&[
    ("substSelfReferenceUndefined", "ghost = ${ghost}", &["ghost", "ghost"]),
    ("substSelfReferenceUndefined behind a path", "s.ghost = ${s.ghost}", &["s.ghost", "s.ghost"]),
    ("substSelfReferenceUndefined behind an optional reference", "a = ${?b}, b = ${b}", &["b", "b"]),
    ("substSelfReferenceUndefined in a stack", "a = ${a}, a = ${a}x", &["a", "a"]),
  ]);
}

/// A reference that comes back to its field through other fields looks back as well, and the fields between keep what
/// they read. Only the field that is resolved first looks back, so the others have no layer that helps. Upstream allows
/// either outcome.
#[test]
fn a_self_reference_through_other_fields_reads_the_earlier_definition() {
  for keys in [["a", "b", "c"], ["a", "c", "b"], ["b", "a", "c"], ["b", "c", "a"], ["c", "a", "b"], ["c", "b", "a"]] {
    let [field, via, last] = keys;
    let indirect = format!("{field} = 80, {via} = ${{{field}}}, {field} = ${{{via}}}");
    let double = format!("{field} = 80, {via} = ${{{last}}}, {last} = ${{{field}}}, {field} = ${{{via}}}");
    for (case, hocon, fields) in
      [("substSelfReferenceIndirect", indirect, &keys[..2]), ("substSelfReferenceDoubleIndirect", double, &keys[..])]
    {
      match resolve(&hocon) {
        | Ok(resolved) => {
          assert!(fields.iter().all(|key| resolved.get_int(key).unwrap() == 80), "{case}: {hocon}: {resolved}");
          assert!(fields.iter().all(|key| *key >= field), "{case}: {hocon}: {resolved}");
        },
        | Err(ConfigError::Cycle { .. }) => {
          assert!(fields.iter().any(|key| *key < field), "{case}: {hocon} breaks at `{field}`");
        },
        | Err(other) => panic!("{case}: {hocon}: {other:?}"),
      }
    }
  }
}

/// The key that is resolved first is the one that looks back. Upstream allows either result, and the published jar
/// gives these when it resolves the keys in the same order.
#[test]
fn a_cycle_of_two_merge_stacks_breaks_at_the_key_that_is_resolved_first() {
  assert_resolves(&[
    (
      "substSelfReferenceIndirectStackCycle, the scalar first",
      "a = 80, b = {port = 81}, b = ${a}, a = ${b}",
      r#"{"a":80,"b":80}"#,
    ),
    (
      "substSelfReferenceIndirectStackCycle, the object first",
      "b = 80, a = {port = 81}, a = ${b}, b = ${a}",
      r#"{"a":{"port":81},"b":{"port":81}}"#,
    ),
    ("substSelfReferenceIndirectInConcat", "a = up, b = ${a}time, a = ${b}", r#"{"a":"uptime","b":"uptime"}"#),
  ]);
  assert_cycles(&[(
    "substSelfReferenceIndirectInConcat, the concatenation first",
    "b = up, a = ${b}time, b = ${a}",
    &["a", "b", "a"],
  )]);
}

#[test]
fn a_self_reference_inside_a_stack_merges_with_the_layers_around_it() {
  assert_resolves(&[
    ("substSelfReferenceTopOfStack", "n = 1, n = 2, n = ${n}", r#"{"n":2}"#),
    ("substOptionalSelfReferenceTopOfStack", "n = 1, n = 2, n = ${?n}", r#"{"n":2}"#),
    ("substSelfReferenceMiddleOfStack", "n = 1, n = ${n}, n = 3", r#"{"n":3}"#),
    ("substOptionalSelfReferenceMiddleOfStack", "n = 1, n = ${?n}, n = 3", r#"{"n":3}"#),
    ("substSelfReferenceObjectMiddleOfStack", "o = {x = 1}, o = ${o}, o = {y = 3}", r#"{"o":{"x":1,"y":3}}"#),
    ("substSelfReferenceBottomOfStack", "n = ${n}, n = 2, n = 3", r#"{"n":3}"#),
    ("substOptionalSelfReferenceBottomOfStack", "n = ${?n}, n = 2, n = 3", r#"{"n":3}"#),
    (
      "substSelfReferenceMiddleOfStack over a list",
      "l = [0], l = ${l} [1], l = [2], l = ${l} [3], l = ${l} [4]",
      r#"{"l":[2,3,4]}"#,
    ),
  ]);
}

/// "A self-reference resolves to the value \"below\" even if it's part of a path expression" (`HOCON.md:790-798`).
#[test]
fn a_self_reference_along_a_path_reads_below_and_one_inside_an_object_reads_the_final_value() {
  assert_resolves(&[
    (
      "substSelfReferenceAlongPathMoreComplex",
      "env = {base = {host = h}}, env = ${env.base}, env = {base = off}",
      r#"{"env":{"base":"off","host":"h"}}"#,
    ),
    (
      "substSelfReferenceAlongAPath",
      "env = {base = {port = 80}, tls = true}, env = ${env.base}, env = {base = 0}",
      r#"{"env":{"base":0,"port":80,"tls":true}}"#,
    ),
    (
      "self-reference through an alias along a path",
      "env = {base = {port = 80}}, env = ${via}, via = ${env.base}, env = {base = 0}",
      r#"{"env":{"base":0,"port":80},"via":{"port":80}}"#,
    ),
    (
      "substSelfReferenceAlongAPathInsideObject",
      "env = {base = {port = 80}}, env = {copy = ${env.base}}, env = {base = 0}",
      r#"{"env":{"base":0,"copy":0}}"#,
    ),
  ]);
}

#[test]
fn a_reference_from_a_child_field_is_no_self_reference() {
  assert_resolves(&[
    ("substInChildFieldNotASelfReference1", "web = {port = 80, url = ${web.port}}", r#"{"web":{"port":80,"url":80}}"#),
    (
      "substInChildFieldNotASelfReference2",
      "web = {port = 80, url = ${web.port}}, web = {port = 81}",
      r#"{"web":{"port":81,"url":81}}"#,
    ),
    (
      "substInChildFieldNotASelfReference3",
      "web = {port = 81}, web = {port = 80, url = ${web.port}}",
      r#"{"web":{"port":80,"url":80}}"#,
    ),
    (
      "substInChildFieldNotASelfReference4",
      "web = off, web = {port = 80, url = ${web.port}}",
      r#"{"web":{"port":80,"url":80}}"#,
    ),
    (
      "substInChildFieldNotASelfReference5",
      "zero = 0, web = [${zero}, 1], web = {port = 80, url = ${web.port}}",
      r#"{"web":{"port":80,"url":80},"zero":0}"#,
    ),
    (
      "mutuallyReferringNotASelfReference",
      "web = {peer = ${db.port}, port = 80}, web.port = 81, db = {peer = ${web.port}, port = 90}, db.port = 91",
      r#"{"db":{"peer":81,"port":91},"web":{"peer":91,"port":81}}"#,
    ),
    (
      "selfReferentialObjectNotAffectedByOverriding",
      "web = off, web = {port = 80, url = ${web.port}, alias = ${web.url}}",
      r#"{"web":{"alias":80,"port":80,"url":80}}"#,
    ),
  ]);
}

/// "An object or array with a substitution inside it is not considered self-referential" (`HOCON.md:684-691`).
#[test]
fn a_reference_from_inside_a_list_or_an_object_never_looks_back() {
  assert_cycles(&[
    ("substSelfReferenceInArray", "tags = x, tags = [${tags}, y]", &["tags", "tags"]),
    ("substSelfReferenceInObject", "tags = x, tags = {old = ${tags}}", &["tags.old", "tags", "tags.old"]),
    ("cycle through a referenced object", "a = {x = 1}, a = ${b}, b = {old = ${a}}", &["a", "b", "b.old", "a"]),
  ]);
}

/// A list that a reference leads to starts a new chain, so the field that led to it does not look back for its elements
/// (`HOCON.md:684-691`, #3501).
#[test]
fn a_reference_from_inside_a_referenced_list_closes_a_cycle() {
  assert_cycles(&[
    ("a referenced list", "a = [1], a = ${b}, b = [${a}]", &["a", "b", "a"]),
    ("a list behind two references", "a = [1], a = ${b}, b = ${c}, c = [${a}]", &["a", "b", "c", "a"]),
    ("a list behind a path", "a = [1], a = ${b.l}, b = {l = [${a}]}", &["a", "b.l", "a"]),
    ("a list of a field along a path", "a.l = [1], a.l = ${b}, b = [${a.l}]", &["a.l", "b", "a.l"]),
    ("a list inside a list", "a = [1], a = ${b}, b = [[${a}]]", &["a", "b", "a"]),
    ("an object inside a list", "a = [1], a = ${b}, b = [{x = ${a}}]", &["a", "b", "b.x", "a"]),
    ("a list inside an object", "a = [1], a = ${b}, b = {x = [${a}]}", &["a", "b", "b.x", "a"]),
    ("the top layer of another stack", "a = [1], a = ${b}, b = [0], b = [${a}]", &["a", "b", "a"]),
    ("a concatenation of another stack", "a = [1], a = ${b}, b = [0], b = ${b} [${a}]", &["a", "b", "a"]),
    ("a referenced list in a concatenation", "a = [1], a = ${a} ${b}, b = [${a}]", &["a", "b", "a"]),
    ("a referenced list in a list", "a = [1], a = ${a} [${b}], b = [${a}]", &["a", "b", "a"]),
  ]);
}

/// `a = ${?a} [b]` is self-referential as a whole (`HOCON.md:671-675,719-736`), so its own list looks back as well.
/// The values were observed on the published jar.
#[test]
fn a_list_in_the_concatenation_of_its_own_field_looks_back() {
  assert_resolves(&[
    ("a list in a concatenation", "a = [1], a = ${a} [${a}]", r#"{"a":[1,[1]]}"#),
    ("a list inside that list", "a = [1], a = ${a} [[${a}], 2]", r#"{"a":[1,[[1]],2]}"#),
    ("a list in a concatenation read from above", "a = [1], a = ${a} [${a}], a = ${a}", r#"{"a":[1,[1]]}"#),
    ("a reference to the object around it", "a.x = [1], a.x = ${a.x} [${a}]", r#"{"a":{"x":[1,{"x":[1]}]}}"#),
    ("an append", "a = [1], a += ${a}", r#"{"a":[1,[1]]}"#),
    ("an append of another field", "a = [1], a += ${b}, b = ${a}", r#"{"a":[1,[1]],"b":[1]}"#),
  ]);
}

/// An optional reference that closes a cycle is missing (`HOCON.md:714-717`), so its element is left out.
#[test]
fn an_optional_reference_from_inside_a_referenced_list_is_missing() {
  assert_resolves(&[
    ("a list", "a = [1], a = [${?a}]", r#"{"a":[]}"#),
    ("a referenced list", "a = [1], a = ${b}, b = [${?a}, 2]", r#"{"a":[2],"b":[2]}"#),
    ("a list inside a list", "a = [1], a = ${b}, b = [[${?a}], 2]", r#"{"a":[[],2],"b":[[],2]}"#),
    ("a referenced object", "a = {x = 1}, a = ${b}, b = {y = ${?a}}", r#"{"a":{"x":1},"b":{}}"#),
  ]);
}

#[test]
fn a_reference_from_inside_a_referenced_list_reads_the_final_value() {
  assert_resolves(&[
    ("a later definition", "a = {k = 1}, a = ${b}, b = [${a.k}], a = {k = 2}", r#"{"a":{"k":2},"b":[2]}"#),
    (
      "a list inside a referenced object",
      "a = {k = 1}, a = ${b}, b = {l = [${a.k}]}, a = {k = 2}",
      r#"{"a":{"k":2,"l":[2]},"b":{"l":[2]}}"#,
    ),
    ("a sibling", "a.l = [1], a.l = ${a.l} [${a.k}], a.k = 5", r#"{"a":{"k":5,"l":[1,5]}}"#),
    ("another field", "a = [1], a = ${b}, b = [2, ${c}], c = 3", r#"{"a":[2,3],"b":[2,3],"c":3}"#),
    ("a self-reference beside the list", "a = [1], a = ${b}, b = [2] ${a}", r#"{"a":[2,1],"b":[2,1]}"#),
  ]);
}

/// The object around the field that is being evaluated is read whole, so the field stands in its own value.
#[test]
fn a_reference_from_inside_a_list_or_an_object_to_the_object_around_its_field_closes_a_cycle() {
  assert_cycles(&[
    ("a list", "a.x = 1, a.x = ${b}, b = [${a}]", &["a.x", "b", "a", "a.x"]),
    ("an object", "a.x = 1, a.x = ${b}, b = {y = ${a}}", &["a.x", "b", "b.y", "a", "a.x"]),
  ]);
  assert_resolves(&[
    ("an optional one in a list", "a.x = 1, a.x = ${b}, b = [${?a}]", r#"{"a":{"x":[]},"b":[]}"#),
    ("an optional one in an object", "a.x = 1, a.x = ${b}, b = {y = ${?a}}", r#"{"a":{"x":{}},"b":{}}"#),
    ("one outside of both", "a.x = 1, a.x = ${b}, b = ${a}", r#"{"a":{"x":{"x":1}},"b":{"x":1}}"#),
  ]);
}

/// A path that goes on into a child reads a field of its own, which is not the one whose layers led there
/// (`HOCON.md:684-691,800-825`, #3512). So `0` has the value that the same path has in the resolved document.
#[test]
fn a_path_through_a_child_of_a_referenced_object_reads_the_final_value() {
  let below = "a = {j = {z = 1}}";
  let object = "{k = ${a.j}, j = {z = 2}}";
  for (case, hocon) in [
    ("a referenced object", format!("0 = ${{a.k.z}}, {below}, a = ${{b}}, b = {object}")),
    ("an optional path", format!("0 = ${{?a.k.z}}, {below}, a = ${{b}}, b = {object}")),
    ("an object behind two references", format!("0 = ${{a.k.z}}, {below}, a = ${{b}}, b = ${{c}}, c = {object}")),
    ("an object behind a path", format!("0 = ${{a.k.z}}, {below}, a = ${{b.o}}, b = {{o = {object}}}")),
    ("the top layer of another stack", format!("0 = ${{a.k.z}}, {below}, a = ${{b}}, b = {{q = 0}}, b = {object}")),
    ("a path behind another reference", format!("0 = ${{c.z}}, c = ${{a.k}}, {below}, a = ${{b}}, b = {object}")),
    (
      "a child of a child",
      "0 = ${a.o.k.z}, a = {o = {j = {z = 1}}}, a = ${b}, b = {o = {k = ${a.o.j}, j = {z = 2}}}".to_owned(),
    ),
  ] {
    let resolved = resolve(&hocon).unwrap_or_else(|error| panic!("{case}: {hocon}: {error}"));
    assert_eq!(resolved.get_int("0").unwrap(), 2, "{case}: {hocon}: {resolved}");
  }
  // A concatenation is resolved as a whole, so an operand of it reads the layers below (#3668).
  let concatenation = format!("0 = ${{a.k.z}}, {below}, a = ${{b}} {{q = 0}}, b = {object}");
  assert_resolves(&[(
    "an object in a concatenation",
    &concatenation,
    r#"{"0":1,"a":{"j":{"z":2},"k":{"z":1},"q":0},"b":{"j":{"z":2},"k":{"z":1}}}"#,
  )]);
  assert_resolves(&[
    (
      "the document of the issue",
      "0 = ${a.k.z}, a = {j = {z = 1}}, a = ${b}, b = {k = ${a.j}, j = {z = 2}}",
      r#"{"0":2,"a":{"j":{"z":2},"k":{"z":2}},"b":{"j":{"z":2},"k":{"z":2}}}"#,
    ),
    (
      "a child that only the lower layer has",
      "0 = ${a.k.z}, a = {j = {z = 1}}, a = ${b}, b = {k = ${a.j}}",
      r#"{"0":1,"a":{"j":{"z":1},"k":{"z":1}},"b":{"k":{"z":1}}}"#,
    ),
  ]);
}

/// The path of a reference leaves its own layers behind, and not those of the field that is being evaluated. That field
/// still refers to itself through other substitutions (`HOCON.md:669-678`).
#[test]
fn a_path_through_a_child_keeps_the_look_back_of_the_field_that_refers_to_itself() {
  assert_resolves(&[
    ("an optional reference", "a = {j = {z = 1}}, a = ${b.k.z}, b.k = ${?a.j}", r#"{"a":1,"b":{}}"#),
    (
      "a path through a merge stack",
      "a = {j = {z = 1}}, a = ${b.k.z}, b = {q = 0}, b = ${c}, c = {k = ${?a.j}}",
      r#"{"a":1,"b":{"q":0},"c":{}}"#,
    ),
    ("a path through a child of the field itself", "a = {x = ${a.y}, y = {z = 1}}, a = ${a.x.z}", r#"{"a":1}"#),
  ]);
  assert!(
    matches!(
      resolve("a = ${b.k.z}, b.k = ${?a.j}"),
      Err(ConfigError::UnresolvedSubstitution { path, .. }) if path == "b.k.z"
    ),
    "nothing stands below the reference"
  );
}

/// `a = ${b}` makes `b` the value of the field `a`, so the entry `b.l` is the value of the field `a.l`, and `${a.l}` in it
/// refers to the field being defined (`HOCON.md:669-678`). It reads the overridden value (`HOCON.md:745-761`) once, in
/// `a` and in `b`. Only a field whose value is an object or a list with a substitution inside it is not
/// self-referential (`HOCON.md:684-691`), and `l` is a concatenation. The values were observed on the published jar
/// (#3513).
#[test]
fn an_entry_of_a_referenced_object_reads_the_entry_below_once() {
  assert_resolves(&[
    (
      "the document of the issue",
      "a = {l = [1]}, a = ${b}, b = {l = ${a.l} [2]}",
      r#"{"a":{"l":[1,2]},"b":{"l":[1,2]}}"#,
    ),
    ("an optional reference", "a = {l = [1]}, a = ${b}, b = {l = ${?a.l} [2]}", r#"{"a":{"l":[1,2]},"b":{"l":[1,2]}}"#),
    ("an optional reference with nothing below", "a = ${b}, b = {l = ${?a.l} [2]}", r#"{"a":{"l":[2]},"b":{"l":[2]}}"#),
    (
      "a reference to the entry",
      "0 = ${a.l}, a = {l = [1]}, a = ${b}, b = {l = ${a.l} [2]}",
      r#"{"0":[1,2],"a":{"l":[1,2]},"b":{"l":[1,2]}}"#,
    ),
    (
      "two references",
      "a = {l = [1]}, a = ${b}, b = {l = ${a.l} [2] ${a.l}}",
      r#"{"a":{"l":[1,2,1]},"b":{"l":[1,2,1]}}"#,
    ),
    ("a string", "a = {l = x}, a = ${b}, b = {l = ${a.l}y}", r#"{"a":{"l":"xy"},"b":{"l":"xy"}}"#),
    (
      "an object",
      "a = {l = {x = 1}}, a = ${b}, b = {l = ${a.l} {y = 2}}",
      r#"{"a":{"l":{"x":1,"y":2}},"b":{"l":{"x":1,"y":2}}}"#,
    ),
    (
      "an object behind two references",
      "a = {l = [1]}, a = ${b}, b = ${c}, c = {l = ${a.l} [2]}",
      r#"{"a":{"l":[1,2]},"b":{"l":[1,2]},"c":{"l":[1,2]}}"#,
    ),
    (
      "an object behind a path",
      "a = {l = [1]}, a = ${b.o}, b = {o = {l = ${a.l} [2]}}",
      r#"{"a":{"l":[1,2]},"b":{"o":{"l":[1,2]}}}"#,
    ),
    (
      "an entry of an entry",
      "a = {o = {l = [1]}}, a = ${b}, b = {o = {l = ${a.o.l} [2]}}",
      r#"{"a":{"o":{"l":[1,2]}},"b":{"o":{"l":[1,2]}}}"#,
    ),
    (
      "a merge with another object",
      "a = {l = [1]}, a = ${b} {m = 1}, b = {l = ${a.l} [2]}",
      r#"{"a":{"l":[1,2],"m":1},"b":{"l":[1,2]}}"#,
    ),
    (
      "another reader",
      "a = {l = [1]}, a = ${b}, b = {l = ${a.l} [2]}, c = ${b.l}",
      r#"{"a":{"l":[1,2]},"b":{"l":[1,2]},"c":[1,2]}"#,
    ),
    (
      "a sibling as a reader",
      "a = {l = [1]}, a = ${b}, b = {l = ${a.l} [2], q = ${b.l}}",
      r#"{"a":{"l":[1,2],"q":[1,2]},"b":{"l":[1,2],"q":[1,2]}}"#,
    ),
  ]);
}

#[test]
fn an_entry_of_a_referenced_object_reads_every_layer_below_once() {
  assert_resolves(&[
    (
      "three layers",
      "a = {l = [1]}, a = {l = ${a.l} [2]}, a = ${b}, b = {l = ${a.l} [3]}",
      r#"{"a":{"l":[1,2,3]},"b":{"l":[1,2,3]}}"#,
    ),
    (
      "objects on every layer",
      "a = {o = {l = [1], m = 1}}, a = {o = {l = ${a.o.l} [2]}}, a = ${b}, b = {o = {l = ${a.o.l} [3], n = 2}}",
      r#"{"a":{"o":{"l":[1,2,3],"m":1,"n":2}},"b":{"o":{"l":[1,2,3],"n":2}}}"#,
    ),
    (
      "strings on every layer",
      "a = {l = x}, a = {l = ${a.l}y}, a = ${b}, b = {l = ${a.l}z}",
      r#"{"a":{"l":"xyz"},"b":{"l":"xyz"}}"#,
    ),
    (
      "layers of the referenced object",
      "a = {l = [1]}, a = ${b}, b = {l = [0]}, b = {l = ${a.l} [2]}",
      r#"{"a":{"l":[1,2]},"b":{"l":[1,2]}}"#,
    ),
    (
      "two referenced objects",
      "a = {l = [1]}, a = ${b}, a = ${c}, b = {l = ${a.l} [2]}, c = {l = ${a.l} [3]}",
      r#"{"a":{"l":[1,2,3]},"b":{"l":[1,2]},"c":{"l":[1,2,3]}}"#,
    ),
  ]);
}

/// `l += 2` in `b` is `l = ${?b.l} [2]` (`HOCON.md:719-736`), so it reads the entry of `b` and not the one of `a`.
#[test]
fn an_append_in_a_referenced_object_adds_its_element_once() {
  assert_resolves(&[
    ("its own entry", "a = {l = [1]}, a = ${b}, b = {l += 2}", r#"{"a":{"l":[2]},"b":{"l":[2]}}"#),
    ("its own layers", "a.l += 1, a = ${b}, b.l += 2, b.l += 3", r#"{"a":{"l":[2,3]},"b":{"l":[2,3]}}"#),
    ("the entry below", "a.l = [1], a = ${b}, b.l += 2, b.l = ${a.l} [3]", r#"{"a":{"l":[1,3]},"b":{"l":[1,3]}}"#),
    (
      "an object that refers to itself",
      "0 = ${x.l}, x = {l += 1}, x = ${x} {m = 1}",
      r#"{"0":[1],"x":{"l":[1],"m":1}}"#,
    ),
    ("a field that refers to itself", "0 = ${a.k}, a.k += 8, a = ${a}", r#"{"0":[8],"a":{"k":[8]}}"#),
    ("a child that gives the object", "a.j = {j += 5}, a = ${?a.j} {z = 2}", r#"{"a":{"j":[5],"z":2}}"#),
    ("a path behind a reference", "zz = ${b.k}, a.k += 9, b = ${a}", r#"{"a":{"k":[9]},"b":{"k":[9]},"zz":[9]}"#),
    (
      "a child of a child",
      "a.k += [5, 9], a = ${?b.k.z} {z = {z = ${?a.k}}}",
      r#"{"a":{"k":[[5,9]],"z":{"z":[[5,9]]}}}"#,
    ),
  ]);
}

/// A list as the value of the entry, and an entry with nothing below, stay the cycles of `HOCON.md:684-694`. So does a
/// lookup that starts at the entry of `b`: no field `a` led to it, and `${a.l}` comes back to it through `${b}`.
#[test]
fn an_entry_of_a_referenced_object_without_a_value_below_closes_a_cycle() {
  assert_cycles(&[
    ("a list", "a = {l = [1]}, a = ${b}, b = {l = [${a.l}]}", &["b.l", "a.l", "b.l"]),
    ("nothing below", "a = ${b}, b = {l = ${a.l} [2]}", &["b.l", "a.l", "b.l"]),
    ("a concatenated object", "a = ${b} {m = 1}, b = {l = ${a.l} [2]}", &["b.l", "a.l", "b.l"]),
    ("the concatenated entry read first", "0 = ${a.l}, a = ${b} {m = 1}, b = {l = ${a.l} [2]}", &["b.l", "a.l", "b.l"]),
    ("the entry read first", "0 = ${b.l}, a = {l = [1]}, a = ${b}, b = {l = ${a.l} [2]}", &["b.l", "a.l", "b.l"]),
  ]);
  assert_resolves(&[(
    "an optional reference in the same order",
    "0 = ${b.l}, a = {l = [1]}, a = ${b}, b = {l = ${?a.l} [2]}",
    r#"{"0":[2],"a":{"l":[2]},"b":{"l":[2]}}"#,
  )]);
}

/// A reference to an object that it stands in is a cycle (`HOCON.md:684-694`), and an optional one is missing
/// (`HOCON.md:714-717`). It stays so when another field reads a part of that object and the object is known already.
#[test]
fn a_reference_to_the_object_around_it_is_missing_for_every_reader() {
  assert_resolves(&[
    (
      "a part of an object that refers to itself",
      "b.k = {j = ${?b}, k = 1}, b = ${b}, c = ${b.k}",
      r#"{"b":{"k":{"k":1}},"c":{"k":1}}"#,
    ),
    (
      "a part of an object with another key",
      "b.k = {j = ${?b}, k = 1}, b = ${b} {m = 1}, c = ${b.k}",
      r#"{"b":{"k":{"k":1},"m":1},"c":{"k":1}}"#,
    ),
    (
      "an entry with the same name",
      "b.k = ${a.k}, a.k = {j = 1, z = ${?a}}, a = ${a}",
      r#"{"a":{"k":{"j":1}},"b":{"k":{"j":1}}}"#,
    ),
  ]);
}

/// `a = ${a}` reads all layers of `a` below it, and nothing of any other field. `HOCON.md:197-205` merges the layers of
/// every field, so a field on the way to `a` still adds what stands below its own reference.
#[test]
fn a_self_reference_ends_no_merge_stack_but_its_own() {
  let expected = r#"{"a":{"x":{"j":1}},"b":{"x":{"j":1,"z":3}},"r":{"j":1,"z":3}}"#;
  for (case, layers) in [
    ("required", "a.x.j = 1, a = ${a}, b.x.z = 3, b = ${a}"),
    ("optional", "a.x.j = 1, a = ${?a}, b.x.z = 3, b = ${?a}"),
    ("two self-references", "a.x.j = 1, a = ${a}, a = ${a}, b.x.z = 3, b = ${a}"),
    ("both fields refer to themselves", "a.x.j = 1, a = ${a}, b.x.z = 3, b = ${b}, b = ${a}"),
    ("an object before the reference", "a.x.j = 1, a = ${a}, b = {x.z = 3} ${a}"),
    ("an object after the reference", "a.x.j = 1, a = ${a}, b = ${a} {x.z = 3}"),
    ("two layers with the same key", "a.x.j = 1, a = ${a}, b.x = {j = 2, z = 3}, b = ${a}"),
  ] {
    for reader in ["${b.x}", "${?b.x}"] {
      for hocon in [format!("r = {reader}, {layers}"), format!("{layers}, r = {reader}")] {
        assert_resolves(&[(case, &hocon, expected)]);
      }
    }
  }
}

/// The reference is behind further fields, and each of them has layers of its own.
#[test]
fn every_field_on_the_way_to_a_self_reference_adds_its_layers() {
  assert_resolves(&[
    (
      "two layers below",
      "0 = ${b.x}, a.x.j = 1, a = ${a}, b.x.y = 2, b.x.z = 3, b = ${b}, b = ${a}",
      r#"{"0":{"j":1,"y":2,"z":3},"a":{"x":{"j":1}},"b":{"x":{"j":1,"y":2,"z":3}}}"#,
    ),
    (
      "a concatenation below",
      "0 = ${b.x}, a.x.j = 1, a = ${a}, b.x.y = 2, b = {x.z = 3} ${c}, c.x.w = 4, b = ${a}",
      r#"{"0":{"j":1,"w":4,"y":2,"z":3},"a":{"x":{"j":1}},"b":{"x":{"j":1,"w":4,"y":2,"z":3}},"c":{"x":{"w":4}}}"#,
    ),
    (
      "a field between",
      "0 = ${c.x}, a.x.j = 1, a = ${a}, b.x.z = 3, b = ${a}, c.x.w = 4, c = ${b}",
      r#"{"0":{"j":1,"w":4,"z":3},"a":{"x":{"j":1}},"b":{"x":{"j":1,"z":3}},"c":{"x":{"j":1,"w":4,"z":3}}}"#,
    ),
    (
      "a field inside an object",
      "0 = ${p.b.x}, a.x.j = 1, a = ${a}, p.b.x.z = 3, p = {b = ${a}}",
      r#"{"0":{"j":1,"z":3},"a":{"x":{"j":1}},"p":{"b":{"x":{"j":1,"z":3}}}}"#,
    ),
    (
      "a longer path",
      "0 = ${b.x.y}, a.x.y.j = 1, a = ${a}, b.x.y.z = 3, b = ${a}",
      r#"{"0":{"j":1,"z":3},"a":{"x":{"y":{"j":1}}},"b":{"x":{"y":{"j":1,"z":3}}}}"#,
    ),
  ]);
}

/// The layer of `a` is the current one while the lookup goes through `b` and comes back to `a`. It reads the layers
/// below that one, and the layers of `b` as well.
#[test]
fn a_self_reference_behind_another_field_leaves_that_field_its_layers() {
  assert_resolves(&[
    (
      "a path of the field",
      "0 = ${a.x}, a.x.j = 1, a = ${b}, b.x.z = 3, b = ${a}",
      r#"{"0":{"j":1,"z":3},"a":{"x":{"j":1,"z":3}},"b":{"x":{"j":1,"z":3}}}"#,
    ),
    (
      "a concatenation of the field",
      "0 = ${a.x}, a.x.j = 1, a = {x.z = 3} ${a}",
      r#"{"0":{"j":1,"z":3},"a":{"x":{"j":1,"z":3}}}"#,
    ),
    (
      "an optional reference that stays optional",
      "c.x.w = ${?a.x}, a = ${b}, b = ${?c}, b = ${b} {y = {}}",
      r#"{"a":{"x":{},"y":{}},"b":{"x":{},"y":{}},"c":{"x":{}}}"#,
    ),
  ]);
  let evaluated = resolve("a.x.j = 1, a = ${b.x}, b.x.z = 3, b = ${a}").expect("a value for every field");
  assert_eq!(evaluated.get_int("a.z").expect("the layer of `b`"), 3);
  assert_eq!(evaluated.get_int("a.j").expect("the layer of `a`"), 1);
}

/// The stack of the self-reference itself ends there, since its lower layers are read already. What was read is
/// complete, so an append in it does not see the layers of the fields on the way.
#[test]
fn a_self_reference_ends_its_own_merge_stack() {
  assert_resolves(&[
    ("the field itself", "0 = ${a.k}, a.k += 1, a = ${a}", r#"{"0":[1],"a":{"k":[1]}}"#),
    (
      "another field above it",
      "0 = ${b.k}, a.k += 1, a = ${a}, b.k += 2, b = ${a}",
      r#"{"0":[1],"a":{"k":[1]},"b":{"k":[1]}}"#,
    ),
    (
      "another field between",
      "0 = ${a.k}, a.k += 1, a = ${b}, b.k += 2, b = ${a}",
      r#"{"0":[1],"a":{"k":[1]},"b":{"k":[1]}}"#,
    ),
    ("an object before it", "0 = ${a.k}, a.k += 1, a = {k += 2} ${a}", r#"{"0":[1],"a":{"k":[1]}}"#),
    (
      "an object with an append before it",
      "0 = ${a.x}, a.x.k += 1, a = {x = {k += 2, z = 3}} ${a}",
      r#"{"0":{"k":[1],"z":3},"a":{"x":{"k":[1],"z":3}}}"#,
    ),
    ("two self-references", "0 = ${a.k}, a.k += 1, a = ${a} ${a}", r#"{"0":[1],"a":{"k":[1]}}"#),
    (
      "a layer between two self-references",
      "a = {x = {k += 1}}, a = ${a}, a = {y = {k += 2}}, a = ${a}",
      r#"{"a":{"x":{"k":[1]},"y":{"k":[2]}}}"#,
    ),
  ]);
}

/// A lookup that reads the layers below a self-reference once more takes twice the steps for each self-reference. This
/// document exceeds the default limit then.
#[test]
fn a_lookup_reads_the_layers_below_a_self_reference_once() {
  let resolved = resolve(&format!("a.x.j = 1, {}r = ${{a.x}}", "a = ${a}, ".repeat(15))).expect("within the limit");
  assert_eq!(resolved.get_int("r.j").expect("the layer at the bottom"), 1);
}

/// "If a substitution is hidden by a value that could not be merged with it [...] then it is never evaluated"
/// (`HOCON.md:778-788`).
#[test]
fn a_hidden_substitution_is_never_evaluated() {
  assert_resolves(&[
    ("substitutionHiddenByLiteralNonObjectIsNotEvaluated", "mode = ${nowhere}, mode = on", r#"{"mode":"on"}"#),
    (
      "substitutionInsideObjectHiddenByLiteralNonObjectIsNotEvaluated",
      "web = {mode = ${nowhere}}, web = off",
      r#"{"web":"off"}"#,
    ),
    (
      "substitutionInsideObjectHiddenByNonObjectFromSubstitutionIsNotEvaluated",
      "web = {mode = ${nowhere}}, web = ${state}, state = off",
      r#"{"state":"off","web":"off"}"#,
    ),
    (
      "substitutionHiddenByObjectFromSubstitutionIsNotEvaluated, literal",
      "web = {mode = ${nowhere}}, web = {mode = off}, web = {mode = {tls = true}}",
      r#"{"web":{"mode":{"tls":true}}}"#,
    ),
    (
      "substitutionHiddenByObjectFromSubstitutionIsNotEvaluated, substitution",
      "web = {mode = ${nowhere}}, web = ${base}, web = {mode = {tls = true}}, base = {mode = off}",
      r#"{"base":{"mode":"off"},"web":{"mode":{"tls":true}}}"#,
    ),
    (
      "partiallyShadowedObjectWithInnerDelayedMergeResolves",
      "web = {host = h, port = 80, log = {level = info, level = ${?level}}}, web = ${base}, web = {host = g, port = 81}, \
       base = {}",
      r#"{"base":{},"web":{"host":"g","log":{"level":"info"},"port":81}}"#,
    ),
  ]);
  assert!(
    matches!(
      resolve("web = {mode = ${nowhere}}, web = {port = 80}"),
      Err(ConfigError::UnresolvedSubstitution { path, .. }) if path == "nowhere"
    ),
    "a visible substitution is evaluated"
  );
}

/// The merge stack of an inner field continues in the lower layers of the objects around it.
#[test]
fn a_self_reference_reads_what_the_objects_around_its_field_hold_below() {
  assert_resolves(&[
    (
      "a stack of the field",
      "base = {tags = [0]}, web = ${base}, web = {tags = ${web.tags} [1], tags = ${web.tags} [2]}",
      r#"{"base":{"tags":[0]},"web":{"tags":[0,1,2]}}"#,
    ),
    (
      "a field that another one reads first",
      "base = {tags = [0]}, web = ${base}, web = {tags = ${web.tags} [1]}, all = ${web.tags}",
      r#"{"all":[0,1],"base":{"tags":[0]},"web":{"tags":[0,1]}}"#,
    ),
  ]);
}

/// A self-reference without an earlier definition is an error of its own, so a partial resolve reports it as well.
#[test]
fn a_partial_resolve_looks_back_and_reports_cycles() {
  let options = ResolveOptions::default().with_allow_unresolved(true);
  let resolve = |hocon| Config::parse_str(hocon).expect("valid HOCON").resolve_with(options);
  let partial = resolve("n = 1, n = ${n}, o = ${nowhere}").expect("a partial resolve");
  assert_eq!(partial.to_string(), r#"{"n":1,"o":${nowhere}}"#);
  let cycle = resolve("n = ${n}, o = 1");
  assert!(matches!(&cycle, Err(ConfigError::Cycle { chain }) if *chain == ["n", "n"]), "{cycle:?}");
}

#[test]
fn an_object_lookup_sees_the_layers_below_its_active_child() {
  assert_resolves(&[("reference to parent", "a.x = 1, a.x = ${a}", r#"{"a":{"x":{"x":1}}}"#)]);
}
