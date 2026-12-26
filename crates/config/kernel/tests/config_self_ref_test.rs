// SPDX-License-Identifier: Apache-2.0

//! Self-referential substitution tests for the scoped resolver (#1015).

use fraktor_config_kernel::{Config, ConfigError};

/// Renders the whole resolved document, or the kind of the failure.
fn outcome(hocon: &str) -> String {
  match Config::parse_str(hocon).expect("parse").resolve() {
    | Ok(config) => config.root().to_string(),
    | Err(ConfigError::Cycle { .. }) => "cycle".to_string(),
    | Err(ConfigError::UnresolvedSubstitution { path, .. }) => format!("unresolved {path}"),
    | Err(other) => panic!("hocon=`{hocon}`: {other:?}"),
  }
}

fn assert_outcomes(cases: &[(&str, &str)]) {
  let wrong: Vec<String> = cases
    .iter()
    .map(|(hocon, expected)| (hocon, expected, outcome(hocon)))
    .filter(|(_, expected, actual)| *expected != actual)
    .map(|(hocon, expected, actual)| format!("`{hocon}`\n  expected {expected}\n  actual   {actual}"))
    .collect();
  assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

// Counterexample 1 of the abandoned global-cache design.
#[test]
fn alias_of_a_field_whose_cycle_passes_through_a_list() {
  assert_outcomes(&[("a=${b}\nb=1\nb=${a}\nb=${c}\nc=[${b}]", r#"{"a":[1],"b":[1],"c":[1]}"#)]);
}

// Counterexample 2: the partial value of `a` inside the merge of `b` is not the value of `a`.
#[test]
fn nested_delayed_merges_do_not_leak_a_partial_alias() {
  assert_outcomes(&[("a=${b}\nb.x=${?c}\nb.x=${?c}\nb=${?a}\nc=${?b}\nc={}", r#"{"a":{"x":{}},"b":{"x":{}},"c":{}}"#)]);
}

// Counterexample 3: `${p}` inside `p.b` keeps seeing the definition of `p` below `${c}`.
#[test]
fn child_path_through_a_substitution_keeps_the_parent_restriction() {
  assert_outcomes(&[(
    "a=${p.b}\np.b=1\np=${c}\nc={b=[${p}]}",
    r#"{"a":[{"b":1}],"c":{"b":[{"b":1}]},"p":{"b":[{"b":1}]}}"#,
  )]);
}

// Counterexample 4: optional cycles unwind to a missing value.
#[test]
fn optional_cycles_count_as_missing_values() {
  assert_outcomes(&[
    ("a=${?a}", "{}"),
    ("a=${?b}\nb=${?a}", "{}"),
    ("a=1\na=${?a}", r#"{"a":1}"#),
    ("o={a={x=${?o.a}, y=1}}", r#"{"o":{"a":{"y":1}}}"#),
    ("a={l=[${?a}, 2]}", r#"{"a":{"l":[2]}}"#),
    (
      "o.x={p=1}\no.x=${?o.x} {q=[${?o.x.p}]}\nl=[${?o.x}, ${?m}]",
      r#"{"l":[{"p":1,"q":[1]}],"o":{"x":{"p":1,"q":[1]}}}"#,
    ),
    ("a={x=1}\na={x=${?a}}", r#"{"a":{"x":1}}"#),
  ]);
}

// HOCON.md "Self-Referential Substitutions": a self reference reads the earlier definitions.
#[test]
fn self_references_look_back() {
  assert_outcomes(&[
    ("p=x\np=${p}y\np=${p}z", r#"{"p":"xyz"}"#),
    ("l=[1]\nl=${l} [2]\nl=${l} [3]", r#"{"l":[1,2,3]}"#),
    ("a={b=1}\na=${a} {c=2}", r#"{"a":{"b":1,"c":2}}"#),
    ("a=1\nb=2\na=${b}\nb=${a}", r#"{"a":1,"b":1}"#),
    ("bar={foo=42, baz=${bar.foo}}\nbar={foo=43}", r#"{"bar":{"baz":43,"foo":43}}"#),
  ]);
}

#[test]
fn required_self_references_without_an_earlier_value_are_cycles() {
  assert_outcomes(&[
    ("a=${a}", "cycle"),
    ("a=${a}b", "cycle"),
    ("a=${b}\nb=${a}", "cycle"),
    ("a={b=${a}}", "cycle"),
    ("a=${?b}\nb=${m}", "unresolved m"),
  ]);
}

// `a.x` has two merge stacks: its own definitions, and those below `${?c}` that `a` gives it. A shorter
// one of them does not replace the other, so `a.x` keeps the one value of its last definition `${?c.x}`.
#[test]
fn restrictions_from_unrelated_merge_stacks_do_not_replace_each_other() {
  assert_outcomes(&[
    ("a=${?c}\na.x={}\na.x=${?c.x}\nc.x=[${?a}]", r#"{"a":{"x":[]},"c":{"x":[]}}"#),
    ("b=${?a}\nb={x=${?b.x}}\nb.x=${?a.x}\na.x=[${?b}]", r#"{"a":{"x":[]},"b":{"x":[]}}"#),
  ]);
}

// `c.y` looks forward to the final `b.x`. The copy of `c` in `b` must not bring back `b.x` below `${c}`.
#[test]
fn completed_fields_keep_their_value_inside_a_restricted_ancestor() {
  assert_outcomes(&[
    (
      "a=0\na=${c.y}\nb={x=1}\nb=${c}\nc={x=2,y=${b.x}}\nz=${c.y}",
      r#"{"a":2,"b":{"x":2,"y":2},"c":{"x":2,"y":2},"z":2}"#,
    ),
    (
      "a=0\na=${c.n.y}\nb={x=1}\nb=${c}\nc={x=2,n={y=${b.x}}}\nz=${c.n.y}",
      r#"{"a":2,"b":{"n":{"y":2},"x":2},"c":{"n":{"y":2},"x":2},"z":2}"#,
    ),
    (
      "a=0\na=${c.y}\nb={x=1}\nb=${c}\nc={y=0}\nc={x=2,y=${b.x}}\nz=${c.y}",
      r#"{"a":2,"b":{"x":2,"y":2},"c":{"x":2,"y":2},"z":2}"#,
    ),
    (
      "a=0\na=${c.y.k}\nb={x=1}\nb=${c}\nc={x=2,y={k=${b.x}}}\nd=${b.y}\nz=${c.y}",
      r#"{"a":2,"b":{"x":2,"y":{"k":2}},"c":{"x":2,"y":{"k":2}},"d":{"k":2},"z":{"k":2}}"#,
    ),
  ]);
}

// `a` is only an alias of `b`. The value that `a` shows while `b.x` is evaluated is not its final
// value.
#[test]
fn aliases_of_an_object_show_the_final_values_of_its_fields() {
  assert_outcomes(&[
    ("a=${b}\nb.x=1\nb.x=${c}\nc=1\nc=${a}", r#"{"a":{"x":{"x":1}},"b":{"x":{"x":1}},"c":{"x":{"x":1}}}"#),
    (
      "a=${d}\nd=${b}\nb.x=1\nb.x=${c}\nc=1\nc=${a}",
      r#"{"a":{"x":{"x":1}},"b":{"x":{"x":1}},"c":{"x":{"x":1}},"d":{"x":{"x":1}}}"#,
    ),
    (
      "a={z=0}\na=${b}\nb.x=1\nb.x=${c}\nc=1\nc=${a}",
      r#"{"a":{"x":{"z":0},"z":0},"b":{"x":{"z":0}},"c":{"x":{"z":0},"z":0}}"#,
    ),
    (
      "a=${b} {z=0}\nb.x=1\nb.x=${c}\nc=1\nc=${a}",
      r#"{"a":{"x":{"x":1,"z":0},"z":0},"b":{"x":{"x":1,"z":0}},"c":{"x":{"x":1,"z":0},"z":0}}"#,
    ),
  ]);
}

// A list, a concatenation or a nested object can show an earlier value of a field, too. An alias of it
// waits for the final value of its target.
#[test]
fn aliases_of_any_value_show_the_final_value_of_their_target() {
  assert_outcomes(&[
    ("a=${b}\nb=[${?c}]\nc.x=[${?a}]\nc=${a}\nc.x=[${?b}]", r#"{"a":[],"b":[],"c":{"x":[[]]}}"#),
    ("a=${d}\nd=${b}\nb=[${?c}]\nc.x=[${?a}]\nc=${a}\nc.x=[${?b}]", r#"{"a":[],"b":[],"c":{"x":[[]]},"d":[]}"#),
    ("a=[${b}]\nb=[${?c}]\nc.x=[${?a}]\nc=${a}\nc.x=[${?b}]", r#"{"a":[[]],"b":[],"c":{"x":[[]]}}"#),
    ("a=${b} [7]\nb=[${?c}]\nc.x=[${?a}]\nc=${a}\nc.x=[${?b}]", r#"{"a":[7],"b":[],"c":{"x":[[]]}}"#),
    ("a=${b}\nb={k=${?c}}\nc.x=[${?a}]\nc=${a}\nc.x=[${?b}]", r#"{"a":{},"b":{},"c":{"k":{"x":[]},"x":[{}]}}"#),
    ("a=${b}\nb=p${?c}q\nc=1\nc=${a}", r#"{"a":"p1q","b":"p1q","c":"p1q"}"#),
    // `b` gets its final value before its alias `a`.
    ("a=${b}\nb=[${?c}]\nc.x=[${?a}]\nc=${a}\nc.y=1", r#"{"a":[{"x":[]}],"b":[{"x":[]}],"c":{"y":1}}"#),
  ]);
}

// A value that was found while a field showed only its earlier definitions is not the value of the
// document, so an alias of a child path waits for the final value of the child.
#[test]
fn aliases_of_a_child_path_show_the_final_value_of_the_child() {
  assert_outcomes(&[
    ("a=${b.x}\nb=${c}\nc.x=0\nc=${a}\nc.x=1", r#"{"a":1,"b":{"x":1},"c":{"x":1}}"#),
    ("a=${b.x}\nb=${c} {z=2}\nc.x=0\nc=${a}\nc.x=1", r#"{"a":1,"b":{"x":1,"z":2},"c":{"x":1}}"#),
    ("a=${b.x}\nb=${d}\nd=${c}\nc.x=0\nc=${a}\nc.x=1", r#"{"a":1,"b":{"x":1},"c":{"x":1},"d":{"x":1}}"#),
    ("a=${b.x}\nb=${d}\nd.x=${c}\nc=0\nc=${a}\nc=1", r#"{"a":1,"b":{"x":1},"c":1,"d":{"x":1}}"#),
    ("a=${b.x.y}\nb.x=${c}\nc.y=0\nc=${a}\nc.y=1", r#"{"a":1,"b":{"x":{"y":1}},"c":{"y":1}}"#),
    ("a=[${b.x}]\nb=${c}\nc.x=0\nc=${a}\nc.x=1", r#"{"a":[1],"b":{"x":1},"c":{"x":1}}"#),
    ("a=[{k=${b.x}}]\nb=${c}\nc.x=0\nc=${a}\nc.x=1", r#"{"a":[{"k":1}],"b":{"x":1},"c":{"x":1}}"#),
    ("a=[${b}]\nb=[${?c}]\nc.x=[${?a}]\nc=${a}\nc.y=1", r#"{"a":[[{"x":[]}]],"b":[{"x":[]}],"c":{"y":1}}"#),
  ]);
}

// `b` shows `[]` while `c` shows only `1`, and it does not keep that value when `a` has it as well. The
// aliases of `b` then wait for the final value of `b`.
#[test]
fn aliases_of_a_list_that_refers_to_them_show_its_final_value() {
  assert_outcomes(&[
    ("a=${b}\nb=[${?a}]\nc=1\nc=${b}", r#"{"a":[],"b":[],"c":[]}"#),
    ("a=${d}\nd=${b}\nb=[${?a}]\nc=1\nc=${b}", r#"{"a":[],"b":[],"c":[],"d":[]}"#),
    ("a=${b}\nb=[${?a}]\nd=${b}\nc=1\nc=${d}", r#"{"a":[],"b":[],"c":[],"d":[]}"#),
    ("a=${b}\nb={k=[${?a}]}\nc=1\nc=${b}", r#"{"a":{"k":[]},"b":{"k":[]},"c":{"k":[]}}"#),
    ("a=1\na=${y}\ny=[${?z}]\nz=${y}", r#"{"a":[],"y":[],"z":[]}"#),
  ]);
}

// The search for a parent that leads back ends when two parents refer to children of each other.
#[test]
fn parents_that_refer_to_children_of_each_other_resolve() {
  assert_outcomes(&[
    (
      "a=${b.x}\nb=${?c.p} {x=1}\nc=${?b.q} {w=1}\nd=0\nd=${a}\na=${?d}\na=${b.x}",
      r#"{"a":1,"b":{"x":1},"c":{"w":1},"d":1}"#,
    ),
    ("a=0\na=${d}\nd=${b.x}\nb=${?c.p} {x=${?a}}\nc=${?b.q} {w=1}", r#"{"a":0,"b":{"x":0},"c":{"w":1},"d":0}"#),
  ]);
}

// Each link needs several evaluations, but it is one substitution of the 64 that the default options allow.
#[test]
fn container_chains_within_the_substitution_depth_resolve() {
  for (open, close) in [("[", "]"), ("{x=", "}"), ("[", "] [2]")] {
    for links in [59, 63] {
      let mut document: String =
        (0..links).map(|link| format!("a{link:02}={open}${{a{:02}}}{close}\n", link + 1)).collect();
      document.push_str(&format!("a{links:02}=[1]"));
      let resolved = Config::parse_str(&document).expect("parse").resolve();
      assert!(resolved.is_ok(), "{links} links of `{open}{close}`: {resolved:?}");
      let text = resolved.expect("resolved").root().get("a00").expect("a00").to_string();
      assert_eq!(text.matches("[1]").count(), 1, "{text}");
    }
  }
}

// The native recursion is bounded, so a long chain of self references fails instead of overflowing.
#[test]
fn long_self_reference_chains_fail_with_a_limit() {
  let chain = |links: usize| format!("a=x\n{}", "a=${a}y\n".repeat(links));
  let short = Config::parse_str(&chain(100)).expect("parse").resolve().expect("within the limit");
  assert_eq!(short.get_string("a").expect("string"), format!("x{}", "y".repeat(100)));
  let long = Config::parse_str(&chain(400)).expect("parse").resolve();
  assert!(matches!(long, Err(ConfigError::ExpansionExceeded { limit: 1728 })), "{long:?}");
}
