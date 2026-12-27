// SPDX-License-Identifier: Apache-2.0

//! Conformance tests for value concatenation, `HOCON.md` "Value concatenation" (#1009).

use fraktor_config_kernel::{value::ConfigValue, Config, ConfigError};

fn json(input: &str) -> String {
  Config::parse_str(input).unwrap_or_else(|err| panic!("{input:?}: {err}")).to_string()
}

fn mixed(input: &str) -> (String, &'static str, &'static str) {
  match Config::parse_str(input) {
    | Err(ConfigError::WrongType { path, expected, actual }) => (path, expected, actual),
    | other => panic!("{input:?}: expected WrongType, got {other:?}"),
  }
}

fn parse_error_line(input: &str) -> usize {
  match Config::parse_str(input) {
    | Err(ConfigError::Parse { origin, .. }) => origin.line(),
    | other => panic!("{input:?}: expected Parse, got {other:?}"),
  }
}

#[test]
fn simple_values_join_with_the_whitespace_between_them() {
  for (value, expected) in [
    (r#"no "quoted part" 7 tail"#, "no quoted part 7 tail"),
    (r#"left   "mid"	right"#, "left   mid\tright"),
    (r#"left"mid"right"#, "leftmidright"),
    (r#""a" "b""#, "a b"),
    (r#"" a" " b ""#, " a  b "),
    ("null and void", "null and void"),
    ("falsehood", "falsehood"),
    ("true false null", "true false null"),
    ("x\u{00A0}\"y\"", "x\u{00A0}y"),
    (r#""""raw \n""" end"#, r"raw \n end"),
    (r#"kept "x" // dropped"#, "kept x"),
    (r#"kept "x"   # dropped"#, "kept x"),
  ] {
    let cfg = Config::parse_str(&format!("k =  {value}  \nnext = 1")).expect(value);
    assert_eq!(cfg.get_value("k").expect(value).type_name(), "string", "{value:?}");
    assert_eq!(cfg.get_string("k"), Ok(expected.to_string()), "{value:?}");
    assert_eq!(cfg.get_int("next"), Ok(1), "{value:?}");
  }
}

#[test]
fn numbers_join_as_written_and_malformed_numbers_are_strings() {
  for value in
    ["1E2 1e2 100", "0.50 x", "9ms", "9 ms", "4.5.6", "4.5.", "2e1e1", "7-e2", "-verbose", "2026-12-23", "08x"]
  {
    let cfg = Config::parse_str(&format!("k = {value}")).expect(value);
    assert_eq!(cfg.get_value("k").expect(value).type_name(), "string", "{value:?}");
    assert_eq!(cfg.get_string("k"), Ok(value.to_string()), "{value:?}");
  }
  for bad in ["2e+1e", "3 + 4", "1e+"] {
    assert_eq!(parse_error_line(&format!("ok = 1\nk = {bad}")), 2, "{bad:?}");
  }
}

#[test]
fn a_single_value_keeps_its_type() {
  assert_eq!(json("a = true \nb = 12 # c\nc = null\nd = 1.5,e = [1] \nf = {}"), {
    r#"{"a":true,"b":12,"c":null,"d":1.5,"e":[1],"f":{}}"#
  });
}

#[test]
fn lists_append_on_one_line() {
  assert_eq!(json("k = [1] [2, 3][] [4]"), r#"{"k":[1,2,3,4]}"#);
  assert_eq!(json("k = [1,\n 2\n] [\n3]"), r#"{"k":[1,2,3]}"#);
  assert_eq!(json("k = [[1] [2]]"), r#"{"k":[[1,2]]}"#);
  assert_eq!(json("k = [[1]\n[2]]"), r#"{"k":[[1],[2]]}"#);
  assert_eq!(parse_error_line("k = [1]\n[2]"), 2);
}

#[test]
fn objects_merge_on_one_line_with_the_right_side_winning() {
  assert_eq!(json("k = { p = 1 } { q = 2 }"), r#"{"k":{"p":1,"q":2}}"#);
  assert_eq!(json("k { p = 1 } { p = 2 } { p = 3 }"), r#"{"k":{"p":3}}"#);
  assert_eq!(json("k = { p { x = 1 } } { p { y = 2 } }"), r#"{"k":{"p":{"x":1,"y":2}}}"#);
  assert_eq!(json("k = { p { x = 1 } } { p = 0, p { y = 2 } }"), r#"{"k":{"p":{"y":2}}}"#);
  assert_eq!(json("k = { p = 1\n} {\nq = 2 }"), r#"{"k":{"p":1,"q":2}}"#);
  assert_eq!(json("k = [{ p = 1 } { q = 2 }]"), r#"{"k":[{"p":1,"q":2}]}"#);
  assert_eq!(json("k = [{ p = 1 }\n{ q = 2 }]"), r#"{"k":[{"p":1},{"q":2}]}"#);
  assert_eq!(parse_error_line("k = { p = 1 }\n{ q = 2 }"), 2);
}

#[test]
fn list_elements_concatenate_until_a_comma_or_newline() {
  assert_eq!(json("k = [ red green 3 ]"), r#"{"k":["red green 3"]}"#);
  assert_eq!(json("k = [ red\n green\n 3 ]"), r#"{"k":["red","green",3]}"#);
  assert_eq!(json("k = [1 2, 3 4\n5]"), r#"{"k":["1 2","3 4",5]}"#);
}

#[test]
fn mixed_kinds_are_rejected_with_the_path_of_the_value() {
  assert_eq!(mixed("k = word { p = 1 }"), ("k".into(), "string", "object"));
  assert_eq!(mixed("k = null { p = 1 }"), ("k".into(), "string", "object"));
  assert_eq!(mixed("k = word [1]"), ("k".into(), "string", "list"));
  assert_eq!(mixed("k = [1] word"), ("k".into(), "list", "string"));
  assert_eq!(mixed("k = { p = 1 } word"), ("k".into(), "object", "string"));
  assert_eq!(mixed("k = [1] { p = 1 }"), ("k".into(), "list", "object"));
  assert_eq!(mixed("k = { p = 1 } [1]"), ("k".into(), "object", "list"));
  assert_eq!(mixed(r#"a.b { "c.d" = [x [1]] }"#), (r#"a.b."c.d""#.into(), "string", "list"));
}

#[test]
fn keys_join_simple_values_and_reject_lists_and_objects() {
  let cfg = Config::parse_str(r#"7 days "a week" = open"#).expect("concatenated key");
  assert_eq!(cfg.get_string(r#""7 days a week""#), Ok("open".into()));
  assert_eq!(parse_error_line("{ { p = 1 } = 2 }"), 1);
  assert_eq!(parse_error_line("{ [ p ] = 2 }"), 1);
}

#[test]
fn a_concatenation_keeps_the_line_of_its_first_value() {
  let cfg = Config::parse_str("a = 1\nk = [1,\n2] [\n3]\ns =\n x \"y\"").expect("origins");
  assert_eq!(cfg.get_value("k").expect("k").origin().line(), 2);
  assert_eq!(cfg.get_value("s").expect("s").origin().line(), 6);
}

#[test]
fn root_values_do_not_concatenate() {
  for bad in ["[1] [2]", "{} {}", "[1] x"] {
    assert!(matches!(ConfigValue::parse_str(bad), Err(ConfigError::Parse { .. })), "{bad:?}");
  }
}

#[test]
fn any_simple_values_join_to_their_texts_and_gaps() {
  let values = [("word", "word"), ("\"q s\"", "q s"), ("1E2", "1E2"), ("-7", "-7"), ("true", "true"), ("null", "null")];
  let gaps = [" ", "   ", "\t", "\u{00A0} "];
  for (first, first_text) in values {
    for (second, second_text) in values {
      for (third, third_text) in values {
        for left in gaps {
          for right in gaps {
            let input = format!("k = {first}{left}{second}{right}{third} ");
            let expected = format!("{first_text}{left}{second_text}{right}{third_text}");
            assert_eq!(Config::parse_str(&input).and_then(|cfg| cfg.get_string("k")), Ok(expected), "{input:?}");
          }
        }
      }
    }
  }
}

#[test]
fn any_split_of_a_list_appends_back_to_the_whole_list() {
  for len in 0..=6_usize {
    let whole: Vec<String> = (0..len).map(|n| n.to_string()).collect();
    for cuts in 0..1_u32 << len {
      let mut parts = vec![Vec::new()];
      for (n, item) in whole.iter().enumerate() {
        if cuts >> n & 1 == 1 {
          parts.push(Vec::new());
        }
        parts.last_mut().expect("part").push(item.as_str());
      }
      let input: String = parts.iter().map(|part| format!("[{}] ", part.join(", "))).collect();
      assert_eq!(json(&format!("k = {input}")), format!(r#"{{"k":[{}]}}"#, whole.join(",")), "{input:?}");
    }
  }
}

#[test]
fn any_objects_merge_to_the_last_value_of_each_leaf() {
  let leaves = ["p.x", "p.y", "q"];
  let object = |mask: usize, value: usize| -> String {
    let fields = leaves.iter().enumerate().filter(|(n, _)| mask >> n & 1 == 1);
    format!("{{ {} }} ", fields.map(|(_, leaf)| format!("{leaf} = {value}, ")).collect::<String>())
  };
  for masks in 0..1_usize << 9 {
    let parts = [masks & 7, masks >> 3 & 7, masks >> 6];
    let input: String = parts.iter().enumerate().map(|(n, mask)| object(*mask, n)).collect();
    let cfg = Config::parse_str(&format!("k = {input}")).expect(&input);
    for (n, leaf) in leaves.iter().enumerate() {
      let last = parts.iter().rposition(|mask| mask >> n & 1 == 1).map(|part| part as i32);
      assert_eq!(cfg.get_int(&format!("k.{leaf}")).ok(), last, "{leaf} in {input:?}");
    }
  }
}

#[test]
fn any_two_values_concatenate_only_when_their_kinds_match() {
  let kinds: [(&str, &[&str]); 3] = [
    ("string", &["word", "\"[1]\"", "12", "false", "null"]),
    ("list", &["[]", "[1]", "[{}]"]),
    ("object", &["{}", "{ p = 1 }", "{ p { q = [1] } }"]),
  ];
  for (left_kind, lefts) in kinds {
    for (right_kind, rights) in kinds {
      for (left, right) in lefts.iter().flat_map(|left| rights.iter().map(move |right| (left, right))) {
        let input = format!("a.k = {left} {right}");
        if left_kind == right_kind {
          assert!(Config::parse_str(&input).is_ok(), "{input:?}");
        } else {
          assert_eq!(mixed(&input), ("a.k".to_string(), left_kind, right_kind), "{input:?}");
        }
      }
    }
  }
}
