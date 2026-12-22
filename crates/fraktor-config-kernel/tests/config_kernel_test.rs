// SPDX-License-Identifier: Apache-2.0

//! Conformance and property tests covering all CFG-03 (#1006) inventory cases.

use std::collections::BTreeMap;

use fraktor_config_domain::text::{NestingBudget, PathExpr};
use fraktor_config_kernel::{
  value::{ConfigObject, ConfigPath, ConfigValue, FiniteF64, Origin},
  Config, ConfigError,
};

fn finite(value: f64) -> FiniteF64 {
  FiniteF64::new(value).expect("finite double")
}

#[test]
fn valid_json_and_render_round_trip_property() {
  for doc in [
    r#"{}"#,
    r#"{"a":1,"b":"hello","c":true,"d":false,"e":null,"neg":-42,"zero":0,"frac":3.5,"exp":1.25e-2}"#,
    r#"{"nested":{"x":[1,"two",true,null,{"deep":9}]},"dup":1,"dup":2}"#,
    r#"{"esc":"q\"s\\n\nt\tc\u0001b\u03b1e\uD83D\uDE00"}"#,
    "{\n  \"l2\": 2,\n  \"l3\": {\n    \"l4\": \"ok\"\n  }\n}",
  ] {
    let parsed = Config::parse_str(doc).expect("valid JSON");
    assert_eq!(parsed, Config::parse_str(&parsed.to_string()).expect("reparse"));
  }
  for s in ["", "plain", "quote\"back\\slash", "\x08\x0c\n\r\t\x00\x1f", "日本語😀"] {
    let json = ConfigValue::String(s.to_string(), Origin::new("test", 1)).render_json();
    assert_eq!(Config::parse_str(&format!(r#"{{"s":{json}}}"#)).expect("p").get_string("s"), Ok(s.into()));
  }
}

#[test]
fn invalid_json_reports_accurate_line_numbers() {
  for (input, line) in [
    ("[]", 1),
    ("42", 1),
    ("{", 1),
    (r#"{"a" 1}"#, 1),
    (r#"{"a":01}"#, 1),
    (r#"{"a":.5}"#, 1),
    (r#"{"a":"\x"}"#, 1),
    (r#"{"a":truefoo}"#, 1),
    ("{\n\"a\":1,\n\"b\":\"\\uD800\"\n}", 3),
    ("{\n\"a\":1 \"b\":2\n}", 2),
    ("{\n\"a\":1\n}\ntrailing", 4),
  ] {
    let err = Config::parse_str(input).unwrap_err();
    assert!(matches!(&err, ConfigError::Parse { origin, .. } if origin.line() == line) && !err.to_string().is_empty());
  }
  for (doc, b) in [
    (r#"{"a":{"b":{"c":1}}}"#, NestingBudget::new(2, 4096, 1024)),
    (r#"{"abcdef":12345}"#, NestingBudget::new(32, 8, 1024)),
    (r#"{"a":1,"b":2}"#, NestingBudget::new(32, 4096, 3)),
  ] {
    assert!(matches!(Config::parse_str_with_budget(doc, b), Err(ConfigError::Parse { .. })));
  }
}

#[test]
fn config_path_operations_and_round_trip_property() {
  let a_b = ConfigPath::parse("a.b").expect("a.b");
  let one = ConfigPath::from_segments(vec!["a".into()]).expect("a");
  assert_eq!(a_b, ConfigPath::from_segments(vec!["a".into(), "b".into()]).expect("segs"));
  assert_eq!((a_b.len(), a_b.is_empty(), a_b.last(), a_b.parent(), one.parent()), (2, false, "b", Some(one), None));
  let prefix = ConfigPath::parse("root").expect("root");
  let combined = a_b.prepend(&prefix).expect("prepend");
  assert_eq!((combined.render(), combined.to_string()), ("root.a.b".into(), "root.a.b".into()));
  assert!(combined.starts_with(&prefix) && !combined.starts_with(&ConfigPath::parse("other").expect("o")));
  assert_eq!(ConfigPath::parse(r#""""a.b""".c"#).expect("triple").segments(), &["a.b", "c"]);
  assert_eq!(ConfigPath::parse("  a . b  ").expect("ws").segments(), &["a", "b"]);
  for raw in [&["simple"][..], &["a", "b"], &["a.b", "c"], &[""], &["has space", "q\"x"], &["a//b", "k$v"]] {
    let path = ConfigPath::from_segments(raw.iter().map(|s| (*s).to_string()).collect()).expect("segs");
    assert_eq!(path, ConfigPath::parse(&path.render()).expect("reparse"));
  }
  for bad in ["", ".", "..", ".a", "a.", "a..b", "   ", "a. .b", "\"unclosed", "a.\"\\x\"", "a$b", "a//b"] {
    assert!(matches!(ConfigPath::parse(bad), Err(ConfigError::BadPath { .. })));
  }
  assert!(matches!(ConfigPath::from_segments(Vec::new()), Err(ConfigError::BadPath { .. })));
  assert!(matches!(ConfigPath::from_segments(vec!["a".into(); 65]), Err(ConfigError::BadPath { .. })));
}

#[test]
fn config_path_decodes_concatenated_fragments_and_internal_whitespace() {
  let cfg = Config::parse_str(r#"{"hello world":42,"foo bar":{"baz.quxquux":7},"a b":9,"prea\".bpost":11}"#)
    .expect("spaced keys");
  assert_eq!(cfg.get_int("hello world"), Ok(42));
  assert_eq!(cfg.get_int(r#"hello" world""#), Ok(42));
  assert_eq!(cfg.get_int(r#""hello "world"#), Ok(42));
  assert_eq!(cfg.get_int(r#"  foo bar  .  "baz.qux"quux  "#), Ok(7));
  assert_eq!(cfg.get_int(r#"  "a" "b"  "#), Ok(9));
  assert_eq!(cfg.get_int(r#"pre"""a".b"""post"#), Ok(11));

  for (expr, expected) in [
    ("hello world", vec!["hello world"]),
    (r#"hello" world""#, vec!["hello world"]),
    (r#""hello "world"#, vec!["hello world"]),
    (r#""a""b""#, vec!["ab"]),
    (r#"  "a" "b"  "#, vec!["a b"]),
    (r#"  foo bar  .  "baz.qux"quux  "#, vec!["foo bar", "baz.quxquux"]),
    (r#""""a.b"""c"#, vec!["a.bc"]),
    (r#""""a""" "b.c".d"#, vec!["a b.c", "d"]),
    (r#""""foo""""bar"#, vec!["foo\"bar"]),
    (r#""""a"""b"""c""""#, vec!["abc"]),
    (r#"""""""."".""a"#, vec!["", "", "a"]),
    (r#"  "" a  "#, vec![" a"]),
  ] {
    let parsed = ConfigPath::parse(expr).expect(expr);
    assert_eq!(parsed.segments(), expected.as_slice(), "expr={expr}");
    assert_eq!(ConfigPath::parse(&parsed.render()), Ok(parsed));
  }

  for bad in ["a\nb", "\na", "a\n", "a \n b", "hello // world", "a\"\\x\"b"] {
    assert!(matches!(ConfigPath::parse(bad), Err(ConfigError::BadPath { .. })), "expected BadPath for {bad:?}");
  }
}

#[test]
fn parse_str_with_budget_fails_fast_on_huge_string_literal() {
  let huge = format!("{{\"{}\":1}}", "a".repeat(250_000));
  for (budget, expected_reason) in [
    (NestingBudget::new(32, 1_000_000, 0), "document token limit exceeded"),
    (NestingBudget::new(32, 1_000_000, 1), "document token limit exceeded"),
    (NestingBudget::new(32, 16, 100), "document byte limit exceeded"),
  ] {
    let err = Config::parse_str_with_budget(&huge, budget).unwrap_err();
    assert!(matches!(&err, ConfigError::Parse { reason, .. } if reason == expected_reason), "got {err:?}");
  }
}

#[test]
fn config_path_prepend_enforces_max_depth() {
  let half = PathExpr::MAX_DEPTH / 2;
  let prefix = ConfigPath::from_segments((0..half).map(|i| format!("p{i}")).collect()).expect("prefix");
  let suffix =
    ConfigPath::from_segments((0..(PathExpr::MAX_DEPTH - half)).map(|i| format!("s{i}")).collect()).expect("suffix");
  let max_path = suffix.prepend(&prefix).expect("combined path at MAX_DEPTH");
  assert_eq!(max_path.len(), PathExpr::MAX_DEPTH);
  assert_eq!(ConfigPath::parse(&max_path.render()), Ok(max_path.clone()));

  let one = ConfigPath::parse("extra").expect("extra");
  let over_from_max = one.prepend(&max_path);
  assert!(matches!(
    over_from_max,
    Err(ConfigError::BadPath { ref reason, .. }) if reason == "path depth exceeds maximum"
  ));
  let over_from_prefix = max_path.prepend(&one);
  assert!(matches!(
    over_from_prefix,
    Err(ConfigError::BadPath { ref reason, .. }) if reason == "path depth exceeds maximum"
  ));
}

#[test]
fn config_value_origin_and_numeric_equality() {
  let (o1, o2) = (Origin::new("doc.json", 1), Origin::new("doc.json", 1).with_line(2));
  assert!(o1 == Origin::new("doc.json", 1) && o1 != o2 && Origin::new("s", 0).to_string() == "s");
  assert_eq!((o1.description(), o1.line(), o1.to_string().as_str()), ("doc.json", 1, "doc.json: 1"));
  assert_eq!(ConfigValue::Int(42, o1.clone()), ConfigValue::Double(finite(42.0), o2.clone()));
  assert_eq!(ConfigValue::Double(finite(42.0), o2.clone()), ConfigValue::Int(42, o1.clone()));
  assert_ne!(ConfigValue::Int(42, o1.clone()), ConfigValue::Double(finite(42.5), o1.clone()));
  assert_ne!(
    ConfigValue::Int((1_i64 << 53) + 1, o1.clone()),
    ConfigValue::Double(finite((1_i64 << 53) as f64), o1.clone())
  );
  assert_eq!(ConfigValue::Int(i64::MIN, o1.clone()), ConfigValue::Double(finite(i64::MIN as f64), o1.clone()));
  assert_eq!(ConfigValue::Int(42, o2.clone()).origin(), &o2);
  let m1 = BTreeMap::from([("k".to_string(), ConfigValue::Int(1, o1.clone()))]);
  let m2 = BTreeMap::from([("k".to_string(), ConfigValue::Double(finite(1.0), o2.clone()))]);
  let (obj1, obj2) = (ConfigObject::new(m1, o1.clone()), ConfigObject::new(m2, o2.clone()));
  assert_eq!((obj1.len(), obj1.is_empty(), obj1.entries().len()), (1, false, 1));
  assert_eq!(ConfigValue::Object(obj1), ConfigValue::Object(obj2));
  assert_eq!(
    ConfigValue::List(vec![ConfigValue::Int(1, o1.clone())], o1.clone()),
    ConfigValue::List(vec![ConfigValue::Double(finite(1.0), o2.clone())], o2)
  );
  assert!(!ConfigValue::Null(o1).to_string().is_empty());
}

#[test]
fn round_trip_numbers_through_string_and_integer_range_checks() {
  let cfg = Config::parse_str(r#"{"z":0,"mn32":-2147483648,"mx32":2147483647,"ov32":2147483648,"un32":-2147483649,"mx64":9223372036854775807,"mn64":-9223372036854775808,"huge":99999999999999999999999999,"f":3.75,"nf":-3.75,"si":"123","sov":"3000000000","sd":"1.5e2"}"#).expect("nums");
  for (k, v) in [("z", 0), ("mn32", i32::MIN), ("mx32", i32::MAX), ("f", 3), ("nf", -3), ("si", 123)] {
    assert_eq!(cfg.get_int(k), Ok(v));
  }
  for k in ["ov32", "un32", "sov"] {
    assert!(matches!(cfg.get_int(k), Err(ConfigError::BadValue { .. })));
  }
  for (k, v) in [("ov32", 2_147_483_648), ("mx64", i64::MAX), ("mn64", i64::MIN), ("sov", 3_000_000_000)] {
    assert_eq!(cfg.get_long(k), Ok(v));
  }
  assert!(matches!(cfg.get_long("huge"), Err(ConfigError::BadValue { .. })) && cfg.get_double("sd") == Ok(150.0));
  for k in ["z", "mn32", "mx32", "mx64", "mn64", "f", "nf"] {
    let re = Config::parse_str(&format!(r#"{{"v":{}}}"#, cfg.get_string(k).expect("s"))).expect("re");
    assert_eq!(re.get_value("v").expect("v"), cfg.get_value(k).expect("o"));
  }
}

#[test]
fn get_int_and_get_long_check_bounds_before_truncation() {
  let doc = r#"{
    "hi_num": 2147483647.9, "lo_num": -2147483648.9,
    "hi_str": "2147483647.9", "lo_str": "-2147483648.9",
    "hi_eps": "2147483647.0000000001", "hi_eps2": "2147483647.0000000000000001",
    "lo_eps": "-2147483648.0000000000000001",
    "hi_sci": "2.1474836479e9", "lo_sci": "-2.1474836489e9",
    "max_d": 2147483647.0, "min_d": -2147483648.0,
    "max_s": "2147483647.0", "min_s": "-2147483648.0", "sci_max": "21474836470e-1",
    "pos_f": 42.9, "neg_f": -42.9, "pos_s": "42.9", "neg_s": "-42.9",
    "near_max": 2147483646.9, "near_min": -2147483647.9,
    "tiny_pos": "0.9", "tiny_neg": "-0.9", "zero_sci": "0.0e999999",
    "l_hi_num": 9223372036854775807.9, "l_lo_num": -9223372036854777856.0,
    "l_hi_str": "9223372036854775807.9", "l_lo_str": "-9223372036854775808.9",
    "l_hi_eps": "9223372036854775807.0000000000000001", "l_lo_eps": "-9223372036854775808.0000000000000001",
    "l_huge": "1e10000", "l_tiny": "1e-10000",
    "l_max_s": "9223372036854775807.0", "l_min_s": "-9223372036854775808.0",
    "l_near_max": "9223372036854775806.9", "l_near_min": "-9223372036854775807.9"
  }"#;
  let cfg = Config::parse_str(doc).expect("bounds doc");
  for k in ["hi_num", "lo_num", "hi_str", "lo_str", "hi_eps", "hi_eps2", "lo_eps", "hi_sci", "lo_sci"] {
    assert!(matches!(cfg.get_int(k), Err(ConfigError::BadValue { .. })), "expected BadValue for get_int({k})");
  }
  for (k, expected) in [
    ("max_d", i32::MAX),
    ("min_d", i32::MIN),
    ("max_s", i32::MAX),
    ("min_s", i32::MIN),
    ("sci_max", i32::MAX),
    ("pos_f", 42),
    ("neg_f", -42),
    ("pos_s", 42),
    ("neg_s", -42),
    ("near_max", 2_147_483_646),
    ("near_min", -2_147_483_647),
    ("tiny_pos", 0),
    ("tiny_neg", 0),
    ("zero_sci", 0),
  ] {
    assert_eq!(cfg.get_int(k), Ok(expected), "unexpected get_int({k})");
  }
  for k in ["l_hi_num", "l_lo_num", "l_hi_str", "l_lo_str", "l_hi_eps", "l_lo_eps", "l_huge"] {
    assert!(matches!(cfg.get_long(k), Err(ConfigError::BadValue { .. })), "expected BadValue for get_long({k})");
  }
  for (k, expected) in [
    ("l_max_s", i64::MAX),
    ("l_min_s", i64::MIN),
    ("l_near_max", 9_223_372_036_854_775_806),
    ("l_near_min", -9_223_372_036_854_775_807),
    ("l_tiny", 0),
  ] {
    assert_eq!(cfg.get_long(k), Ok(expected), "unexpected get_long({k})");
  }
}

#[test]
fn non_finite_doubles_are_rejected_and_rendered_doubles_round_trip() {
  for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
    assert_eq!(FiniteF64::new(bad), None);
  }
  let origin = Origin::new("manual", 1);
  for raw in [0.0, -0.0, 42.0, 3.5, -12.25, f64::MIN, f64::MAX, f64::MIN_POSITIVE, 5e-324] {
    let d = FiniteF64::new(raw).expect("finite double");
    assert_eq!(d.get(), raw);
    let val = ConfigValue::Double(d, origin.clone());
    let json = val.render_json();
    assert!(!json.contains("NaN") && !json.contains("inf"));
    let obj = ConfigObject::new(BTreeMap::from([("v".to_string(), val.clone())]), origin.clone());
    let cfg = Config::from_object(obj);
    let reparsed = Config::parse_str(&cfg.to_string()).expect("rendered JSON must reparse");
    assert_eq!(reparsed.get_value("v"), Ok(val));
    assert_eq!(reparsed.get_double("v"), Ok(raw));
  }
}

#[test]
fn public_api_empty_has_path_null_and_typed_queries() {
  let empty = Config::empty();
  assert!(empty == Config::parse_str("{}").expect("e") && empty.root().is_empty());
  assert!(
    empty.has_path("a") == Ok(false)
      && empty.has_path_or_null("a") == Ok(false)
      && matches!(empty.get_value("a"), Err(ConfigError::Missing { .. }))
  );
  let cfg = Config::parse_str(r#"{"s":"hi","bt":true,"by":"yes","bo":"on","bn":"no","bf":"off","n":42,"d":2.5,"nil":null,"l":[1,2],"sub":{"k":"v","ni":null},"a.b":"dot"}"#).expect("doc");
  for (k, v) in [("s", "hi"), ("n", "42"), ("bt", "true"), (r#""a.b""#, "dot")] {
    assert_eq!(cfg.get_string(k), Ok(v.into()));
  }
  for (k, v) in [("bt", true), ("by", true), ("bo", true), ("bn", false), ("bf", false)] {
    assert_eq!(cfg.get_bool(k), Ok(v));
  }
  assert_eq!(
    (cfg.get_double("n"), cfg.get_double("d"), cfg.get_config("sub").expect("s").get_string("k")),
    (Ok(42.0), Ok(2.5), Ok("v".into()))
  );
  for (k, hp, hpn) in [
    ("n", true, true),
    ("nil", false, true),
    ("sub.ni", false, true),
    ("missing", false, false),
    ("nil.c", false, false),
    ("n.c", false, false),
  ] {
    assert_eq!((cfg.has_path(k), cfg.has_path_or_null(k)), (Ok(hp), Ok(hpn)));
  }
  assert_eq!((cfg.get_is_null("nil"), cfg.get_is_null("n")), (Ok(true), Ok(false)));
  assert!(
    matches!(cfg.get_is_null("missing"), Err(ConfigError::Missing { .. }))
      && matches!(cfg.get_is_null("nil.c"), Err(ConfigError::Missing { .. }))
  );
  assert!(
    matches!(cfg.get_value("nil"), Ok(ConfigValue::Null(_)))
      && matches!(cfg.get_int(".."), Err(ConfigError::BadPath { .. }))
  );
  assert!([
    cfg.get_string("nil").err(),
    cfg.get_bool("nil").err(),
    cfg.get_int("nil").err(),
    cfg.get_long("nil").err(),
    cfg.get_double("nil").err(),
    cfg.get_config("nil").err()
  ]
  .iter()
  .all(|e| matches!(e, Some(ConfigError::Null { .. }))));
  assert!([
    cfg.get_string("l").err(),
    cfg.get_bool("s").err(),
    cfg.get_int("s").err(),
    cfg.get_double("s").err(),
    cfg.get_config("n").err(),
    cfg.get_int("n.c").err()
  ]
  .iter()
  .all(|e| matches!(e, Some(ConfigError::WrongType { .. }))));
}

#[test]
fn hocon_comments_omitted_braces_separators_and_implied_commas() {
  assert_eq!(
    (Config::parse_str(""), Config::parse_str("  # c1\n  // c2  ")),
    (Ok(Config::empty()), Ok(Config::empty()))
  );
  let doc = "# hash\n// slash\na = 1\nb : 2,\nc {\n  nested = true\n  arr = [\n    1\n    2,\n    3\n    ,\n  ]\n}\nd = { x = 10, y = 20, }\n";
  let cfg = Config::parse_str(doc).expect("valid HOCON");
  assert_eq!((cfg.get_int("a"), cfg.get_int("b"), cfg.get_bool("c.nested")), (Ok(1), Ok(2), Ok(true)));
  assert_eq!((cfg.get_int("d.x"), cfg.get_int("d.y")), (Ok(10), Ok(20)));
  let expected_arr = ConfigValue::parse_str("[1, 2, 3]").expect("root array");
  assert_eq!(
    (cfg.get_value("c.arr"), ConfigValue::parse_str("[\n1\n2\n3\n]"), ConfigValue::parse_str("[1,\n2\n,3,]")),
    (Ok(expected_arr.clone()), Ok(expected_arr.clone()), Ok(expected_arr))
  );
  assert_eq!(Config::parse_str("a = 1\n,b = 2,").expect("nl comma").get_int("b"), Ok(2));
  let lines_cfg = Config::parse_str("a =\n  1\nb :\n  # comment\n  \"hi\"\nc\n{\n  d =\n    true\n}\n").expect("lines");
  assert_eq!(
    (
      lines_cfg.get_value("a").expect("a").origin().line(),
      lines_cfg.get_value("b").expect("b").origin().line(),
      lines_cfg.get_value("c").expect("c").origin().line(),
      lines_cfg.get_value("c.d").expect("c.d").origin().line(),
    ),
    (2, 5, 7, 9)
  );
}

#[test]
fn hocon_invalid_conf_and_error_line_numbers() {
  for (bad, line) in [
    ("}", 1),
    ("a = 1 }", 1),
    ("{, a = 1}", 1),
    ("a = 1,, b = 2", 1),
    ("a = 1,\n, b = 2", 2),
    ("a = 1 b = 2", 1),
    ("a = [1 2]", 1),
    ("a = [, 1]", 1),
    ("a = [1,, 2]", 1),
    ("a = [1, ,]", 1),
    ("a [1, 2]", 1),
    ("a == 1", 1),
    ("a := 1", 1),
    (".a = 1", 1),
    ("a. = 1", 1),
    ("a..b = 1", 1),
    ("a$b = 1", 1),
    ("a = $", 1),
    ("a = /* c */ 1", 1),
    ("a = 1\nb = {", 2),
    ("a = 1\n\"unclosed = 2", 2),
    ("{\n  a = 1\n}\n  b = 2", 4),
  ] {
    let err = Config::parse_str(bad).unwrap_err();
    assert!(matches!(&err, ConfigError::Parse { origin, .. } if origin.line() == line), "input={bad:?} got={err:?}");
  }
  assert!(matches!(ConfigValue::parse_str("[1, 2] trailing"), Err(ConfigError::Parse { .. })));
  assert!(matches!(ConfigValue::parse_str("[1,,2]"), Err(ConfigError::Parse { .. })));
}

#[test]
fn hocon_path_keys_weird_paths_slashes_and_numeric_paths() {
  let doc = "a.b.c = 1\na.b.d = 2\na.e { f = 3 }\n\"a.b\".c = 4\n\"\".x = 6\na/b = 7\na/b/c.d/e = 8\nslash//comment\n = 9\n1.2.3 = 10\n10.0 = 11\ntrue.false.null = 12\n  foo\u{00A0}bar  .  baz  = 13\n\"\"\"p.q\"\"\".r = 14\n";
  let cfg = Config::parse_str(doc).expect("path keys");
  assert_eq!((cfg.get_int("a.b.c"), cfg.get_int("a.b.d"), cfg.get_int("a.e.f")), (Ok(1), Ok(2), Ok(3)));
  assert_eq!((cfg.get_int("\"a.b\".c"), cfg.get_int("\"\".x")), (Ok(4), Ok(6)));
  assert_eq!(Config::parse_str("\"\" = 5").expect("empty key").get_int("\"\""), Ok(5));
  assert_eq!((cfg.get_int("a/b"), cfg.get_int("a/b/c.d/e"), cfg.get_int("slash")), (Ok(7), Ok(8), Ok(9)));
  assert_eq!((cfg.get_int("1.2.3"), cfg.get_int("10.0"), cfg.get_int("true.false.null")), (Ok(10), Ok(11), Ok(12)));
  assert_eq!((cfg.get_int("foo\u{00A0}bar.baz"), cfg.get_int("\"p.q\".r")), (Ok(13), Ok(14)));
  assert_eq!(cfg.root().get("a/b"), Some(&ConfigValue::Int(7, Origin::new("string", 6))));
}

#[test]
fn hocon_duplicate_keys_override_and_recursive_object_merging() {
  let last_wins = Config::parse_str("a = 1\na = 2\nl = [1]\nl = [2, 3]").expect("last wins");
  assert_eq!((last_wins.get_int("a"), last_wins.get_value("l")), (Ok(2), ConfigValue::parse_str("[2, 3]")));
  let merged = Config::parse_str("a = { x = 1, y = 2 }\na = { y = 3, z = 4 }").expect("merged");
  assert_eq!((merged.get_int("a.x"), merged.get_int("a.y"), merged.get_int("a.z")), (Ok(1), Ok(3), Ok(4)));
  let deep = Config::parse_str("a = { b = { c = { x = 1, y = 2 } } }\na.b.c { y = 20, z = 30 }\na { b { d = 40 } }")
    .expect("deep merge");
  assert_eq!(
    (deep.get_int("a.b.c.x"), deep.get_int("a.b.c.y"), deep.get_int("a.b.c.z"), deep.get_int("a.b.d")),
    (Ok(1), Ok(20), Ok(30), Ok(40))
  );
  let obj_null_obj = Config::parse_str("a = { x = 1 }\na = null\na = { y = 2 }").expect("obj null obj");
  let obj_num_obj = Config::parse_str("a = { x = 1 }\na = 42\na = { y = 2 }").expect("obj num obj");
  assert_eq!((obj_null_obj.has_path("a.x"), obj_null_obj.get_int("a.y")), (Ok(false), Ok(2)));
  assert_eq!((obj_num_obj.has_path("a.x"), obj_num_obj.get_int("a.y")), (Ok(false), Ok(2)));
}

#[test]
fn hocon_nested_override_barriers_match_dotted_equivalence() {
  let braced_null = Config::parse_str("a = { b = { x = 1 } }\na = { b = null, b = { y = 2 } }").expect("braced null");
  let dotted_null = Config::parse_str("a.b.x = 1\na.b = null\na.b.y = 2").expect("dotted null");
  assert_eq!(braced_null, dotted_null);
  assert_eq!((braced_null.has_path("a.b.x"), braced_null.get_int("a.b.y")), (Ok(false), Ok(2)));

  let braced_num = Config::parse_str("a = { b = { x = 1 } }\na = { b = 42, b = { y = 2 } }").expect("braced num");
  let dotted_num = Config::parse_str("a.b.x = 1\na.b = 42\na.b.y = 2").expect("dotted num");
  assert_eq!(braced_num, dotted_num);
  assert_eq!((braced_num.has_path("a.b.x"), braced_num.get_int("a.b.y")), (Ok(false), Ok(2)));

  let three_level =
    Config::parse_str("r = { a = { b = { x = 1 } } }\nr = { a = { b = null, b = { y = 2 } } }").expect("3-level");
  let three_dotted = Config::parse_str("r.a.b.x = 1\nr.a.b = null\nr.a.b.y = 2").expect("3-level dotted");
  assert_eq!(three_level, three_dotted);
  assert_eq!((three_level.has_path("r.a.b.x"), three_level.get_int("r.a.b.y")), (Ok(false), Ok(2)));

  let multi_after =
    Config::parse_str("a = { b = { x = 1 } }\na = { b = null, b = { y = 2 }, b = { z = 3 } }").expect("multi after");
  assert_eq!(
    (multi_after.has_path("a.b.x"), multi_after.get_int("a.b.y"), multi_after.get_int("a.b.z")),
    (Ok(false), Ok(2), Ok(3))
  );

  let inner_dotted =
    Config::parse_str("a = { b = { c = { x = 1 }, w = 9 } }\na = { b.c = null, b.c.y = 2 }").expect("inner dotted");
  let flat_dotted = Config::parse_str("a.b.c.x = 1\na.b.w = 9\na.b.c = null\na.b.c.y = 2").expect("flat dotted");
  assert_eq!(inner_dotted, flat_dotted);
  assert_eq!(
    (inner_dotted.get_int("a.b.w"), inner_dotted.has_path("a.b.c.x"), inner_dotted.get_int("a.b.c.y")),
    (Ok(9), Ok(false), Ok(2))
  );

  let empty_after = Config::parse_str("a = { b = { x = 1 } }\na = { b = null, b = {} }").expect("empty after");
  assert_eq!(
    (empty_after.has_path("a.b.x"), empty_after.get_config("a.b").expect("ab").root().is_empty()),
    (Ok(false), true)
  );

  let in_list = Config::parse_str("arr = [{ a = { b = { x = 1 } }, a = { b = null, b = { y = 2 } } }]").expect("list");
  let expected_list = Config::parse_str("arr = [{ a = { b = { y = 2 } } }]").expect("expected list");
  assert_eq!(in_list, expected_list);
}

#[test]
fn hocon_utf8_bom_handling_and_public_api_path_helpers() {
  let bom_braced = Config::parse_str("\u{FEFF}{ a = 1 }").expect("bom braced");
  let bom_unbraced = Config::parse_str("\u{FEFF}a = \"ok\"").expect("bom unbraced");
  let bom_in_val = Config::parse_str("a = \"\u{FEFF}hello\u{FEFF}\"").expect("bom in string");
  let bom_ws =
    Config::parse_str("{\u{FEFF}a\u{FEFF}=\u{FEFF}1\u{FEFF}\n\u{FEFF}b\u{FEFF}:\u{FEFF}2\u{FEFF}}").expect("bom ws");
  assert_eq!((bom_braced.get_int("a"), bom_unbraced.get_string("a")), (Ok(1), Ok("ok".into())));
  assert_eq!(
    (bom_in_val.get_string("a"), bom_ws.get_int("a"), bom_ws.get_int("b")),
    (Ok("\u{FEFF}hello\u{FEFF}".into()), Ok(1), Ok(2))
  );
  assert_eq!(ConfigValue::parse_str("\u{FEFF}[1, 2]"), ConfigValue::parse_str("[1, 2]"));
  for raw in ["", "plain", "a.b", "with\"quote\\slash\n\t\x01", "a//b", "日本語"] {
    let quoted = ConfigPath::quote_string(raw);
    assert!(quoted.starts_with('"') && quoted.ends_with('"'));
    assert_eq!(ConfigPath::parse(&quoted).expect("reparse").segments(), &[raw.to_string()]);
    assert_eq!(Config::parse_str(&format!("k = {quoted}")).expect("in value").get_string("k"), Ok(raw.into()));
  }
  let joined = ConfigPath::from_segments(vec!["a.b".into(), "".into(), "c/d".into(), "x y".into()]).expect("segs");
  assert_eq!(ConfigPath::parse(&joined.render()), Ok(joined));
}

#[test]
fn hocon_deep_path_and_comment_budgets_enforce_limits() {
  for doc in ["a.b.c = 1", "a.b { c = 1 }"] {
    assert!(matches!(
      Config::parse_str_with_budget(doc, NestingBudget::new(2, 4096, 1024)),
      Err(ConfigError::Parse { ref reason, .. }) if reason == "nesting depth limit exceeded"
    ));
    assert_eq!(
      Config::parse_str_with_budget(doc, NestingBudget::new(3, 4096, 1024)).expect("d3").get_int("a.b.c"),
      Ok(1)
    );
  }
  let huge_comment = format!("#{}\na = 1", "z".repeat(200_000));
  assert!(matches!(
    Config::parse_str_with_budget(&huge_comment, NestingBudget::new(16, 64, 100)),
    Err(ConfigError::Parse { ref reason, .. }) if reason == "document byte limit exceeded"
  ));
}
