// SPDX-License-Identifier: Apache-2.0

//! Spelling, range, and concise rendering of numbers (#3128).
//!
//! `HOCON.md:270-276` makes a number of the leading number characters, and `HOCON.md:366` keeps a number as it was
//! written. Where these texts leave a result open, the expected values were observed on the published
//! `com.typesafe:config:1.4.9`.

use fraktor_config_kernel::{value::ConfigValue, Config, ConfigError};

fn parse(hocon: &str) -> Config {
  Config::parse_str(hocon).unwrap_or_else(|error| panic!("{hocon}: {error}"))
}

#[test]
fn numbers_that_json_does_not_spell_are_numbers() {
  for (text, value) in [
    ("007", 7.0),
    ("-007", -7.0),
    ("00", 0.0),
    ("-00", 0.0),
    ("-0", 0.0),
    ("1.", 1.0),
    ("-1.", -1.0),
    ("1.e3", 1000.0),
    ("01.50", 1.5),
    ("-.5", -0.5),
    ("00e1", 0.0),
  ] {
    let config = parse(&format!("a = {text}"));
    assert_eq!(config.get_value("a").expect(text).type_name(), "number", "{text}");
    assert_eq!(config.get_double("a"), Ok(value), "{text}");
    assert_eq!(config.get_int("a"), Ok(value as i32), "{text}");
    assert_eq!(config.get_string("a").as_deref(), Ok(text), "the spelling stays");
    let quoted = parse(&format!("a = \"{text}\""));
    assert_eq!(quoted.get_value("a").expect(text).type_name(), "string", "{text}");
    assert_eq!(quoted.get_double("a"), Ok(value), "a string reads as the same number: {text}");
  }
  assert_eq!(parse("a = 0009223372036854775807").get_long("a"), Ok(i64::MAX));
}

#[test]
fn texts_that_only_begin_like_numbers_stay_strings() {
  for text in ["-", "-.", "-e1", "1e", "1e-", "1.-", "1-2", "1.2.3", "1..2", "1.5.", "--1", ".5", "0x10", "1e5e5"] {
    let config = parse(&format!("a = {text}"));
    assert_eq!(config.get_value("a").expect(text).type_name(), "string", "{text}");
    assert_eq!(config.get_string("a").as_deref(), Ok(text));
  }
}

#[test]
fn a_number_keeps_its_spelling_in_a_concatenation() {
  for (number, joined) in [("007", "007x"), ("1.", "1.x"), ("1.50", "1.50x"), ("1e400", "1e400x"), ("-0", "-0x")] {
    assert_eq!(parse(&format!("a = {number}x")).get_string("a").as_deref(), Ok(joined));
    let resolved = parse(&format!("n = {number}, a = ${{n}}x")).resolve().expect("resolved");
    assert_eq!(resolved.get_string("a").as_deref(), Ok(joined), "through a substitution");
  }
}

#[test]
fn a_number_beyond_f64_is_infinite() {
  for (text, value) in [("1e400", f64::INFINITY), ("-1e400", f64::NEG_INFINITY), ("1.E400", f64::INFINITY)] {
    let config = parse(&format!("a = {text}, l = [{text}], s = \"{text}\""));
    assert_eq!(config.get_value("a").expect(text).type_name(), "number");
    assert_eq!(config.get_double("a"), Ok(value));
    assert_eq!(config.get_double_list("l"), Ok(vec![value]));
    assert_eq!(config.get_double("s"), Ok(value));
    assert_eq!(config.get_string("a").as_deref(), Ok(text));
    assert!(matches!(config.get_int("a"), Err(ConfigError::BadValue { .. })));
    assert!(matches!(config.get_long("a"), Err(ConfigError::BadValue { .. })));
    assert!(matches!(config.get_duration("a"), Err(ConfigError::BadValue { .. })));
    assert!(matches!(config.get_memory_size("a"), Err(ConfigError::BadValue { .. })));
  }
  assert_eq!(parse("a = 1e-400").get_double("a"), Ok(0.0));
  assert_eq!(parse(&format!("a = 1{}", "0".repeat(400))).get_double("a"), Ok(f64::INFINITY));
}

#[test]
fn numbers_render_as_the_concise_options_do() {
  for (text, rendered) in [
    ("1.50", "1.5"),
    ("1.0", "1"),
    ("1.", "1"),
    ("007", "7"),
    ("-007", "-7"),
    ("-0", "0"),
    ("-0.0", "0"),
    ("1e-400", "0"),
    ("0.10", "0.1"),
    ("-.5", "-0.5"),
    ("1e3", "1000"),
    ("3e9", "3000000000"),
    ("9223372036854775807", "9223372036854775807"),
    ("9223372036854775807.0", "9223372036854775807"),
    ("1e19", "1.0E19"),
    ("8.41e21", "8.41E21"),
    ("9999999.5", "9999999.5"),
    ("12345678.5", "1.23456785E7"),
    ("0.001", "0.001"),
    ("0.000999", "9.99E-4"),
    ("0.0001", "1.0E-4"),
    ("5e-324", "4.9E-324"),
    ("2e-323", "2.0E-323"),
    ("1.7976931348623157e308", "1.7976931348623157E308"),
    ("1e400", "Infinity"),
    ("-1e400", "-Infinity"),
    // An integer beyond 64 bits is a text to config 1.4.9.
    ("9223372036854775808", "\"9223372036854775808\""),
    ("-9223372036854775809", "\"-9223372036854775809\""),
  ] {
    assert_eq!(parse(&format!("a = {text}")).get_value("a").expect(text).render_json(), rendered, "{text}");
    assert_eq!(parse(&format!("a = [{text}]")).to_string(), format!("{{\"a\":[{rendered}]}}"));
  }
}

#[test]
fn numbers_with_other_spellings_are_equal() {
  let value = |text: &str| parse(&format!("a = {text}")).get_value("a").expect("a value");
  for (left, right) in [("007", "7"), ("-0", "0"), ("1.", "1"), ("1.50", "1.5"), ("1e400", "1e500")] {
    assert_eq!(value(left), value(right));
  }
  assert_ne!(value("1e400"), value("-1e400"));
}

#[test]
fn a_text_is_a_number_by_itself_when_the_parser_takes_it_as_one() {
  let origin = parse("").root().origin().clone();
  let rendered = |text: &str| ConfigValue::from_number_text(text, origin.clone()).map(|number| number.render_json());
  assert_eq!(rendered("1.50").as_deref(), Some("1.5"));
  assert_eq!(rendered("1e+2").as_deref(), Some("100"));
  for text in ["", " 1", "1 ", "NaN", "Infinity", "-inf", "0x1", "true", ".5", "+1", "1,2"] {
    assert_eq!(rendered(text), None, "{text}");
  }
}
