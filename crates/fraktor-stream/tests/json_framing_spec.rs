// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/JsonFramingSpec.scala`
//! (#1900).

extern crate fraktor_actor;

use std::sync::Arc;

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream::dsl::JsonFraming;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  framing::{FramingError, JsonObjectParser, PartialObjectError},
  operators::{FlowStage, MapStage},
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::LinearStreamProbe;

fn strip_margin(text: &str) -> String {
  text
    .split('\n')
    .map(|line| match line.trim_start().strip_prefix('|') {
      | Some(rest) => rest,
      | None => line,
    })
    .collect::<Vec<_>>()
    .join("\n")
}

fn bytes(text: &str) -> ByteString {
  ByteString::from_string(text)
}

fn scanner_to_strings(maximum: i32) -> Vec<Arc<dyn FlowStage<Mat = NotUsed>>> {
  vec![JsonFraming::object_scanner(maximum), Arc::new(MapStage::new(|json: ByteString| json.decode_string()))]
}

fn run(input: Vec<ByteString>, maximum: i32) -> Result<Vec<String>, StreamError> {
  LinearStreamProbe::<ByteString, String>::from_elements(input, scanner_to_strings(maximum)).run_to_seq()
}

fn poll_string(parser: &mut JsonObjectParser) -> String {
  parser.poll().expect("valid JSON").expect("an object").decode_string()
}

const ARRAY_INPUT: &str = r#"
  |[
  | { "name" : "john" },
  | { "name" : "Ég get etið gler án þess að meiða mig" },
  | { "name" : "jack" },
  |]
  |"#;

#[test]
fn parse_json_array() {
  assert_eq!(
    run(vec![bytes(&strip_margin(ARRAY_INPUT))], 64).unwrap(),
    vec![r#"{ "name" : "john" }"#, r#"{ "name" : "Ég get etið gler án þess að meiða mig" }"#, r#"{ "name" : "jack" }"#,]
  );
}

#[test]
fn parse_json_array_with_object_size_smaller_than_maximum_object_length() {
  assert_eq!(
    run(vec![bytes(&strip_margin(ARRAY_INPUT))], 64).unwrap(),
    vec![r#"{ "name" : "john" }"#, r#"{ "name" : "Ég get etið gler án þess að meiða mig" }"#, r#"{ "name" : "jack" }"#,]
  );
}

#[test]
fn parse_multiple_arrays() {
  let input1 = strip_margin("\n  |[\n  | { \"name\" : \"john\" }\n  |]\n  |");
  let input2 = strip_margin("\n  |[\n  | { \"name\" : \"jack\" }\n  |]\n  |");
  assert_eq!(
    run(vec![bytes(&input1), bytes(&input2)], i32::MAX).unwrap(),
    vec![r#"{ "name" : "john" }"#, r#"{ "name" : "jack" }"#]
  );
}

#[test]
fn emit_single_json_element_from_string() {
  let input = strip_margin("| { \"name\": \"john\" }\n   | { \"name\": \"jack\" }\n        ");
  let mut probe =
    LinearStreamProbe::<ByteString, String>::from_elements(vec![bytes(&input)], scanner_to_strings(i32::MAX));
  probe.request_next(String::from(r#"{ "name": "john" }"#)).cancel(None);
}

#[test]
fn parse_line_delimited() {
  let input = strip_margin(
    "| { \"name\": \"john\" }\n           | { \"name\": \"jack\" }\n           | { \"name\": \"katie\" }\n        ",
  );
  assert_eq!(
    run(vec![bytes(&input)], i32::MAX).unwrap(),
    vec![r#"{ "name": "john" }"#, r#"{ "name": "jack" }"#, r#"{ "name": "katie" }"#]
  );
}

#[test]
fn parse_comma_delimited() {
  let input = r#"  { "name": "john" }, { "name": "jack" }, { "name": "katie" }  "#;
  assert_eq!(
    run(vec![bytes(input)], i32::MAX).unwrap(),
    vec![r#"{ "name": "john" }"#, r#"{ "name": "jack" }"#, r#"{ "name": "katie" }"#]
  );
}

#[test]
fn parse_chunks_successfully() {
  let input = [
    strip_margin("\n          |[\n          |  { \"name\": \"john\""),
    strip_margin("\n          |},\n        "),
    String::from(r#"{ "na"#),
    String::from(r#"me": "jack"#),
    String::from(r#""}]"#),
  ];
  assert_eq!(
    run(input.iter().map(|s| bytes(s)).collect(), i32::MAX).unwrap(),
    vec![strip_margin("{ \"name\": \"john\"\n          |}"), String::from(r#"{ "name": "jack"}"#),]
  );
}

#[test]
fn emit_all_elements_after_input_completes() {
  let mut probe = LinearStreamProbe::<ByteString, String>::manual(scanner_to_strings(i32::MAX), &Attributes::none());
  probe.request(1).expect_request();
  probe.send_next(bytes(r#"[{"a":0}, {"b":1}, {"c":2}, {"d":3}, {"e":4}]"#)).send_complete();
  probe
    .expect_next(String::from(r#"{"a":0}"#))
    .request_next(String::from(r#"{"b":1}"#))
    .request_next(String::from(r#"{"c":2}"#))
    .request_next(String::from(r#"{"d":3}"#))
    .request_next(String::from(r#"{"e":4}"#))
    .request(1)
    .expect_complete();
}

#[test]
fn return_nothing() {
  let mut buffer = JsonObjectParser::default();
  assert_eq!(buffer.poll().unwrap(), None);
}

fn parse_one(chunks: &[&str]) -> String {
  let mut buffer = JsonObjectParser::default();
  for chunk in chunks {
    buffer.offer(&bytes(chunk));
  }
  poll_string(&mut buffer)
}

#[test]
fn successfully_parse_empty_object() {
  assert_eq!(parse_one(&["{}"]), "{}");
}

#[test]
fn successfully_parse_single_field_having_string_value() {
  assert_eq!(parse_one(&[r#"{ "name": "john"}"#]), r#"{ "name": "john"}"#);
}

#[test]
fn successfully_parse_single_field_having_string_value_containing_space() {
  assert_eq!(parse_one(&[r#"{ "name": "john doe"}"#]), r#"{ "name": "john doe"}"#);
}

#[test]
fn successfully_parse_single_field_having_string_value_containing_single_quote() {
  assert_eq!(parse_one(&[r#"{ "name": "john o'doe"}"#]), r#"{ "name": "john o'doe"}"#);
}

#[test]
fn successfully_parse_single_field_having_string_value_containing_curly_brace() {
  assert_eq!(parse_one(&[r#"{ "name": "john{"#, "}", "\"", "}"]), r#"{ "name": "john{}"}"#);
}

#[test]
fn successfully_parse_single_field_having_string_value_containing_curly_brace_and_escape_character() {
  assert_eq!(
    parse_one(&[r#"{ "name": "john"#, "\\\"", "{", "}", "\\\"", " ", "hey", "\"", "}"]),
    r#"{ "name": "john\"{}\" hey"}"#
  );
}

#[test]
fn successfully_parse_single_field_having_integer_value() {
  assert_eq!(parse_one(&[r#"{ "age": 101}"#]), r#"{ "age": 101}"#);
}

#[test]
fn successfully_parse_single_field_having_decimal_value() {
  assert_eq!(parse_one(&[r#"{ "age": 10.1}"#]), r#"{ "age": 10.1}"#);
}

#[test]
fn successfully_parse_single_field_having_nested_object() {
  let input = strip_margin(
    r#"
              |{  "name": "john",
              |   "age": 101,
              |   "address": {
              |     "street": "Straight Street",
              |     "postcode": 1234
              |   }
              |}
              | "#,
  );
  let expected = strip_margin(
    r#"{  "name": "john",
                                                      |   "age": 101,
                                                      |   "address": {
                                                      |     "street": "Straight Street",
                                                      |     "postcode": 1234
                                                      |   }
                                                      |}"#,
  );
  assert_eq!(parse_one(&[&input]), expected);
}

#[test]
fn successfully_parse_single_field_having_multiple_level_of_nested_object() {
  let input = strip_margin(
    r#"
              |{  "name": "john",
              |   "age": 101,
              |   "address": {
              |     "street": {
              |       "name": "Straight",
              |       "type": "Avenue"
              |     },
              |     "postcode": 1234
              |   }
              |}
              | "#,
  );
  let expected = strip_margin(
    r#"{  "name": "john",
                                                      |   "age": 101,
                                                      |   "address": {
                                                      |     "street": {
                                                      |       "name": "Straight",
                                                      |       "type": "Avenue"
                                                      |     },
                                                      |     "postcode": 1234
                                                      |   }
                                                      |}"#,
  );
  assert_eq!(parse_one(&[&input]), expected);
}

#[test]
fn successfully_parse_an_escaped_backslash_followed_by_a_double_quote() {
  let input =
    strip_margin("\n              |{\n              | \"key\": \"\\\\\"\n              | }\n              | ");
  assert_eq!(
    parse_one(&[&input]),
    strip_margin(
      "{\n                                          | \"key\": \"\\\\\"\n                                          | }"
    )
  );
}

#[test]
fn successfully_parse_a_string_that_contains_an_escaped_quote() {
  let input =
    strip_margin("\n              |{\n              | \"key\": \"\\\"\"\n              | }\n              | ");
  assert_eq!(parse_one(&[&input]), strip_margin("{\n                                                  | \"key\": \"\\\"\"\n                                                  | }"));
}

#[test]
fn successfully_parse_a_string_that_contains_escape_sequence() {
  let input =
    strip_margin("\n              |{\n              | \"key\": \"\\\\\\\"\"\n              | }\n              | ");
  assert_eq!(
    parse_one(&[&input]),
    strip_margin("{\n                                                  | \"key\": \"\\\\\\\"\"\n                                                  | }")
  );
}

#[test]
fn has_nested_array_successfully_parse() {
  let input = strip_margin(
    r#"
              |{  "name": "john",
              |   "things": [
              |     1,
              |     "hey",
              |     3,
              |     "there"
              |   ]
              |}
              | "#,
  );
  let expected = strip_margin(
    r#"{  "name": "john",
                                                      |   "things": [
                                                      |     1,
                                                      |     "hey",
                                                      |     3,
                                                      |     "there"
                                                      |   ]
                                                      |}"#,
  );
  assert_eq!(parse_one(&[&input]), expected);
}

const COMPLEX_GRAPH: &str = r#"{
              |  "name": "john",
              |  "addresses": [
              |    {
              |      "street": "3 Hopson Street",
              |      "postcode": "ABC-123",
              |      "tags": ["work", "office"],
              |      "contactTime": [
              |        {"time": "0900-1800", "timezone", "UTC"}
              |      ]
              |    },
              |    {
              |      "street": "12 Adielie Road",
              |      "postcode": "ZZY-888",
              |      "tags": ["home"],
              |      "contactTime": [
              |        {"time": "0800-0830", "timezone", "UTC"},
              |        {"time": "1800-2000", "timezone", "UTC"}
              |      ]
              |    }
              |  ]
              |}"#;

#[test]
fn has_complex_object_graph_successfully_parse() {
  let input = strip_margin(&format!("\n              |{COMPLEX_GRAPH}\n              | "));
  assert_eq!(parse_one(&[&input]), strip_margin(COMPLEX_GRAPH));
}

#[test]
fn has_multiple_fields_parse_successfully() {
  assert_eq!(parse_one(&[r#"{ "name": "john", "age": 101}"#]), r#"{ "name": "john", "age": 101}"#);
}

#[test]
fn parse_successfully_despite_valid_whitespaces_around_json() {
  let input = strip_margin(
    "\n              |\n              |\n              |{\"name\":   \"john\"\n              |, \"age\": 101}",
  );
  assert_eq!(parse_one(&[&input]), strip_margin("{\"name\":   \"john\"\n              |, \"age\": 101}"));
}

#[test]
fn pops_the_right_object_as_buffer_is_filled() {
  let input = strip_margin(
    r#"
              |  {
              |    "name": "john",
              |    "age": 32
              |  },
              |  {
              |    "name": "katie",
              |    "age": 25
              |  }
            "#,
  );
  let mut buffer = JsonObjectParser::default();
  buffer.offer(&bytes(&input));
  assert_eq!(
    poll_string(&mut buffer),
    strip_margin("{\n              |    \"name\": \"john\",\n              |    \"age\": 32\n              |  }")
  );
  assert_eq!(
    poll_string(&mut buffer),
    strip_margin("{\n              |    \"name\": \"katie\",\n              |    \"age\": 25\n              |  }")
  );
  assert_eq!(buffer.poll().unwrap(), None);
  buffer.offer(&bytes(r#"{"name":"jenkins","age": "#));
  assert_eq!(buffer.poll().unwrap(), None);
  buffer.offer(&bytes("65 }"));
  assert_eq!(poll_string(&mut buffer), r#"{"name":"jenkins","age": 65 }"#);
}

#[test]
fn returns_none_until_valid_json_is_encountered() {
  let mut buffer = JsonObjectParser::default();
  for c in r#"{ "name": "john""#.chars() {
    buffer.offer(&bytes(&c.to_string()));
    assert_eq!(buffer.poll().unwrap(), None);
  }
  buffer.offer(&bytes("}"));
  assert_eq!(poll_string(&mut buffer), r#"{ "name": "john"}"#);
}

#[test]
fn fail_if_it_is_broken_from_the_start() {
  let mut buffer = JsonObjectParser::default();
  buffer.offer(&bytes(r#"THIS IS NOT VALID { "name": "john"}"#));
  assert!(buffer.poll().is_err());
}

#[test]
fn fail_if_it_is_broken_at_the_end() {
  let mut buffer = JsonObjectParser::default();
  buffer.offer(&bytes(r#"{ "name": "john"} THIS IS NOT VALID"#));
  assert!(buffer.poll().unwrap().is_some());
  assert!(buffer.poll().is_err());
}

#[test]
fn maximum_object_length_is_near_int_max_value() {
  let mut buffer = JsonObjectParser::new(i32::MAX - 1);
  buffer.offer(&bytes("  {}"));
  assert_eq!(poll_string(&mut buffer), "{}");
}

#[test]
fn fail_on_too_large_initial_object() {
  let input = strip_margin("\n          | { \"name\": \"john\" }, { \"name\": \"jack\" }\n        ");
  let error = run(vec![bytes(&input)], 5).expect_err("too large");
  assert!(error.downcast_ref::<FramingError>().is_some());
}

#[test]
fn fail_when_2nd_object_is_too_large() {
  let input = [
    r#"{ "name": "john" }"#,
    r#"{ "name": "jack" }"#,
    r#"{ "name": "john2" }, { "name": "jack2" }, { "name": "john3" }, { "name": "jack3" }"#,
    r#"{ "name": "very very long name somehow. how did this happen?" }"#,
  ];
  let mut probe = LinearStreamProbe::<ByteString, ByteString>::from_elements(
    input.iter().map(|s| bytes(s)).collect(),
    vec![JsonFraming::object_scanner(48)],
  );
  probe
    .request_next(bytes(r#"{ "name": "john" }"#))
    .request_next(bytes(r#"{ "name": "jack" }"#))
    .request_next(bytes(r#"{ "name": "john2" }"#))
    .request_next(bytes(r#"{ "name": "jack2" }"#))
    .request_next(bytes(r#"{ "name": "john3" }"#))
    .request_next(bytes(r#"{ "name": "jack3" }"#))
    .request(1);
  assert!(probe.expect_error().to_string().contains("exceeded"));
}

#[test]
fn fail_when_completing_inside_an_object() {
  let mut probe =
    LinearStreamProbe::<ByteString, ByteString>::from_elements(vec![bytes("{")], vec![JsonFraming::object_scanner(48)]);
  assert!(probe.request(1).expect_error().downcast_ref::<PartialObjectError>().is_some());
}

#[test]
fn complete_when_completing_inside_an_empty_chars() {
  LinearStreamProbe::<ByteString, ByteString>::from_elements(vec![bytes("   ")], vec![JsonFraming::object_scanner(48)])
    .request(1)
    .expect_complete();
}

#[test]
fn complete_when_completing_with_an_empty_byte_string() {
  LinearStreamProbe::<ByteString, ByteString>::from_elements(
    vec![ByteString::empty()],
    vec![JsonFraming::object_scanner(48)],
  )
  .request(1)
  .expect_complete();
}

#[test]
fn fail_when_pushing_and_inside_an_object() {
  let error = run(vec![bytes(r#"  { "name": "john" }, {  "#)], i32::MAX).expect_err("partial object");
  assert!(error.downcast_ref::<PartialObjectError>().is_some());
}
