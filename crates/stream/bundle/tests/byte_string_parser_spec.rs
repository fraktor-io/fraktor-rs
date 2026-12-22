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

//! Port of `stream-tests/src/test/scala/org/apache/pekko/stream/io/ByteStringParserSpec.scala`
//! (#1900).
//!
//! `respect backpressure` (`ByteStringParserSpec.scala:38`) needs `Source.repeat` and `throttle`
//! (#1893); it is not ported (`GAP-SFR-003`).

extern crate fraktor_actor;

use std::sync::Arc;

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  io::{ByteReader, ByteStringParserStage, IllegalStateError, NextParseStep, ParseError, ParseResult, ParseStep},
};
use fraktor_stream_testkit::testkit::LinearStreamProbe;

struct ReadHeader;
struct ReadData;

impl ParseStep<ByteString> for ReadHeader {
  fn parse(&mut self, reader: &mut ByteReader) -> Result<ParseResult<ByteString>, ParseError> {
    if reader.read_short_be()? != 0xCAFE {
      return Err(ParseError::Failed(StreamError::from_message("requirement failed: Magic header bytes not found")));
    }
    Ok(ParseResult::new(None, NextParseStep::Step(Box::new(ReadData))))
  }
}

impl ParseStep<ByteString> for ReadData {
  fn parse(&mut self, reader: &mut ByteReader) -> Result<ParseResult<ByteString>, ParseError> {
    Ok(ParseResult::new(Some(reader.take_all()), NextParseStep::Same))
  }
}

fn bs(bytes: &[u8]) -> ByteString {
  ByteString::from_array(bytes, 0, bytes.len())
}

#[test]
fn continue_parsing_with_multistep_parsing_logic_if_step_does_not_produce_element() {
  let run = |data: Vec<ByteString>| -> ByteString {
    let parts = LinearStreamProbe::<ByteString, ByteString>::from_elements(
      data,
      vec![Arc::new(ByteStringParserStage::new(|| ReadHeader))],
    )
    .run_to_seq()
    .unwrap();
    parts.iter().fold(ByteString::empty(), |acc, part| acc.concat(part))
  };
  assert_eq!(run(vec![bs(&[0xCA]), bs(&[0xFE]), bs(&[0xEF, 0x12])]), bs(&[0xEF, 0x12]));
  assert_eq!(run(vec![bs(&[0xCA]), bs(&[0xFE, 0xEF, 0x12])]), bs(&[0xEF, 0x12]));
  assert_eq!(run(vec![bs(&[0xCA, 0xFE]), bs(&[0xEF, 0x12])]), bs(&[0xEF, 0x12]));
  assert_eq!(run(vec![bs(&[0xCA, 0xFE, 0xEF, 0x12])]), bs(&[0xEF, 0x12]));
}

struct State1;
struct State2;

impl ParseStep<i32> for State1 {
  fn parse(&mut self, _reader: &mut ByteReader) -> Result<ParseResult<i32>, ParseError> {
    Ok(ParseResult::new(None, NextParseStep::Step(Box::new(State2))))
  }
}

impl ParseStep<i32> for State2 {
  fn parse(&mut self, _reader: &mut ByteReader) -> Result<ParseResult<i32>, ParseError> {
    Ok(ParseResult::new(None, NextParseStep::Step(Box::new(State1))))
  }
}

#[test]
fn do_not_spin_when_logic_is_flawed() {
  let error = LinearStreamProbe::<ByteString, i32>::from_elements(
    vec![ByteString::from_string("abc")],
    vec![Arc::new(ByteStringParserStage::new(|| State1).with_recursion_limit(10))],
  )
  .run_to_seq()
  .expect_err("the parser spins");
  assert!(error.downcast_ref::<IllegalStateError>().is_some());
  assert_eq!(
    error.to_string(),
    "Parsing logic didn't produce result after 10 steps. Aborting processing to avoid infinite cycles. In the \
     unlikely case that the parsing logic needs more recursion, override ParsingLogic.recursionLimit."
  );
}

struct TakeAll;

impl ParseStep<ByteString> for TakeAll {
  fn parse(&mut self, reader: &mut ByteReader) -> Result<ParseResult<ByteString>, ParseError> {
    Ok(ParseResult::new(Some(reader.take_all()), NextParseStep::Same))
  }
}

#[test]
fn complete_eagerly() {
  let mut probe = LinearStreamProbe::<ByteString, ByteString>::manual(
    vec![Arc::new(ByteStringParserStage::new(|| TakeAll))],
    &Attributes::none(),
  );
  probe.request(1).expect_request();
  probe.send_next(ByteString::from_string("aha!")).expect_next(ByteString::from_string("aha!"));
  probe.send_complete().expect_complete();
}

struct TakeFive;

impl ParseStep<ByteString> for TakeFive {
  fn parse(&mut self, reader: &mut ByteReader) -> Result<ParseResult<ByteString>, ParseError> {
    Ok(ParseResult::with_accept_upstream_finish(Some(reader.take(5)?), NextParseStep::Same, false))
  }
}

#[test]
fn fail_eagerly_on_truncation() {
  let mut probe = LinearStreamProbe::<ByteString, ByteString>::manual(
    vec![Arc::new(ByteStringParserStage::new(|| TakeFive))],
    &Attributes::none(),
  );
  probe.request(1).expect_request();
  probe.send_next(ByteString::from_string("aha!")).expect_no_message();
  probe.send_complete();
  assert!(probe.expect_error().downcast_ref::<IllegalStateError>().is_some());
}
