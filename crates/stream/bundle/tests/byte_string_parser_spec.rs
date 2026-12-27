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

extern crate fraktor_actor;

use std::{sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel::{
  async_time::throttle::{RateExceededError, ThrottleMode, ThrottleStage},
  kernel::{
    attributes::Attributes,
    error::StreamError,
    io::{ByteReader, ByteStringParserStage, IllegalStateError, NextParseStep, ParseError, ParseResult, ParseStep},
    operators::FlowStage,
    stage::{CreateContext, MaterializationEnv},
  },
};
use fraktor_stream_testkit::testkit::{
  async_time::{AsyncTimeChain, AsyncTimeProbe, AsyncTimeSignal},
  LinearStreamProbe,
};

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

struct Chunker;

impl ParseStep<ByteString> for Chunker {
  fn parse(&mut self, reader: &mut ByteReader) -> Result<ParseResult<ByteString>, ParseError> {
    Ok(ParseResult::new(Some(reader.take(2)?), NextParseStep::Same))
  }
}

fn throttle(chain: AsyncTimeChain, mode: ThrottleMode) -> AsyncTimeChain {
  let stage = ThrottleStage::<ByteString>::per_element(1000, Duration::from_secs(1), 10, mode).expect("a valid rate");
  chain.via(|id, input, output, registry| stage.build_stage_logic(id, input, output, registry).expect("the throttle"))
}

fn chunk(chain: AsyncTimeChain) -> AsyncTimeChain {
  let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
  chain.via(|_, input, output, _| {
    let stage = ByteStringParserStage::new(|| Chunker);
    stage.create_logic_and_materialized_value(input, output, &CreateContext::new(&attributes, &env)).expect("chunker").0
  })
}

/// `runWith(Sink.ignore)`: requests everything and returns how many frames arrived before the end, for
/// which the original waits 5 seconds. The clock of the probe is virtual, so the test never sleeps.
fn run_ignoring(mut probe: AsyncTimeProbe<ByteString, ByteString>) -> (usize, Result<(), StreamError>) {
  probe.request(u64::MAX / 2);
  let mut frames = 0;
  loop {
    match probe.next_signal_within(Duration::from_secs(5).saturating_sub(probe.elapsed())) {
      | Some(AsyncTimeSignal::Next(_)) => frames += 1,
      | Some(AsyncTimeSignal::Complete) => return (frames, Ok(())),
      | Some(AsyncTimeSignal::Error(error)) => return (frames, Err(error)),
      | None => panic!("the stream did not end within 5 seconds, after {frames} frames"),
    }
  }
}

/// `Source.repeat(ByteString("abcd")).take(500)`: neither operator is ported, and a source of 500 equal
/// elements emits the same ones on demand.
fn repeated_chunks() -> Vec<Result<ByteString, StreamError>> {
  vec![Ok(ByteString::from_string("abcd")); 500]
}

// The chunker produces two frames for one incoming 4 byte chunk. Hence, the rate on the incoming
// side of the chunker should only be half than on its outgoing side.
#[test]
fn respect_backpressure() {
  let probe = AsyncTimeProbe::from_elements(repeated_chunks(), |chain| {
    throttle(chunk(throttle(chain, ThrottleMode::Enforcing)), ThrottleMode::Shaping)
  });
  let (frames, end) = run_ignoring(probe);
  assert!(end.is_ok(), "the chunker pulled faster than its downstream: {end:?}");
  assert_eq!(frames, 1000);
}

/// Without the slow downstream the chunker pulls faster than the enforced rate, so the throttle of
/// `respect_backpressure` does notice a parser that ignores the demand.
#[test]
fn enforced_rate_fails_without_backpressure() {
  let probe = AsyncTimeProbe::from_elements(repeated_chunks(), |chain| chunk(throttle(chain, ThrottleMode::Enforcing)));
  let (_, end) = run_ignoring(probe);
  assert!(end.expect_err("nothing slows the source down").downcast_ref::<RateExceededError>().is_some());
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
