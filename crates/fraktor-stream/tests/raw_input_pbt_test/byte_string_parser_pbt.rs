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

//! Raw-input and chunk-split property tests for `fraktor-stream-kernel-domain::byte_string_parser`
//! and `ByteStringParserStage`, matching `StreamDomain.Proofs.parse_loop_fails_after_limit`.

use std::sync::Arc;

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  io::{ByteReader, ByteStringParserStage, IllegalStateError, NextParseStep, ParseError, ParseResult, ParseStep},
};
use fraktor_stream_kernel_domain::byte_string_parser::ParseRecursionBudget;
use fraktor_stream_testkit::testkit::LinearStreamProbe;
use fraktor_testkit_pbt::{
  rng::SplitMix64,
  runner::{PropertyConfig, SequenceRunner},
};

use super::chunk_generators::{chunks_to_byte_strings, gen_raw_byte_chunks, join_chunks, split_bytes_randomly};

const RECORD_MAGIC: u16 = 0xCAFE;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ParserErrorKind {
  BadMagic,
  Truncated,
  RecursionLimitExceeded,
  Other,
}

struct ReadRecordHeader;

struct ReadRecordBody {
  length: usize,
}

impl ParseStep<Vec<u8>> for ReadRecordHeader {
  fn parse(&mut self, reader: &mut ByteReader) -> Result<ParseResult<Vec<u8>>, ParseError> {
    let magic = reader.read_short_be()?;
    if magic != RECORD_MAGIC {
      return Err(ParseError::Failed(StreamError::from_message("magic header mismatch")));
    }
    let length = usize::from(reader.read_byte()?);
    Ok(ParseResult::with_accept_upstream_finish(None, NextParseStep::Step(Box::new(ReadRecordBody { length })), false))
  }
}

impl ParseStep<Vec<u8>> for ReadRecordBody {
  fn parse(&mut self, reader: &mut ByteReader) -> Result<ParseResult<Vec<u8>>, ParseError> {
    let body = reader.take(self.length)?.to_vec();
    Ok(ParseResult::with_accept_upstream_finish(Some(body), NextParseStep::Step(Box::new(ReadRecordHeader)), true))
  }
}

struct SpinningStep;

impl ParseStep<u8> for SpinningStep {
  fn parse(&mut self, _reader: &mut ByteReader) -> Result<ParseResult<u8>, ParseError> {
    Ok(ParseResult::new(None, NextParseStep::Same))
  }
}

fn classify_parser_error(err: &StreamError) -> ParserErrorKind {
  let text = err.to_string();
  if text.contains("magic header mismatch") {
    ParserErrorKind::BadMagic
  } else if text.contains("Aborting processing to avoid infinite cycles") {
    ParserErrorKind::RecursionLimitExceeded
  } else if err.downcast_ref::<IllegalStateError>().is_some() {
    ParserErrorKind::Truncated
  } else {
    ParserErrorKind::Other
  }
}

fn run_record_parser(chunks: &[Vec<u8>]) -> Result<Vec<Vec<u8>>, ParserErrorKind> {
  let stage = Arc::new(ByteStringParserStage::new(|| ReadRecordHeader));
  LinearStreamProbe::<ByteString, Vec<u8>>::from_elements(chunks_to_byte_strings(chunks), vec![stage])
    .run_to_seq()
    .map_err(|err| classify_parser_error(&err))
}

fn build_record_stream(rng: &mut SplitMix64) -> Vec<u8> {
  let records = rng.next_usize(5);
  let mut payload = Vec::new();
  for _ in 0..records {
    payload.extend_from_slice(&RECORD_MAGIC.to_be_bytes());
    let body_len = rng.next_usize(10);
    payload.push(body_len as u8);
    payload.extend_from_slice(&rng.next_bytes(body_len));
  }
  if rng.chance_percent(30) {
    let tail_len = 1 + rng.next_usize(5);
    payload.extend_from_slice(&rng.next_bytes(tail_len));
  }
  payload
}

#[test]
fn byte_string_parser_is_invariant_under_arbitrary_chunk_splits() {
  let mut rng = SplitMix64::new(0x1377_B001_0000_0001);
  for case in 0..64 {
    let payload = build_record_stream(&mut rng);
    let chunks = split_bytes_randomly(&mut rng, &payload);
    let single = run_record_parser(&[payload]);
    let split = run_record_parser(&chunks);
    assert_eq!(single, split, "byte_string_parser_chunk_split_mismatch on structured case {case}: chunks={chunks:?}");
  }

  let config = PropertyConfig::new("byte_string_parser_raw_chunks", 0x1377_B002_0000_0001)
    .with_cases(48)
    .with_steps_per_case(12)
    .with_env_overrides();
  let runner = SequenceRunner::new(config);
  let result = runner.run(
    |r, steps| gen_raw_byte_chunks(r, steps, 4),
    |chunks| {
      let joined = join_chunks(chunks);
      let single = run_record_parser(&[joined]);
      let split = run_record_parser(chunks);
      if single != split {
        return Err(format!("byte_string_parser_raw_mismatch: single={single:?}, split={split:?}"));
      }
      Ok(())
    },
  );
  if let Err(outcome) = result {
    panic!("{outcome}");
  }
}

#[test]
fn parse_recursion_budget_and_stage_abort_after_limit_matching_lean_stage_10b() {
  // Mirrors `StreamDomain.Proofs.parse_loop_fails_after_limit`.
  let mut rng = SplitMix64::new(0x1377_B003_0000_0001);
  for case in 0..48 {
    let limit = rng.next_u64_below(32) as u32;
    let mut budget = ParseRecursionBudget::new(limit);
    for step in 0..limit {
      let next = budget.try_step().expect("budget must allow `limit` steps before failing");
      assert_eq!(next.remaining, limit - step - 1);
      budget = next;
    }
    assert_eq!(budget.remaining, 0);
    assert!(budget.try_step().is_none(), "step `limit + 1` must return None");

    let payload_len = 1 + rng.next_usize(12);
    let payload = rng.next_bytes(payload_len);
    let chunks = split_bytes_randomly(&mut rng, &payload);
    let run = |input: &[Vec<u8>]| -> String {
      let stage = Arc::new(ByteStringParserStage::new(|| SpinningStep).with_recursion_limit(limit));
      let err = LinearStreamProbe::<ByteString, u8>::from_elements(chunks_to_byte_strings(input), vec![stage])
        .run_to_seq()
        .expect_err("spinning parser must abort at recursion_limit");
      assert!(err.downcast_ref::<IllegalStateError>().is_some(), "expected IllegalStateError, got {err}");
      err.to_string()
    };

    let single_msg = run(&[payload]);
    let split_msg = run(&chunks);
    assert_eq!(single_msg, split_msg, "case {case}: recursion limit message diverged under split");
    let expected_fragment = format!("after {limit} steps");
    assert!(single_msg.contains(&expected_fragment), "case {case}: expected `{expected_fragment}` in `{single_msg}`");
  }
}
