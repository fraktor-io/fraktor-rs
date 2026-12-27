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

//! Raw-input and chunk-split property tests for `fraktor-stream-kernel-domain::framing`
//! and the real framing stages (`DelimiterFramingStage`, `LengthFieldFramingStage`,
//! `JsonObjectScannerStage`), matching the stage 10B Lean theorems in
//! `tools/lean/product/StreamDomain/Proofs.lean`.

use std::slice;

use fraktor_actor_kernel::kernel::bytes::{byte_iterator::ByteOrder, byte_string::ByteString};
use fraktor_stream::dsl::{Framing, JsonFraming};
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  framing::{FramingError, PartialObjectError},
};
use fraktor_stream_kernel_domain::framing::{FrameLengthLimit, LengthFieldDecision, OuterByteClass};
use fraktor_stream_testkit::testkit::LinearStreamProbe;
use fraktor_testkit_pbt::{
  rng::SplitMix64,
  runner::{PropertyConfig, SequenceRunner},
};

use super::chunk_generators::{
  bs, chunks_to_byte_strings, gen_alphabet_chunks, gen_boundary_i32, gen_raw_byte_chunks, join_chunks,
  split_bytes_randomly,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DelimiterErrorKind {
  ExceededMaxLength,
  TruncatedFinalFrame,
  Other,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum JsonErrorKind {
  InvalidOuter,
  ExceededMaxLength,
  PartialObject,
  Other,
}

#[derive(Clone, Copy, Debug)]
struct LengthFieldParams {
  field_length: usize,
  field_offset: usize,
  max_frame_length: i32,
  byte_order: ByteOrder,
}

fn classify_delimiter_error(err: &StreamError) -> DelimiterErrorKind {
  let Some(framing) = err.downcast_ref::<FramingError>() else {
    return DelimiterErrorKind::Other;
  };
  let message = framing.to_string();
  if message.contains("without seeing a line terminator") {
    DelimiterErrorKind::ExceededMaxLength
  } else if message.contains("truncated final frame") {
    DelimiterErrorKind::TruncatedFinalFrame
  } else {
    DelimiterErrorKind::Other
  }
}

fn classify_json_error(err: &StreamError) -> JsonErrorKind {
  if err.downcast_ref::<PartialObjectError>().is_some() {
    return JsonErrorKind::PartialObject;
  }
  let Some(framing) = err.downcast_ref::<FramingError>() else {
    return JsonErrorKind::Other;
  };
  let message = framing.to_string();
  if message.contains("Invalid JSON encountered") {
    JsonErrorKind::InvalidOuter
  } else if message.contains("exceeded maximumObjectLength") {
    JsonErrorKind::ExceededMaxLength
  } else {
    JsonErrorKind::Other
  }
}

fn run_delimiter_framing(
  chunks: &[Vec<u8>],
  delimiter: &[u8],
  max_frame_length: i32,
  allow_truncation: bool,
) -> Result<Vec<Vec<u8>>, DelimiterErrorKind> {
  let stage = Framing::delimiter(bs(delimiter), max_frame_length, allow_truncation).expect("a delimiter");
  LinearStreamProbe::<ByteString, ByteString>::from_elements(chunks_to_byte_strings(chunks), vec![stage])
    .run_to_seq()
    .map(|frames| frames.into_iter().map(|frame| frame.to_vec()).collect())
    .map_err(|err| classify_delimiter_error(&err))
}

fn run_length_field_framing(
  chunks: &[Vec<u8>],
  params: LengthFieldParams,
  compute_delta: Option<i32>,
) -> Result<Vec<Vec<u8>>, String> {
  let stage = match compute_delta {
    | Some(delta) => Framing::length_field_with_compute_frame_size(
      params.field_length,
      params.field_offset,
      params.max_frame_length,
      params.byte_order,
      move |_prefix, parsed| parsed.wrapping_add(delta),
    ),
    | None => {
      Framing::length_field(params.field_length, params.field_offset, params.max_frame_length, params.byte_order)
    },
  }
  .expect("a valid field length");
  LinearStreamProbe::<ByteString, ByteString>::from_elements(chunks_to_byte_strings(chunks), vec![stage])
    .run_to_seq()
    .map(|frames| frames.into_iter().map(|frame| frame.to_vec()).collect())
    .map_err(|err| err.to_string())
}

fn run_json_scanner(chunks: &[Vec<u8>], max_object_length: i32) -> Result<Vec<Vec<u8>>, JsonErrorKind> {
  let stage = JsonFraming::object_scanner(max_object_length);
  LinearStreamProbe::<ByteString, ByteString>::from_elements(chunks_to_byte_strings(chunks), vec![stage])
    .run_to_seq()
    .map(|objects| objects.into_iter().map(|object| object.to_vec()).collect())
    .map_err(|err| classify_json_error(&err))
}

fn encode_length_bytes(value: u32, field_length: usize, byte_order: ByteOrder) -> Vec<u8> {
  let mut out = Vec::with_capacity(field_length);
  match byte_order {
    | ByteOrder::BigEndian => {
      for shift in (0..field_length).rev() {
        out.push(((value >> (8 * shift)) & 0xFF) as u8);
      }
    },
    | ByteOrder::LittleEndian => {
      for shift in 0..field_length {
        out.push(((value >> (8 * shift)) & 0xFF) as u8);
      }
    },
  }
  out
}

fn build_structured_length_stream(rng: &mut SplitMix64, params: LengthFieldParams) -> Vec<u8> {
  let frame_count = rng.next_usize(5);
  let mut payload = Vec::new();
  for _ in 0..frame_count {
    payload.extend_from_slice(&rng.next_bytes(params.field_offset));
    let body_len = rng.next_usize(12);
    let len_bytes = encode_length_bytes(body_len as u32, params.field_length, params.byte_order);
    payload.extend_from_slice(&len_bytes);
    payload.extend_from_slice(&rng.next_bytes(body_len));
  }
  if rng.chance_percent(25) {
    let tail_len = rng.next_usize(6);
    payload.extend_from_slice(&rng.next_bytes(tail_len));
  }
  payload
}

fn build_json_stream(rng: &mut SplitMix64) -> Vec<u8> {
  const TOKENS: &[&[u8]] = &[
    b"{}",
    b"{\"k\":\"v\"}",
    b"{\"nested\":{\"esc\":\"a\\\"b\\\\c\"}}",
    b"[",
    b"]",
    b",",
    b" ",
    b"\n",
    b"\t",
    b"{",
    b"x",
  ];
  let pieces = rng.next_usize(10);
  let mut payload = Vec::new();
  for _ in 0..pieces {
    let token = *rng.choose(TOKENS).expect("non-empty JSON tokens");
    payload.extend_from_slice(token);
  }
  payload
}

#[test]
fn delimiter_framing_is_invariant_under_arbitrary_chunk_splits() {
  const DELIMITERS: &[&[u8]] = &[b"\n", b"\r\n", b"::", &[0xFF, 0x00]];
  const ALPHABET: &[u8] = &[b'a', b'b', b'\r', b'\n', b':', 0x00, 0xFF];

  for (idx, &delimiter) in DELIMITERS.iter().enumerate() {
    for allow_truncation in [false, true] {
      let max_frame_length = 4 + (idx as i32) * 3;
      let seed = 0x1377_F001_0000_0000_u64.wrapping_add((idx as u64) << 8).wrapping_add(u64::from(allow_truncation));
      let config = PropertyConfig::new("delimiter_framing_chunk_split", seed)
        .with_cases(32)
        .with_steps_per_case(14)
        .with_env_overrides();
      let runner = SequenceRunner::new(config);
      let result = runner.run(
        |rng, steps| gen_alphabet_chunks(rng, steps, ALPHABET, 5),
        |chunks| {
          let joined = join_chunks(chunks);
          let single = run_delimiter_framing(&[joined], delimiter, max_frame_length, allow_truncation);
          let split = run_delimiter_framing(chunks, delimiter, max_frame_length, allow_truncation);
          if single != split {
            return Err(format!(
              "delimiter_chunk_split_mismatch (delim={delimiter:?}, max={max_frame_length}, trunc={allow_truncation}): \
               single={single:?}, split={split:?}"
            ));
          }
          Ok(())
        },
      );
      if let Err(outcome) = result {
        panic!("{outcome}");
      }
    }
  }
}

#[test]
fn delimiter_overflow_monotonicity_matches_lean_stage_10b() {
  // Mirrors `StreamDomain.Proofs.delimiter_overflow_monotonic`.
  let mut rng = SplitMix64::new(0x1377_F002_0000_0001);
  for _ in 0..512 {
    let maximum = gen_boundary_i32(&mut rng);
    let a = gen_boundary_i32(&mut rng);
    let b = gen_boundary_i32(&mut rng);
    let (low, high) = if a <= b { (a, b) } else { (b, a) };
    let limit = FrameLengthLimit::new(maximum);
    assert_eq!(limit.is_exceeded_by(low), low > maximum);
    if limit.is_exceeded_by(low) {
      assert!(
        limit.is_exceeded_by(high),
        "delimiter_overflow_monotonic violated: maximum={maximum}, low={low}, high={high}"
      );
    }
  }
}

#[test]
fn length_field_framing_is_invariant_under_arbitrary_chunk_splits() {
  let mut rng = SplitMix64::new(0x1377_F003_0000_0001);
  for case in 0..64 {
    let field_length = 1 + (case % 4);
    let field_offset = (case / 4) % 3;
    let byte_order = if case % 2 == 0 { ByteOrder::BigEndian } else { ByteOrder::LittleEndian };
    let max_frame_length = 4 + rng.next_usize(24) as i32;
    let params = LengthFieldParams { field_length, field_offset, max_frame_length, byte_order };
    let payload = if rng.chance_percent(70) {
      build_structured_length_stream(&mut rng, params)
    } else {
      let raw_len = rng.next_usize(24);
      rng.next_bytes(raw_len)
    };
    let chunks = split_bytes_randomly(&mut rng, &payload);
    let compute_delta = if rng.chance_percent(35) {
      Some((field_offset + field_length) as i32 + rng.next_range_i64(-2, 2) as i32)
    } else {
      None
    };

    let single = run_length_field_framing(slice::from_ref(&payload), params, compute_delta);
    let split = run_length_field_framing(&chunks, params, compute_delta);
    assert_eq!(
      single, split,
      "length_field_chunk_split_mismatch on case {case} (params={params:?}, delta={compute_delta:?}, chunks={chunks:?})"
    );
  }
}

#[test]
fn length_field_decision_overflow_precedence_matches_lean_stage_10b() {
  // Mirrors `StreamDomain.Proofs`:
  // - `length_field_too_large_precedes_negative`
  // - `length_field_negative_ignored_when_computed`
  // - `length_field_below_minimum_rejected`
  // - `length_field_accept_iff`
  let mut rng = SplitMix64::new(0x1377_F004_0000_0001);
  for case in 0..2048 {
    let parsed_length = gen_boundary_i32(&mut rng);
    let frame_size = gen_boundary_i32(&mut rng);
    let minimum_chunk_size = gen_boundary_i32(&mut rng);
    let maximum_frame_length = gen_boundary_i32(&mut rng);
    let computed = rng.next_bool();

    let decision =
      LengthFieldDecision::decide(parsed_length, frame_size, minimum_chunk_size, maximum_frame_length, computed);

    if frame_size > maximum_frame_length {
      assert_eq!(
        decision,
        LengthFieldDecision::FrameTooLarge,
        "case {case}: FrameTooLarge must precede NegativeLength and BelowMinimumChunk \
         (parsed={parsed_length}, frame={frame_size}, min={minimum_chunk_size}, max={maximum_frame_length}, computed={computed})"
      );
    }
    if computed {
      assert_ne!(
        decision,
        LengthFieldDecision::NegativeLength,
        "case {case}: NegativeLength must not occur when computed=true"
      );
    }
    if frame_size <= maximum_frame_length && (computed || parsed_length >= 0) && frame_size < minimum_chunk_size {
      assert_eq!(decision, LengthFieldDecision::BelowMinimumChunk, "case {case}: BelowMinimumChunk expected");
    }
    let should_accept =
      frame_size <= maximum_frame_length && (computed || parsed_length >= 0) && frame_size >= minimum_chunk_size;
    assert_eq!(decision == LengthFieldDecision::Accept, should_accept, "case {case}: length_field_accept_iff violated");
  }
}

#[test]
fn length_field_stage_overflow_precedes_negative_and_below_minimum_under_splits() {
  // Exercises `length_field_too_large_precedes_negative` and
  // `length_field_negative_ignored_when_computed` through raw 4-byte headers split across chunks.
  let mut rng = SplitMix64::new(0x1377_F005_0000_0001);
  for case in 0..48 {
    let byte_order = if case % 2 == 0 { ByteOrder::BigEndian } else { ByteOrder::LittleEndian };
    let field_offset = case % 3;
    let minimum = (field_offset + 4) as i32;
    let neg_length = -1 - rng.next_usize(minimum as usize) as i32;
    let frame_size = neg_length.wrapping_add(minimum);
    // Choose `max_frame_length < frame_size` so `frame_size > max_frame_length` holds
    // simultaneously with `parsed_length < 0` and `frame_size < minimum`.
    let max_frame_length = frame_size.saturating_sub(1);
    let params = LengthFieldParams { field_length: 4, field_offset, max_frame_length, byte_order };

    let mut header = rng.next_bytes(field_offset);
    header.extend_from_slice(&encode_length_bytes(neg_length as u32, 4, byte_order));
    header.extend_from_slice(&rng.next_bytes(4));
    let chunks = split_bytes_randomly(&mut rng, &header);

    let single =
      run_length_field_framing(slice::from_ref(&header), params, None).expect_err("overflow header must fail");
    let split = run_length_field_framing(&chunks, params, None).expect_err("split overflow header must fail");
    assert_eq!(single, split, "case {case}: single vs split failure message diverged");
    assert!(
      single.contains("Maximum allowed frame size"),
      "case {case}: FrameTooLarge must precede NegativeLength and BelowMinimumChunk, got `{single}`"
    );

    // With `compute_frame_size`, a negative decoded length producing a valid size is accepted
    // rather than failing with `NegativeLength`.
    let valid_params = LengthFieldParams { field_length: 4, field_offset, max_frame_length: minimum + 4, byte_order };
    let payload_len = (minimum + 2) as usize;
    let mut valid_frame = rng.next_bytes(field_offset);
    valid_frame.extend_from_slice(&encode_length_bytes(neg_length as u32, 4, byte_order));
    valid_frame.extend_from_slice(&rng.next_bytes(payload_len - minimum as usize));
    let valid_chunks = split_bytes_randomly(&mut rng, &valid_frame);
    let delta = (payload_len as i32).wrapping_sub(neg_length);
    let expected = Ok(vec![valid_frame.clone()]);
    assert_eq!(run_length_field_framing(&[valid_frame], valid_params, Some(delta)), expected);
    assert_eq!(run_length_field_framing(&valid_chunks, valid_params, Some(delta)), expected);
  }
}

#[test]
fn outer_byte_class_and_json_scanner_are_invariant_under_arbitrary_chunk_splits() {
  // Mirrors `StreamDomain.Proofs.outer_byte_class_closed`.
  for is_object_start in [false, true] {
    for is_skippable in [false, true] {
      let class = OuterByteClass::of(is_object_start, is_skippable);
      assert_eq!(class == OuterByteClass::ObjectStart, is_object_start);
      assert_eq!(class == OuterByteClass::Skip, !is_object_start && is_skippable);
      assert_eq!(class == OuterByteClass::Invalid, !is_object_start && !is_skippable);
    }
  }
  for byte in 0_u8..=u8::MAX {
    let expected = if byte == b'{' {
      OuterByteClass::ObjectStart
    } else if matches!(byte, b'[' | b']' | b',' | b' ' | b'\n' | b'\r' | b'\t') {
      OuterByteClass::Skip
    } else {
      OuterByteClass::Invalid
    };
    assert_eq!(OuterByteClass::classify(byte), expected, "OuterByteClass mismatch for byte {byte:#04x}");
  }

  let mut rng = SplitMix64::new(0x1377_F006_0000_0001);
  for case in 0..64 {
    let payload = if rng.chance_percent(75) {
      build_json_stream(&mut rng)
    } else {
      let raw_len = rng.next_usize(20);
      rng.next_bytes(raw_len)
    };
    // Upstream Apache Pekko v2.0.0 `JsonObjectParser.scala:124` bounds each `seekObject` pass by
    // `pos + maximumObjectLength` rather than `start + maximumObjectLength`, so set the limit
    // above the payload length to check chunk-split invariance of outer-byte classification,
    // object framing, string escapes, and partial-object detection.
    let max_object_length = (payload.len() + 16) as i32;
    let chunks = split_bytes_randomly(&mut rng, &payload);
    let single = run_json_scanner(&[payload], max_object_length);
    let split = run_json_scanner(&chunks, max_object_length);
    assert_eq!(
      single, split,
      "json_scanner_chunk_split_mismatch on case {case} (max={max_object_length}, chunks={chunks:?})"
    );
  }

  // Also run raw byte-chunk sequences through `SequenceRunner`.
  let config = PropertyConfig::new("json_scanner_raw_chunks", 0x1377_F007_0000_0001)
    .with_cases(32)
    .with_steps_per_case(10)
    .with_env_overrides();
  let runner = SequenceRunner::new(config);
  let result = runner.run(
    |r, steps| gen_raw_byte_chunks(r, steps, 4),
    |chunks| {
      let joined = join_chunks(chunks);
      let limit = (joined.len() + 16) as i32;
      let single = run_json_scanner(&[joined], limit);
      let split = run_json_scanner(chunks, limit);
      if single != split {
        return Err(format!("json_raw_chunk_split_mismatch: single={single:?}, split={split:?}"));
      }
      Ok(())
    },
  );
  if let Err(outcome) = result {
    panic!("{outcome}");
  }
}
