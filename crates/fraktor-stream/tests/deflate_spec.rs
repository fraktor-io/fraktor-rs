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

//! Port of `stream-tests/src/test/scala/org/apache/pekko/stream/io/compression/DeflateSpec.scala`
//! and `DeflateAutoFlushSpec.scala`, each with the cases of the abstract `CoderSpec.scala` (#1900).
//!
//! `streamEncode` is the output of `java.util.zip.DeflaterOutputStream` (Java 26 JVM, default level),
//! kept as fixtures, and `streamDecode` inflates with `miniz_oxide` as `InflaterInputStream` does.

extern crate fraktor_actor;

use std::sync::Arc;

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream::dsl::Compression;
use fraktor_stream_adaptor_deflate::MinizDeflateCodecFactory;
use fraktor_stream_kernel::kernel::{
  compression::{Compressor, DataFormatError, DeflateCompressor, BEST_COMPRESSION},
  error::StreamError,
  io::IllegalStateError,
  operators::FlowStage,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{CoderSpecTexts, LinearStreamProbe};
use miniz_oxide::inflate::decompress_to_vec_zlib;

const REF_EMPTY: &[u8] = include_bytes!("fixtures/compression/ref_deflate_empty.bin");
const REF_SMALL: &[u8] = include_bytes!("fixtures/compression/ref_deflate_small.bin");
const REF_LARGE: &[u8] = include_bytes!("fixtures/compression/ref_deflate_large.bin");
const REF_ONES: &[u8] = include_bytes!("fixtures/compression/ref_deflate_ones.bin");

#[test]
fn drains_all_deflate_output_with_a_one_byte_chunk_limit() {
  let input = ByteString::from_array(REF_ONES, 0, REF_ONES.len());
  let mut probe =
    LinearStreamProbe::<ByteString, ByteString>::from_elements(vec![input], vec![Compression::inflate(1)]);
  let chunks = probe.run_to_seq().expect("the zlib member must complete");
  assert_eq!(chunks.len(), 10, "all ten bytes must be emitted in separate chunks");
  assert!(chunks.iter().all(|chunk| chunk.to_vec() == [1]));
}

#[test]
fn zero_deflate_chunk_limit_completes_without_output() {
  for bytes in [REF_EMPTY, REF_ONES] {
    assert!(inflate_with_zero_chunk_limit(bytes).expect("deflate accepts truncation at upstream finish").is_empty());
  }
}

#[test]
fn zero_deflate_chunk_limit_defers_checksum_until_output_is_drained() {
  // Pekko v2.0.0 reaches the zlib checksum with a zero-length buffer only for an empty member.
  let mut empty = REF_EMPTY.to_vec();
  *empty.last_mut().expect("zlib checksum") ^= 1;
  let error = inflate_with_zero_chunk_limit(&empty).expect_err("the empty member reaches its checksum");
  assert!(error.downcast_ref::<DataFormatError>().is_some());

  let mut nonempty = REF_ONES.to_vec();
  *nonempty.last_mut().expect("zlib checksum") ^= 1;
  assert!(inflate_with_zero_chunk_limit(&nonempty).expect("inflate awaits space for the first byte").is_empty());
}

fn inflate_with_zero_chunk_limit(bytes: &[u8]) -> Result<Vec<ByteString>, StreamError> {
  let input = ByteString::from_array(bytes, 0, bytes.len());
  LinearStreamProbe::<ByteString, ByteString>::from_elements(vec![input], vec![Compression::inflate(0)]).run_to_seq()
}

struct DeflateCodec<const AUTO_FLUSH: bool>;

impl<const AUTO_FLUSH: bool> DeflateCodec<AUTO_FLUSH> {
  fn new_compressor() -> Box<dyn Compressor> {
    Box::new(DeflateCompressor::new(&MinizDeflateCodecFactory, BEST_COMPRESSION, false).expect("compressor"))
  }

  fn encoder_flow() -> Arc<dyn FlowStage<Mat = NotUsed>> {
    Compression::deflate_with_auto_flush(BEST_COMPRESSION, false, AUTO_FLUSH)
  }

  fn decoder_flow(max_bytes_per_chunk: i32) -> Arc<dyn FlowStage<Mat = NotUsed>> {
    Compression::inflate(max_bytes_per_chunk)
  }

  fn default_decoder_flow() -> Arc<dyn FlowStage<Mat = NotUsed>> {
    Self::decoder_flow(Compression::MAX_BYTES_PER_CHUNK_DEFAULT)
  }

  fn stream_encode(input: &[u8]) -> Vec<u8> {
    match input {
      | [] => REF_EMPTY,
      | [1, 1, 1, 1, 1, 1, 1, 1, 1, 1] => REF_ONES,
      | text if text == CoderSpecTexts::SMALL.as_bytes() => REF_SMALL,
      | text if text == CoderSpecTexts::LARGE.as_bytes() => REF_LARGE,
      | _ => panic!("no reference stream fixture for {} bytes", input.len()),
    }
    .to_vec()
  }

  fn stream_decode(input: &[u8]) -> Vec<u8> {
    decompress_to_vec_zlib(input).expect("valid zlib data")
  }

  fn is_corrupt_input(error: &StreamError) -> bool {
    error.downcast_ref::<DataFormatError>().is_some()
  }

  // Pekko v2.0.0 `DeflateDecompressor.scala:35` never resets the inflater after the first zlib stream,
  // so the second one spins until `ByteStringParser.scala:108-114` fails the stage.
  const CORRUPT_SUBSEQUENT_BLOCK_MESSAGE: &'static str = "Parsing logic didn't produce result after 1000 steps. \
                                                          Aborting processing to avoid infinite cycles. In the \
                                                          unlikely case that the parsing logic needs more \
                                                          recursion, override ParsingLogic.recursionLimit.";
  const DECODED_BEFORE_CORRUPT_SUBSEQUENT_BLOCK: &'static [&'static str] = &["Hello,"];

  fn corrupt_subsequent_block_failure(error: &StreamError) -> Option<String> {
    error.downcast_ref::<IllegalStateError>().map(ToString::to_string)
  }

  const fn auto_flush() -> bool {
    AUTO_FLUSH
  }
}

macro_rules! deflate_extra_cases {
  () => {
    #[test]
    fn throw_early_if_header_is_corrupt() {
      let corrupt = ByteString::from_array(&[0, 1, 2, 3, 4], 0, 5);
      let error = our_decode(&corrupt).expect_err("a corrupt header must fail");
      assert!(error.downcast_ref::<DataFormatError>().is_some(), "not a DataFormatError: {error}");
    }
  };
}

mod deflate_default_spec {
  use super::*;

  type Codec = DeflateCodec<true>;

  coder_spec_cases!(Codec);
  deflate_extra_cases!();
}

mod deflate_auto_flush_spec {
  use super::*;

  type Codec = DeflateCodec<false>;

  coder_spec_cases!(Codec);
  deflate_extra_cases!();
}
