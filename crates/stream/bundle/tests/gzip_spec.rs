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

//! Port of `stream-tests/src/test/scala/org/apache/pekko/stream/io/compression/GzipSpec.scala`,
//! `GzipAutoFlushSpec.scala` and `GzipWithCustomCompressionLevelSpec.scala`, each with the cases
//! of the abstract `CoderSpec.scala` (#1900).
//!
//! `streamEncode` is the output of `java.util.zip.GZIPOutputStream` (Java 26 JVM, default level),
//! kept as fixtures, and `streamDecode` is an independent gzip reader that checks every member's
//! CRC-32 and size.

extern crate fraktor_actor;

use std::sync::Arc;

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream::dsl::Compression;
use fraktor_stream_adaptor_deflate::MinizDeflateCodecFactory;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  compression::{Compressor, DataFormatError, GzipCompressor, ZipError, BEST_COMPRESSION, BEST_SPEED},
  error::StreamError,
  operators::FlowStage,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{CoderSpecTexts, LinearStreamProbe};
use miniz_oxide::{
  inflate::stream::{inflate, InflateState},
  DataFormat, MZFlush, MZStatus,
};

const REF_EMPTY: &[u8] = include_bytes!("fixtures/compression/ref_gzip_empty.bin");
const REF_SMALL: &[u8] = include_bytes!("fixtures/compression/ref_gzip_small.bin");
const REF_LARGE: &[u8] = include_bytes!("fixtures/compression/ref_gzip_large.bin");
const REF_ONES: &[u8] = include_bytes!("fixtures/compression/ref_gzip_ones.bin");

struct GzipCodec<const LEVEL: i32, const AUTO_FLUSH: bool>;

impl<const LEVEL: i32, const AUTO_FLUSH: bool> GzipCodec<LEVEL, AUTO_FLUSH> {
  fn new_compressor() -> Box<dyn Compressor> {
    Box::new(GzipCompressor::new(&MinizDeflateCodecFactory, LEVEL).expect("compressor"))
  }

  fn encoder_flow() -> Arc<dyn FlowStage<Mat = NotUsed>> {
    Compression::gzip_with_level_and_auto_flush(LEVEL, AUTO_FLUSH)
  }

  fn decoder_flow(max_bytes_per_chunk: i32) -> Arc<dyn FlowStage<Mat = NotUsed>> {
    Compression::gzip_decompress(max_bytes_per_chunk)
  }

  fn default_decoder_flow() -> Arc<dyn FlowStage<Mat = NotUsed>> {
    Self::decoder_flow(Compression::MAX_BYTES_PER_CHUNK_DEFAULT)
  }

  fn stream_encode(input: &[u8]) -> Vec<u8> {
    reference_stream(input).to_vec()
  }

  fn stream_decode(input: &[u8]) -> Vec<u8> {
    reference_gunzip(input)
  }

  fn is_corrupt_input(error: &StreamError) -> bool {
    error.downcast_ref::<DataFormatError>().is_some()
  }

  // Pekko v2.0.0 `GzipDecompressor.scala:33,41-60` reads each member in turn, and
  // `ByteStringParser.scala:92-93` fails the stage when the corrupt member is inflated.
  const CORRUPT_SUBSEQUENT_BLOCK_MESSAGE: &'static str = "invalid deflate data: Data";
  const DECODED_BEFORE_CORRUPT_SUBSEQUENT_BLOCK: &'static [&'static str] = &["Hello,", " dear "];

  fn corrupt_subsequent_block_failure(error: &StreamError) -> Option<String> {
    error.downcast_ref::<DataFormatError>().map(ToString::to_string)
  }

  const fn auto_flush() -> bool {
    AUTO_FLUSH
  }
}

fn reference_stream(input: &[u8]) -> &'static [u8] {
  match input {
    | [] => REF_EMPTY,
    | [1, 1, 1, 1, 1, 1, 1, 1, 1, 1] => REF_ONES,
    | text if text == CoderSpecTexts::SMALL.as_bytes() => REF_SMALL,
    | text if text == CoderSpecTexts::LARGE.as_bytes() => REF_LARGE,
    | _ => panic!("no reference stream fixture for {} bytes", input.len()),
  }
}

fn reference_crc32(bytes: &[u8]) -> u32 {
  let table: Vec<u32> = (0..256_u32)
    .map(|entry| (0..8).fold(entry, |crc, _| if crc & 1 == 1 { 0xEDB8_8320 ^ (crc >> 1) } else { crc >> 1 }))
    .collect();
  !bytes.iter().fold(0xFFFF_FFFF_u32, |crc, byte| table[((crc ^ u32::from(*byte)) & 0xFF) as usize] ^ (crc >> 8))
}

fn skip_zero_terminated(input: &[u8], mut position: usize) -> usize {
  while input[position] != 0 {
    position += 1;
  }
  position + 1
}

// GZIPInputStream: reads concatenated members and rejects a CRC-32 or ISIZE mismatch.
fn reference_gunzip(input: &[u8]) -> Vec<u8> {
  assert!(!input.is_empty(), "the stream must contain a gzip member");
  let mut output = Vec::new();
  let mut position = 0;
  while position < input.len() {
    assert_eq!(&input[position..position + 3], &[0x1F, 0x8B, 8], "gzip member header");
    let flags = input[position + 3];
    position += 10;
    if flags & 4 != 0 {
      position += 2 + usize::from(u16::from_le_bytes([input[position], input[position + 1]]));
    }
    if flags & 8 != 0 {
      position = skip_zero_terminated(input, position);
    }
    if flags & 16 != 0 {
      position = skip_zero_terminated(input, position);
    }
    if flags & 2 != 0 {
      position += 2;
    }
    let mut state = InflateState::new_boxed(DataFormat::Raw);
    let mut member = Vec::new();
    let mut buffer = vec![0_u8; 4096];
    loop {
      let result = inflate(&mut state, &input[position..], &mut buffer, MZFlush::None);
      position += result.bytes_consumed;
      member.extend_from_slice(&buffer[..result.bytes_written]);
      match result.status {
        | Ok(MZStatus::StreamEnd) => break,
        | Ok(_) => {},
        | Err(error) => panic!("invalid deflate data: {error:?}"),
      }
    }
    let trailer = &input[position..position + 8];
    assert_eq!(u32::from_le_bytes(trailer[..4].try_into().unwrap()), reference_crc32(&member), "CRC-32");
    assert_eq!(u32::from_le_bytes(trailer[4..].try_into().unwrap()), member.len() as u32, "ISIZE");
    position += 8;
    output.extend(member);
  }
  output
}

fn assert_failed_with_zip_error(result: Result<ByteString, StreamError>, message: &str) {
  assert_zip_error(result.expect_err("decoding must fail"), message);
}

fn assert_zip_error(error: StreamError, message: &str) {
  let zip = error.downcast_ref::<ZipError>().unwrap_or_else(|| panic!("not a ZipError: {error}"));
  assert_eq!(zip.message(), message);
}

#[test]
fn rejects_bad_first_gzip_magic_byte_without_waiting_for_the_rest() {
  assert_gzip_error_before_upstream_finish(&[0x00]);
}

#[test]
fn rejects_bad_second_gzip_magic_byte_without_waiting_for_the_method() {
  assert_gzip_error_before_upstream_finish(&[0x1F, 0x00]);
}

fn assert_gzip_error_before_upstream_finish(prefix: &[u8]) {
  // GzipDecompressor.scala:47-48 rejects each magic byte as soon as it mismatches.
  let decoder = Compression::gzip_decompress(Compression::MAX_BYTES_PER_CHUNK_DEFAULT);
  let mut probe = LinearStreamProbe::<ByteString, ByteString>::manual(vec![decoder], &Attributes::none());
  probe.request(1).expect_request().send_next(ByteString::from_array(prefix, 0, prefix.len()));
  assert_zip_error(probe.expect_error(), "Not in GZIP format");
}

#[test]
fn rejects_bad_gzip_crc_without_waiting_for_isize() {
  // GzipDecompressor.scala:68-70 checks the CRC before reading ISIZE.
  let mut member = REF_SMALL.to_vec();
  let crc = member.len() - 8;
  member[crc] ^= 1;
  member.truncate(crc + 4);
  let decoder = Compression::gzip_decompress(Compression::MAX_BYTES_PER_CHUNK_DEFAULT);
  let mut probe = LinearStreamProbe::<ByteString, ByteString>::manual(vec![decoder], &Attributes::none());
  probe.request(2).expect_request().send_next(ByteString::from_array(&member, 0, member.len()));
  probe.expect_next(ByteString::from_string(CoderSpecTexts::SMALL));
  assert_zip_error(probe.expect_error(), "Corrupt data (CRC32 checksum error)");
}

#[test]
fn zero_gzip_chunk_limit_completes_empty_members_and_fails_for_data() {
  let decode = |bytes: &[u8]| {
    let input = ByteString::from_array(bytes, 0, bytes.len());
    LinearStreamProbe::<ByteString, ByteString>::from_elements(vec![input], vec![Compression::gzip_decompress(0)])
      .run_to_seq()
  };
  assert!(decode(REF_EMPTY).unwrap().is_empty());
  assert_zip_error(decode(REF_ONES).expect_err("the member has output"), "Truncated GZIP stream");
}

macro_rules! gzip_extra_cases {
  () => {
    #[test]
    fn decode_concatenated_compressions() {
      let input = coder_join(&[encode("Hello, "), encode("dear "), encode("User!")]);
      assert_eq!(our_decode(&input).unwrap().decode_string(), "Hello, dear User!");
    }

    #[test]
    fn throw_an_error_on_truncated_input() {
      let truncated = stream_encode(&coder_bytes(CoderSpecTexts::SMALL)).drop_right(5);
      super::assert_failed_with_zip_error(our_decode(&truncated), "Truncated GZIP stream");
    }

    #[test]
    fn throw_an_error_if_compressed_data_is_just_missing_the_trailer_at_the_end() {
      let broken = Codec::new_compressor().compress(&coder_bytes("abcdefghijkl")).expect("compress");
      super::assert_failed_with_zip_error(our_decode(&broken), "Truncated GZIP stream");
    }

    #[test]
    fn throw_early_if_header_is_corrupt() {
      let corrupt = ByteString::from_array(&[0, 1, 2, 3, 4], 0, 5);
      super::assert_failed_with_zip_error(our_decode(&corrupt), "Not in GZIP format");
    }
  };
}

// `GzipSpec.extraTests` only: `GzipWithCustomCompressionLevelSpec` overrides it without this case.
macro_rules! gzip_ratio_case {
  () => {
    #[test]
    fn provide_a_better_compression_ratio_than_the_standard_gzip_gunzip_streams() {
      let large = coder_bytes(CoderSpecTexts::LARGE);
      assert!(our_encode(&large).len() < stream_encode(&large).len());
    }
  };
}

mod gzip_default_spec {
  use super::*;

  type Codec = GzipCodec<BEST_COMPRESSION, true>;

  coder_spec_cases!(Codec);
  gzip_extra_cases!();

  gzip_ratio_case!();
}

mod gzip_auto_flush_spec {
  use super::*;

  type Codec = GzipCodec<BEST_COMPRESSION, false>;

  coder_spec_cases!(Codec);
  gzip_extra_cases!();

  gzip_ratio_case!();
}

mod gzip_with_custom_compression_level_spec {
  use super::*;

  type Codec = GzipCodec<BEST_SPEED, true>;

  coder_spec_cases!(Codec);
  gzip_extra_cases!();
}
