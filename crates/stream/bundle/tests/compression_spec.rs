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

//! Port of `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/CompressionSpec.scala`
//! (#1900).

extern crate fraktor_actor;

use std::sync::Arc;

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream::dsl::Compression;
use fraktor_stream_adaptor_deflate::MinizDeflateCodecFactory;
use fraktor_stream_adaptor_zstd::ZstdCodecFactory;
use fraktor_stream_kernel::kernel::compression::zstd::stages::ZstdCompressor;
use fraktor_stream_kernel::kernel::{
  compression::{Compressor, DeflateCompressor, GzipCompressor, BEST_COMPRESSION},
  dsl::Source,
  io::IllegalArgumentError,
  operators::{FlowStage, MapStage},
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{LinearStreamProbe, TestSink};

use crate::support::{running_streams, started_system, DecoderFlow};

const DATA: &str = "hello world";

fn gzip(text: &str) -> ByteString {
  let mut compressor = GzipCompressor::new(&MinizDeflateCodecFactory, BEST_COMPRESSION).unwrap();
  compressor.compress_and_finish(&ByteString::from_string(text)).unwrap()
}

fn deflate(text: &str) -> ByteString {
  let mut compressor = DeflateCompressor::new(&MinizDeflateCodecFactory, BEST_COMPRESSION, false).unwrap();
  compressor.compress_and_finish(&ByteString::from_string(text)).unwrap()
}

fn zstd(text: &str) -> ByteString {
  let mut compressor = ZstdCompressor::with_defaults(&ZstdCodecFactory).unwrap();
  compressor.compress_and_finish(&ByteString::from_string(text)).unwrap()
}

fn decompress_to_string(compressed: ByteString, decoder: Arc<dyn FlowStage<Mat = NotUsed>>) -> String {
  let operators = vec![
    decoder,
    Arc::new(MapStage::new(|bytes: ByteString| bytes.decode_string())) as Arc<dyn FlowStage<Mat = NotUsed>>,
  ];
  LinearStreamProbe::<ByteString, String>::from_elements(vec![compressed], operators).run_to_seq().unwrap().concat()
}

#[test]
fn gzip_decompression_be_able_to_decompress_a_gzipped_stream() {
  assert_eq!(
    decompress_to_string(gzip(DATA), Compression::gzip_decompress(Compression::MAX_BYTES_PER_CHUNK_DEFAULT)),
    DATA
  );
}

#[test]
fn deflate_decompression_be_able_to_decompress_a_deflated_stream() {
  assert_eq!(decompress_to_string(deflate(DATA), Compression::inflate(Compression::MAX_BYTES_PER_CHUNK_DEFAULT)), DATA);
}

#[test]
fn zstd_decompression_be_able_to_decompress_a_zstd_stream() {
  let decoder = Compression::zstd_decompress(Compression::ZSTD_DECOMPRESS_MAX_BLOCK_SIZE).unwrap();
  assert_eq!(decompress_to_string(zstd(DATA), decoder), DATA);
}

#[test]
fn negative_decoder_chunk_limits_fail_at_materialization() {
  // DeflateDecompressorBase.scala:40 allocates the buffer while the logic is created, so the flow
  // itself can be built and every materialization fails.
  let (mut system, materializer) = started_system("NegativeDecoderChunkLimits");
  let decoders = [
    (gzip(DATA), Compression::gzip_decompress(-1)),
    (deflate(DATA), Compression::inflate(-1)),
    (deflate(DATA), Compression::inflate_with_nowrap(-1, true)),
  ];
  for (compressed, decoder) in decoders {
    let decoded = Source::from_vec(vec![compressed]).via_stage(DecoderFlow::new(decoder));
    for _ in 1..=2 {
      let result = decoded.run_with(&TestSink::probe::<ByteString>(), &materializer);
      let Err(error) = result else { panic!("a negative chunk limit must fail the materialization") };
      assert_eq!(
        error.downcast_ref::<IllegalArgumentError>(),
        Some(&IllegalArgumentError::new("negative max_bytes_per_chunk: -1"))
      );
      assert_eq!(running_streams(&mut system, &materializer), 0, "a failed materialization starts nothing");
    }
  }
  materializer.shutdown();
  system.terminate();
}

#[test]
fn invalid_deflate_and_gzip_levels_fail_with_illegal_argument() {
  // DeflateCompressor.scala:29 invokes `java.util.zip.Deflater`, whose constructor rejects level 10.
  for flow in [Compression::deflate_with(10, false), Compression::gzip_with_level(10)] {
    let result =
      LinearStreamProbe::<ByteString, ByteString>::from_elements(vec![ByteString::from_string(DATA)], vec![flow])
        .run_to_seq();
    let error = result.expect_err("an invalid level fails the stream");
    assert!(error.downcast_ref::<IllegalArgumentError>().is_some(), "{error:?}");
  }
}
