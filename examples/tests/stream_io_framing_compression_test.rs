// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Runs the pipelines of `stream_io_framing_compression` and checks their failures
//! (`RecipeParseLines.scala:28-46`, `RecipeDecompress.scala:26-38`, `StreamFileDocSpec.scala:58-80`).

use std::{fs, panic, sync::Arc, time::Duration};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{actor::actor_system::ActorSystem, bytes::byte_string::ByteString};
use fraktor_examples::{
  stream_io_framing_compression::{ByteText, CompressionFlows, LineFile, LineParser},
  stream_io_support::{StreamHost, TempDir},
};
use fraktor_stream_kernel::kernel::{
  compression::{DataFormatError, ZipError},
  dsl::{Flow, Source},
  framing::FramingError,
  io::IllegalArgumentError,
  traversal::NotUsed,
};
use fraktor_stream_port::{IoErrorKind, PortIoError};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const HELLO: &str = "Hello World";

fn host(name: &str) -> StreamHost {
  let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(10));
  StreamHost::new(ActorSystem::new(name, Arc::new(ChannelBoundary::new())), limit).expect("stream supervisor")
}

fn compress(host: &mut StreamHost, codec: Flow<ByteString, ByteString, NotUsed>) -> Vec<u8> {
  let chunks = host.collect(Source::single(ByteString::from_string(HELLO)).via(codec)).expect("compressed bytes");
  chunks.iter().flat_map(ByteString::to_vec).collect()
}

#[test]
fn lines_do_not_depend_on_the_chunks_of_the_recipe() {
  let mut host = host("ParseLines");
  let lines = LineParser::raw_data().via(LineParser::lines("\r\n", 100).expect("a delimiter"));

  assert_eq!(host.collect(lines).expect("lines"), ["Hello World\r!", "Hello Pekko!", "Hello Streams!", ""]);
}

#[test]
fn a_line_longer_than_the_maximum_frame_length_fails_the_stream() {
  let mut host = host("LongLine");
  for (maximum, fits) in [(5, true), (4, false)] {
    let lines = LineParser::lines("\n", maximum).expect("a delimiter");
    let result = host.collect(Source::single(ByteString::from_string("12345\n")).via(lines));

    if fits {
      assert_eq!(result.expect("the line fits"), ["12345"]);
    } else {
      let error = result.expect_err("the line is too long");
      assert!(error.downcast_ref::<FramingError>().is_some(), "expected a framing error, got: {error}");
    }
  }
}

#[test]
fn an_empty_delimiter_is_rejected() {
  let error = LineParser::lines("", 100).err().expect("no delimiter");
  assert!(error.downcast_ref::<IllegalArgumentError>().is_some(), "expected an illegal argument, got: {error}");
}

#[test]
fn both_formats_compress_and_restore_the_text() {
  let mut host = host("RoundTrip");
  let formats = [
    (CompressionFlows::gzip(), CompressionFlows::gunzip(), [0x1f, 0x8b]),
    (CompressionFlows::deflate(), CompressionFlows::inflate(), [0x78, 0xda]),
  ];
  for (compress_flow, decompress_flow, magic) in formats {
    let compressed = compress(&mut host, compress_flow);
    assert_eq!(compressed[..2], magic, "the header of the format");

    let text = Source::single(ByteString::from(compressed)).via(decompress_flow).via(ByteText::decode());
    assert_eq!(host.collect(text).expect("restored text").concat(), HELLO);
  }
}

#[test]
fn input_that_is_not_compressed_fails_the_decompression() {
  let mut host = host("NotCompressed");
  let plain = || Source::single(ByteString::from_string(HELLO));

  let gunzip = host.collect(plain().via(CompressionFlows::gunzip())).expect_err("not gzip data");
  assert!(gunzip.downcast_ref::<ZipError>().is_some(), "expected a zip error, got: {gunzip}");

  let inflate = host.collect(plain().via(CompressionFlows::inflate())).expect_err("not zlib data");
  assert!(inflate.downcast_ref::<DataFormatError>().is_some(), "expected a data format error, got: {inflate}");
}

#[test]
fn a_changed_gzip_checksum_fails_the_decompression() {
  let mut host = host("Checksum");
  let mut compressed = compress(&mut host, CompressionFlows::gzip());
  // The last 8 bytes are the checksum and the size.
  let checksum = compressed.len() - 8;
  compressed[checksum] ^= 1;

  let source = Source::single(ByteString::from(compressed));
  let error = host.collect(source.via(CompressionFlows::gunzip())).expect_err("a wrong checksum");
  assert!(error.downcast_ref::<ZipError>().is_some(), "expected a zip error, got: {error}");
}

#[test]
fn a_gzip_file_returns_its_lines() {
  let mut host = host("LineFile");
  let dir = TempDir::new("fraktor-examples-line-file").expect("a new directory");
  let path = dir.path().join("lines.gz");
  let file = LineFile::new(path.clone());

  let written = host.run(&file.write(vec!["first\n".into(), "second\n".into()]).expect("a path")).expect("a stream");
  let result = host.wait_for(|| written.value()).expect("in time").expect("written");

  assert_eq!(result.count(), fs::metadata(&path).expect("the file").len());
  assert_eq!(host.collect(file.read().expect("a path")).expect("lines"), ["first", "second"]);
}

#[test]
fn a_missing_file_fails_the_reading_stream() {
  let mut host = host("MissingFile");
  let dir = TempDir::new("fraktor-examples-missing-file").expect("a new directory");
  let file = LineFile::new(dir.path().join("missing.gz"));

  let error = host.collect(file.read().expect("a path")).expect_err("no file");
  let kind = error.downcast_ref::<PortIoError>().map(PortIoError::kind);
  assert_eq!(kind, Some(IoErrorKind::NotFound), "got: {error}");
}

#[test]
fn a_temporary_directory_never_takes_an_existing_path() {
  let first = TempDir::new("fraktor-examples-exclusive").expect("a new directory");
  fs::write(first.path().join("kept"), "first").expect("a file");
  let second = TempDir::new("fraktor-examples-exclusive").expect("another directory");
  let removed = second.path().to_path_buf();

  assert_ne!(first.path(), second.path());
  second.close().expect("removed");
  assert!(!removed.exists());
  assert_eq!(fs::read_to_string(first.path().join("kept")).expect("the file"), "first");
}

#[test]
fn a_temporary_directory_is_removed_with_its_files_when_its_owner_panics() {
  let dir = TempDir::new("fraktor-examples-unwind").expect("a new directory");
  let path = dir.path().to_path_buf();
  fs::write(path.join("lines.gz"), "partial").expect("a file");

  // `resume_unwind` starts the panic without the message of the panic hook.
  let unwound = panic::catch_unwind(move || {
    let _dir = dir;
    panic::resume_unwind(Box::new("boom"));
  });

  assert!(unwound.is_err());
  assert!(!path.exists());
}
