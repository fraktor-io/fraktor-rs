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

//! Stream IO recipes: lines from chunked bytes, gzip and deflate round trips, and a gzip file.
//!
//! Teaches:
//! - Splitting a byte stream into lines with `Framing::delimiter`, wherever its chunks end
//! - Compressing and decompressing with `Compression` (gzip and deflate)
//! - Writing and reading a file with `FileIO`, and its materialized `IoResult`
//! - The failures of a line that is too long and of input that is not gzip data
//!
//! Pekko v2.0.0:
//! - `docs/src/test/scala/docs/stream/cookbook/RecipeParseLines.scala:28-46`
//! - `docs/src/test/scala/docs/stream/cookbook/RecipeDecompress.scala:26-38`
//! - `docs/src/test/scala/docs/stream/io/StreamFileDocSpec.scala:58-80`
//!
//! Run:
//! `cargo run -p fraktor-examples --example stream_io_framing_compression`

use std::{
  io::{self, Write},
  sync::Arc,
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::{configuration::LoggingSettings, ActorSystem},
    logging::LogLevel,
    setup::ActorSystemSetup,
  },
  bytes::byte_string::ByteString,
};
use fraktor_examples::{
  run_example,
  stream_io_framing_compression::{ByteText, CompressionFlows, LineFile, LineParser},
  stream_io_support::{StreamHost, TempDir},
};
use fraktor_stream_kernel::kernel::{dsl::Source, error::StreamError};

const LIMIT: Duration = Duration::from_secs(30);

fn stream_error(error: StreamError) -> io::Error {
  io::Error::other(error.to_string())
}

fn parse_lines(host: &mut StreamHost, out: &mut dyn Write) -> io::Result<()> {
  let lines = LineParser::raw_data().via(LineParser::lines("\r\n", 100).map_err(stream_error)?);
  writeln!(out, "lines: {:?}", host.collect(lines).map_err(stream_error)?)?;

  let short = LineParser::raw_data().via(LineParser::lines("\r\n", 5).map_err(stream_error)?);
  match host.collect(short) {
    | Ok(lines) => writeln!(out, "at most 5 bytes: {lines:?}"),
    | Err(error) => writeln!(out, "at most 5 bytes: {error}"),
  }
}

fn round_trips(host: &mut StreamHost, out: &mut dyn Write) -> io::Result<()> {
  let hello = || Source::single(ByteString::from_string("Hello World"));
  let gzip = hello().via(CompressionFlows::gzip()).via(CompressionFlows::gunzip()).via(ByteText::decode());
  writeln!(out, "gzip: {:?}", host.collect(gzip).map_err(stream_error)?)?;

  let deflate = hello().via(CompressionFlows::deflate()).via(CompressionFlows::inflate()).via(ByteText::decode());
  writeln!(out, "deflate: {:?}", host.collect(deflate).map_err(stream_error)?)?;

  match host.collect(hello().via(CompressionFlows::gunzip())) {
    | Ok(bytes) => writeln!(out, "gunzip of plain text: {bytes:?}"),
    | Err(error) => writeln!(out, "gunzip of plain text: {error}"),
  }
}

fn file_round_trip(host: &mut StreamHost, out: &mut dyn Write) -> io::Result<()> {
  let dir = TempDir::new("fraktor-stream-io")?;
  let file = LineFile::new(dir.path().join("lines.gz"));
  let lines = vec!["Hello Pekko Stream!\n".to_owned(), "Hello file!\n".to_owned()];
  let written = file.write(lines).and_then(|graph| host.run(&graph)).and_then(|result| {
    let result = host.wait_for(|| result.value())??;
    Ok(result.was_successful())
  });
  let read = file.read().and_then(|lines| host.collect(lines));
  writeln!(out, "file written: {}", written.map_err(stream_error)?)?;
  writeln!(out, "file lines: {:?}", read.map_err(stream_error)?)?;
  dir.close()
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let system = ActorSystem::with_setup("StreamIo", Arc::new(ChannelBoundary::new()), setup);
  let mut host = StreamHost::new(system, LIMIT).map_err(stream_error)?;
  parse_lines(&mut host, out)?;
  round_trips(&mut host, out)?;
  file_round_trip(&mut host, out)?;
  host.shutdown();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
