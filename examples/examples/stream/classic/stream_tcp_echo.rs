// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! An echo server and a client, connected over TCP on a free loopback port.
//!
//! Teaches:
//! - Joining a TCP connection with an echo flow, as `connection.handleWith(echo)` does
//! - Framing on both sides, so that lines do not depend on how TCP splits the bytes
//! - Half-closing the client after its last line while the answers still arrive
//! - The end of both sides when a line is longer than the server accepts
//!
//! `fraktor-stream` has no `Tcp.bind` or `Tcp.outgoingConnection` yet. The example opens the sockets
//! with the standard library and gives them to `TcpConnectionStage`.
//!
//! Pekko v2.0.0:
//! - `docs/src/test/scala/docs/stream/io/StreamTcpDocSpec.scala:49-68` (`#echo-server-simple-handle`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example stream_tcp_echo`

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
  stream_io_support::StreamHost,
  stream_tcp_echo::{EchoConnection, EchoFlows},
};
use fraktor_stream_kernel::kernel::{error::StreamError, framing::FramingError};

const LIMIT: Duration = Duration::from_secs(30);

fn stream_error(error: StreamError) -> io::Error {
  io::Error::other(error.to_string())
}

fn exchange(host: &mut StreamHost, chunks: &[&str], out: &mut dyn Write) -> io::Result<()> {
  let chunks = chunks.iter().map(|chunk| ByteString::from_string(chunk)).collect();
  let connection = EchoConnection::open(host, chunks).map_err(stream_error)?;
  let [server, _] = connection.finish(host).map_err(stream_error)?;
  for answer in connection.answers() {
    writeln!(out, "client received: {answer}")?;
  }
  match server {
    | Ok(()) => writeln!(out, "server: completed"),
    // The message counts the bytes read so far, which depends on how TCP splits them.
    | Err(error) if error.downcast_ref::<FramingError>().is_some() => {
      writeln!(out, "server: failed: a line is longer than {} bytes", EchoFlows::MAXIMUM_FRAME_LENGTH)
    },
    | Err(error) => Err(stream_error(error)),
  }
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let system = ActorSystem::with_setup("StreamTcpEcho", Arc::new(ChannelBoundary::new()), setup);
  let mut host = StreamHost::new(system, LIMIT).map_err(stream_error)?;

  writeln!(out, "-- two lines in three chunks")?;
  exchange(&mut host, &["Hello wor", "ld\nWhat a lovely", " day\n"], out)?;
  writeln!(out, "-- a line of 300 bytes")?;
  exchange(&mut host, &["x".repeat(300).as_str(), "\n"], out)?;

  host.shutdown();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
