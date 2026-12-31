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

//! The `OutputStream` that `StreamConverters.asOutputStream` materializes (`OutputStreamAdapter`,
//! `OutputStreamSourceStage.scala:77-122`).

use std::{
  future::Future,
  io::{self, Write},
  pin::Pin,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_adaptor_std::StdBlockingWait;
use fraktor_stream_kernel::kernel::{io::output_stream_source::OutputStreamAdapter, stage::callback::AsyncFeedback};

/// A blocking writer that feeds bytes into [`OutputStreamSource`](crate::dsl::OutputStreamSource).
///
/// Each write acquires a permit from the stage's bounded buffer (blocking up to `write_timeout`)
/// and waits for the stage to accept the chunk (up to `write_timeout`). Closing the stream
/// completes the stage once all previously written chunks have been emitted downstream.
///
/// The end of the stream, by a cancellation for example, gives no permit back. A write that has no
/// permit then lasts the whole `write_timeout` and fails with [`TimedOut`](io::ErrorKind::TimedOut),
/// also when it was waiting before the end. One that gets a permit fails at once with
/// [`Other`](io::ErrorKind::Other), and uses the permit up (`OutputStreamSourceStage.scala:84-94`).
pub struct OutputStream {
  adapter: OutputStreamAdapter,
  write_timeout: Duration,
}

impl OutputStream {
  pub(crate) const fn new(adapter: OutputStreamAdapter, write_timeout: Duration) -> Self {
    Self { adapter, write_timeout }
  }

  /// Writes a single byte into the stream (`write(b: Int)`, `OutputStreamSourceStage.scala:96-98`).
  ///
  /// # Errors
  ///
  /// Returns an [`io::Error`] if the write times out or the underlying stream has been closed or
  /// cancelled.
  pub fn write_byte(&mut self, byte: u8) -> io::Result<()> {
    self.send_data(ByteString::from_array(&[byte], 0, 1))
  }

  /// Writes up to `length` bytes starting at `begin` from `array` as one chunk (`write(b, off, len)`,
  /// `OutputStreamSourceStage.scala:101-106`).
  ///
  /// An empty `array` succeeds immediately without emitting an element. Of a range that is not wholly
  /// within `array`, the part that is there is written (`ByteString.fromArray`, `ByteString.scala:3177-3185`).
  /// If there is no such part, or `length` is zero, an empty chunk is written.
  ///
  /// # Errors
  ///
  /// Returns an [`io::Error`] if the write times out or the stream is closed or cancelled.
  pub fn write_range(&mut self, array: &[u8], begin: usize, length: usize) -> io::Result<()> {
    if array.is_empty() {
      return Ok(());
    }
    self.send_data(ByteString::from_array(array, begin, length))
  }

  /// Closes the stream and signals the stage to complete once buffered chunks are emitted
  /// (`close()`, `OutputStreamSourceStage.scala:115-121`).
  ///
  /// # Errors
  ///
  /// Returns an [`io::Error`] if waiting for the stage to accept `Close` times out or fails.
  pub fn close(&mut self) -> io::Result<()> {
    let feedback = self.adapter.close();
    self.wait_feedback(feedback)
  }

  fn send_data(&mut self, data: ByteString) -> io::Result<()> {
    let deadline = Instant::now().checked_add(self.write_timeout);
    let waited = StdBlockingWait::until(deadline, |cx| self.adapter.poll_send(cx, &data));
    match waited {
      | Some(feedback) => self.wait_feedback(feedback),
      | None => Err(io::Error::new(io::ErrorKind::TimedOut, "Timed out trying to write data to stream")),
    }
  }

  fn wait_feedback(&self, mut feedback: AsyncFeedback) -> io::Result<()> {
    let deadline = Instant::now().checked_add(self.write_timeout);
    match StdBlockingWait::until(deadline, |cx| Pin::new(&mut feedback).poll(cx)) {
      | Some(Ok(())) => Ok(()),
      | Some(Err(error)) => Err(io::Error::other(error)),
      | None => Err(io::Error::new(io::ErrorKind::TimedOut, "Timed out trying to write data to stream")),
    }
  }
}

impl Write for OutputStream {
  fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
    self.write_range(buf, 0, buf.len())?;
    Ok(buf.len())
  }

  fn flush(&mut self) -> io::Result<()> {
    // Matches `OutputStreamSourceStage.scala:106-111`: flush is a no-op because the buffer only
    // reflects local acceptance, not downstream consumption.
    Ok(())
  }
}
