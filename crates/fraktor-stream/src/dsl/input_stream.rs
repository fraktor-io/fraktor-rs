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

//! The `InputStream` that `StreamConverters.asInputStream` materializes (`InputStreamAdapter`,
//! `InputStreamSinkStage.scala:123-256`).

use std::{
  io::{self, Read},
  task::Poll,
  time::{Duration, Instant},
};

use fraktor_stream_adaptor_std::StdBlockingWait;
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  io::{input_stream_sink::InputStreamAdapter, IllegalArgumentError},
};

/// A blocking reader of the bytes a stream sends to [`InputStreamSink`](crate::dsl::InputStreamSink).
///
/// Each read waits at most the read timeout for the stage. As with Pekko's `InputStream`, only
/// [`InputStream::close`] completes the stage.
///
/// As Pekko's `read(array)`, a read into an empty buffer fails with [`io::ErrorKind::InvalidInput`],
/// through [`Read::read`] too.
pub struct InputStream {
  adapter: InputStreamAdapter,
  read_timeout: Duration,
}

impl InputStream {
  pub(crate) const fn new(adapter: InputStreamAdapter, read_timeout: Duration) -> Self {
    Self { adapter, read_timeout }
  }

  /// Reads one byte, or `None` once the stream completed (`read()`).
  ///
  /// # Errors
  ///
  /// Returns the errors of [`InputStream::read_range`].
  pub fn read_byte(&mut self) -> io::Result<Option<u8>> {
    let mut byte = [0_u8; 1];
    match self.read_range(&mut byte, 0, 1)? {
      | Some(1) => Ok(Some(byte[0])),
      | None => Ok(None),
      | Some(length) => Err(io::Error::other(format!("Invalid length [{length}]"))),
    }
  }

  /// Reads at most `length` bytes into `array` from `begin` on, and returns how many it read, or
  /// `None` once the stream completed (`read(array, begin, length)`).
  ///
  /// A zero `length` reads nothing and returns `Some(0)` at once.
  ///
  /// # Errors
  ///
  /// Returns [`io::ErrorKind::InvalidInput`] when `begin` and `length` do not fit into a non-empty
  /// `array`, and an error when the stream failed, the stage stopped, the stream is closed, or no
  /// data arrived within the read timeout.
  pub fn read_range(&mut self, array: &mut [u8], begin: usize, length: usize) -> io::Result<Option<usize>> {
    let adapter = &mut self.adapter;
    loop {
      let initialized = adapter.is_initialized();
      let deadline = Instant::now().checked_add(self.read_timeout);
      let waited = StdBlockingWait::until(deadline, |cx| match adapter.poll_read(cx, array, begin, length) {
        | Poll::Pending if adapter.is_initialized() != initialized => Poll::Ready(None),
        | poll => poll.map(Some),
      });
      // The wait for the stage's start and the wait for data each get the whole timeout.
      match waited {
        | Some(Some(result)) => return result.map_err(to_io_error),
        | Some(None) => {},
        | None if initialized => return Err(io::Error::other("Timeout on waiting for new data")),
        | None => {
          return Err(io::Error::other(format!(
            "Timeout after {:?} waiting for Initialized message from stage",
            self.read_timeout
          )));
        },
      }
    }
  }

  /// Closes the stream: a running stage completes, and later reads fail (`close()`).
  pub fn close(&mut self) {
    self.adapter.close();
  }
}

impl Read for InputStream {
  fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
    let length = buf.len();
    Ok(self.read_range(buf, 0, length)?.unwrap_or(0))
  }
}

fn to_io_error(error: StreamError) -> io::Error {
  let kind = if error.downcast_ref::<IllegalArgumentError>().is_some() {
    io::ErrorKind::InvalidInput
  } else {
    io::ErrorKind::Other
  };
  io::Error::new(kind, error)
}
