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
/// A read that needs to wait for stage initialization gets the full read timeout for that wait
/// and a separate full timeout for data. Only [`InputStream::close`] completes the stage.
///
/// As Pekko's `read(array)`, a read into an empty buffer fails with [`io::ErrorKind::InvalidInput`],
/// through [`Read::read`] too.
///
/// If upstream fails after copying bytes, [`Read::read`] returns the copied count and reports
/// the original error on the next valid nonempty read, including [`Self::read_range`].
/// [`Self::read_range`] itself reports a failure during copying immediately. After that error
/// is delivered, further reads wait for data until their deadlines. A failure before any bytes
/// are copied instead leaves the reader at EOF.
pub struct InputStream {
  adapter: InputStreamAdapter,
  read_timeout: Duration,
  deferred: Option<io::Error>,
}

impl InputStream {
  pub(crate) const fn new(adapter: InputStreamAdapter, read_timeout: Duration) -> Self {
    Self { adapter, read_timeout, deferred: None }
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
    self.read_progress(array, begin, length).map_err(|(_, error)| error)
  }

  fn read_progress(
    &mut self,
    array: &mut [u8],
    begin: usize,
    length: usize,
  ) -> Result<Option<usize>, (usize, io::Error)> {
    let Self { adapter, read_timeout, deferred } = self;
    loop {
      let initialized = adapter.is_initialized();
      let deadline = Instant::now().checked_add(*read_timeout);
      // The wait for the stage's start and the wait for data each get the whole timeout.
      let waited =
        StdBlockingWait::until(deadline, |cx| match adapter.poll_read_with_progress(cx, array, begin, length) {
          // Nothing arrives behind the failure that `Read::read` has deferred.
          | Poll::Pending if deferred.is_some() => Poll::Ready(deferred.take().map(|error| Err((0, error)))),
          | Poll::Pending if adapter.is_initialized() != initialized => Poll::Ready(None),
          | poll => poll.map(|read| Some(read.map_err(|(count, error)| (count, to_io_error(error))))),
        });
      match waited {
        | Some(Some(result)) => return result,
        | Some(None) => {},
        | None if initialized => return Err((0, io::Error::other("Timeout on waiting for new data"))),
        | None => {
          return Err((
            0,
            io::Error::other(format!("Timeout after {read_timeout:?} waiting for Initialized message from stage")),
          ));
        },
      }
    }
  }

  /// Closes the stream: a running stage completes, and later reads fail (`close()`).
  pub fn close(&mut self) {
    self.adapter.close();
    self.deferred = None;
  }
}

impl Read for InputStream {
  fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
    let length = buf.len();
    match self.read_progress(buf, 0, length) {
      | Ok(n) => Ok(n.unwrap_or(0)),
      | Err((0, error)) => Err(error),
      | Err((copied, error)) => {
        self.deferred = Some(error);
        Ok(copied)
      },
    }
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
