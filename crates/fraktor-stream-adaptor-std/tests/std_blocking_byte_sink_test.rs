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

//! Focused unit and failure-mapping coverage for [`StdBlockingByteSink`].

use std::io::{self, Write};
use std::sync::{Arc, Mutex};

use fraktor_stream_adaptor_std::StdBlockingByteSink;
use fraktor_stream_port::{BlockingByteSinkPort, IoErrorKind};

#[derive(Default)]
struct RecordingState {
  bytes: Vec<u8>,
  flush_count: usize,
  dropped: bool,
  max_write_chunk: Option<usize>,
  write_error: Option<(io::ErrorKind, &'static str)>,
  flush_error: Option<(io::ErrorKind, &'static str)>,
}

struct RecordingWriter {
  state: Arc<Mutex<RecordingState>>,
}

impl RecordingWriter {
  fn pair() -> (Self, Arc<Mutex<RecordingState>>) {
    let state = Arc::new(Mutex::new(RecordingState::default()));
    (Self { state: Arc::clone(&state) }, state)
  }
}

impl Write for RecordingWriter {
  fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
    let mut state = self.state.lock().expect("recording state lock");
    if let Some((kind, message)) = state.write_error {
      return Err(io::Error::new(kind, message));
    }
    let count = state.max_write_chunk.map_or(buf.len(), |limit| buf.len().min(limit));
    state.bytes.extend_from_slice(&buf[..count]);
    Ok(count)
  }

  fn flush(&mut self) -> io::Result<()> {
    let mut state = self.state.lock().expect("recording state lock");
    if let Some((kind, message)) = state.flush_error {
      return Err(io::Error::new(kind, message));
    }
    state.flush_count += 1;
    Ok(())
  }
}

impl Drop for RecordingWriter {
  fn drop(&mut self) {
    self.state.lock().expect("recording state lock").dropped = true;
  }
}

const ERROR_KIND_CASES: [(io::ErrorKind, IoErrorKind, &str); 5] = [
  (io::ErrorKind::NotFound, IoErrorKind::NotFound, "missing target"),
  (io::ErrorKind::PermissionDenied, IoErrorKind::PermissionDenied, "access denied"),
  (io::ErrorKind::AlreadyExists, IoErrorKind::AlreadyExists, "already exists"),
  (io::ErrorKind::IsADirectory, IoErrorKind::IsDirectory, "target is directory"),
  (io::ErrorKind::BrokenPipe, IoErrorKind::Other, "broken pipe"),
];

#[test]
fn writes_preserve_bytes_and_close_flushes_once_idempotently() {
  let (writer, state) = RecordingWriter::pair();
  state.lock().expect("recording state lock").max_write_chunk = Some(2);
  let mut sink = StdBlockingByteSink::new(writer);

  sink.write_all(b"").expect("empty write succeeds");
  sink.write_all(b"hello ").expect("first write succeeds");
  sink.write_all(b"world!").expect("second write succeeds");

  {
    let guard = state.lock().expect("recording state lock");
    assert_eq!(guard.bytes, b"hello world!");
    assert_eq!(guard.flush_count, 0);
    assert!(!guard.dropped);
  }

  sink.close().expect("first close succeeds");
  {
    let guard = state.lock().expect("recording state lock");
    assert_eq!(guard.bytes, b"hello world!");
    assert_eq!(guard.flush_count, 1);
    assert!(guard.dropped);
  }

  sink.close().expect("repeated close succeeds");
  sink.close().expect("third close succeeds");
  assert_eq!(state.lock().expect("recording state lock").flush_count, 1);
}

#[test]
fn explicit_flush_propagates_before_close() {
  let (writer, state) = RecordingWriter::pair();
  let mut sink = StdBlockingByteSink::new(writer);

  sink.write_all(b"part-1").expect("first write succeeds");
  sink.flush().expect("explicit flush succeeds");
  {
    let guard = state.lock().expect("recording state lock");
    assert_eq!(guard.flush_count, 1);
    assert!(!guard.dropped);
  }

  sink.write_all(b"-part-2").expect("second write succeeds");
  sink.close().expect("close succeeds");

  let guard = state.lock().expect("recording state lock");
  assert_eq!(guard.bytes, b"part-1-part-2");
  assert_eq!(guard.flush_count, 2);
  assert!(guard.dropped);
}

#[test]
fn write_failure_preserves_mapped_io_error_kind() {
  let (writer, state) = RecordingWriter::pair();
  let mut sink = StdBlockingByteSink::new(writer);

  for (io_kind, expected_kind, message) in ERROR_KIND_CASES {
    state.lock().expect("recording state lock").write_error = Some((io_kind, message));
    let err = sink.write_all(b"payload").expect_err("write must fail");
    assert_eq!(err.kind(), expected_kind);
    assert!(err.message().contains(message), "unexpected message: {}", err.message());
    assert!(!state.lock().expect("recording state lock").dropped);
  }

  state.lock().expect("recording state lock").write_error = None;
  sink.write_all(b"recovered").expect("write succeeds after clearing error");
  sink.close().expect("close succeeds after write recovery");
  assert_eq!(state.lock().expect("recording state lock").bytes, b"recovered");
}

#[test]
fn flush_failure_preserves_mapped_io_error_kind_and_keeps_writer_open() {
  let (writer, state) = RecordingWriter::pair();
  let mut sink = StdBlockingByteSink::new(writer);

  for (io_kind, expected_kind, message) in ERROR_KIND_CASES {
    state.lock().expect("recording state lock").flush_error = Some((io_kind, message));
    let err = sink.flush().expect_err("flush must fail");
    assert_eq!(err.kind(), expected_kind);
    assert!(err.message().contains(message), "unexpected message: {}", err.message());
    assert!(!state.lock().expect("recording state lock").dropped);
  }

  state.lock().expect("recording state lock").flush_error = None;
  sink.flush().expect("flush succeeds after clearing error");
  assert_eq!(state.lock().expect("recording state lock").flush_count, 1);
  sink.close().expect("close succeeds");
  assert_eq!(state.lock().expect("recording state lock").flush_count, 2);
}

#[test]
fn close_failure_preserves_mapped_io_error_kind_and_releases_writer() {
  for (io_kind, expected_kind, message) in ERROR_KIND_CASES {
    let (writer, state) = RecordingWriter::pair();
    state.lock().expect("recording state lock").flush_error = Some((io_kind, message));
    let mut sink = StdBlockingByteSink::new(writer);

    let err = sink.close().expect_err("close must propagate flush failure");
    assert_eq!(err.kind(), expected_kind);
    assert!(err.message().contains(message), "unexpected message: {}", err.message());
    assert!(state.lock().expect("recording state lock").dropped);

    let write_err = sink.write_all(b"after").expect_err("write after failed close reports Closed");
    assert_eq!(write_err.kind(), IoErrorKind::Closed);
    assert_eq!(write_err.message(), "Stream closed");

    let flush_err = sink.flush().expect_err("flush after failed close reports Closed");
    assert_eq!(flush_err.kind(), IoErrorKind::Closed);
    assert_eq!(flush_err.message(), "Stream closed");

    sink.close().expect("repeated close after failed close succeeds");
  }
}

#[test]
fn operations_after_successful_close_report_closed() {
  let (writer, state) = RecordingWriter::pair();
  let mut sink = StdBlockingByteSink::new(writer);

  sink.write_all(b"before").expect("write before close succeeds");
  sink.close().expect("close succeeds");

  let write_err = sink.write_all(b"after").expect_err("write after close reports Closed");
  assert_eq!(write_err.kind(), IoErrorKind::Closed);
  assert_eq!(write_err.message(), "Stream closed");

  let empty_write_err = sink.write_all(b"").expect_err("empty write after close reports Closed");
  assert_eq!(empty_write_err.kind(), IoErrorKind::Closed);

  let flush_err = sink.flush().expect_err("flush after close reports Closed");
  assert_eq!(flush_err.kind(), IoErrorKind::Closed);
  assert_eq!(flush_err.message(), "Stream closed");

  let guard = state.lock().expect("recording state lock");
  assert_eq!(guard.bytes, b"before");
  assert_eq!(guard.flush_count, 1);
  assert!(guard.dropped);
}
