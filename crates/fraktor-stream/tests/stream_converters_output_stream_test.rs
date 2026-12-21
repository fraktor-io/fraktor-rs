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

//! Public `StreamConverters::from_output_stream` coverage for auto-flush and factory failures.

use std::{
  io::{self, Write},
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream::dsl::StreamConverters;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  io::{IoOperationIncompleteError, IoResultFuture, OutputStreamSinkStage},
};
use fraktor_stream_testkit::testkit::LinearStreamProbe;

#[derive(Debug, Clone, PartialEq, Eq)]
enum WriteEvent {
  Write(Vec<u8>),
  Flush,
}

type EventLog = Arc<Mutex<Vec<WriteEvent>>>;

struct RecordingWriter {
  events: EventLog,
}

impl Write for RecordingWriter {
  fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
    self.events.lock().unwrap().push(WriteEvent::Write(buf.to_vec()));
    Ok(buf.len())
  }

  fn flush(&mut self) -> io::Result<()> {
    self.events.lock().unwrap().push(WriteEvent::Flush);
    Ok(())
  }
}

fn run_chunks(chunks: &[&[u8]], sink: OutputStreamSinkStage) -> IoResultFuture {
  let items: Vec<Result<ByteString, StreamError>> =
    chunks.iter().map(|chunk| Ok(ByteString::from_array(chunk, 0, chunk.len()))).collect();
  let (mut probe, future) =
    LinearStreamProbe::<ByteString, ByteString>::scripted_to_sink(items, Vec::new(), &sink, &Attributes::none());
  probe.run_until_idle();
  future
}

fn written_bytes(events: &[WriteEvent]) -> Vec<u8> {
  let mut out = Vec::new();
  for event in events {
    if let WriteEvent::Write(bytes) = event {
      out.extend_from_slice(bytes);
    }
  }
  out
}

fn run_recording(chunks: &[&[u8]], auto_flush: bool) -> (Vec<WriteEvent>, u64) {
  let events = EventLog::default();
  let writer_events = events.clone();
  let sink =
    StreamConverters::from_output_stream(move || Ok(RecordingWriter { events: writer_events.clone() }), auto_flush);
  let future = run_chunks(chunks, sink);
  let result = future.value().expect("io result completed").expect("io result succeeded");
  assert!(result.was_successful());
  let recorded = events.lock().unwrap().clone();
  (recorded, result.count())
}

#[test]
fn from_output_stream_auto_flush_modes_deliver_same_bytes_and_only_enabled_flushes_between_chunks() {
  let chunks: [&[u8]; 2] = [b"hello", b"world"];

  let (disabled_events, disabled_count) = run_recording(&chunks, false);
  let (enabled_events, enabled_count) = run_recording(&chunks, true);

  assert_eq!(written_bytes(&disabled_events), b"helloworld");
  assert_eq!(written_bytes(&enabled_events), b"helloworld");
  assert_eq!(disabled_count, 10);
  assert_eq!(enabled_count, 10);

  assert_eq!(disabled_events[..2], [WriteEvent::Write(b"hello".to_vec()), WriteEvent::Write(b"world".to_vec())]);
  assert_eq!(
    enabled_events[..4],
    [WriteEvent::Write(b"hello".to_vec()), WriteEvent::Flush, WriteEvent::Write(b"world".to_vec()), WriteEvent::Flush,]
  );
}

#[test]
fn from_output_stream_failing_factory_reports_opening_failure_and_writes_no_bytes() {
  for auto_flush in [false, true] {
    let calls = Arc::new(AtomicUsize::new(0));
    let factory_calls = calls.clone();
    let sink = StreamConverters::from_output_stream(
      move || -> io::Result<RecordingWriter> {
        factory_calls.fetch_add(1, Ordering::SeqCst);
        Err(io::Error::new(io::ErrorKind::PermissionDenied, "cannot open output stream"))
      },
      auto_flush,
    );

    let future = run_chunks(&[b"hello", b"world"], sink);
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let error = future.value().expect("io result completed").expect_err("io result failed");
    let incomplete = error.downcast_ref::<IoOperationIncompleteError>().expect("IoOperationIncompleteError");
    assert_eq!(incomplete.count(), 0);
    assert!(
      incomplete.cause().to_string().contains("cannot open output stream"),
      "unexpected cause: {}",
      incomplete.cause()
    );
    let io_error = incomplete.cause().downcast_ref::<io::Error>().expect("underlying std::io::Error");
    assert_eq!(io_error.kind(), io::ErrorKind::PermissionDenied);
  }
}
