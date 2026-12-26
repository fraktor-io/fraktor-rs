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

//! Port of `stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSinkSpec.scala`
//! (#1900).

extern crate fraktor_actor;

use std::{
  io::{self, Write},
  sync::{Arc, Mutex},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream::dsl::StreamConverters;
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, DispatcherAttribute},
  dsl::Source,
  error::StreamError,
  io::{IoOperationIncompleteError, IoResultFuture, OutputStreamSinkStage},
};
use fraktor_stream_port::{BlockingByteSinkPort, IoErrorKind, PortIoError};
use fraktor_stream_testkit::testkit::LinearStreamProbe;

use crate::support::{started_system_with_dispatchers, TestTime};

type Log = Arc<Mutex<Vec<String>>>;

#[derive(Clone, Copy, Default)]
struct Behavior {
  log_flush: bool,
  write_fails: bool,
  close_fails: bool,
}

struct RecordingStream {
  log: Log,
  behavior: Behavior,
}

impl BlockingByteSinkPort for RecordingStream {
  fn write_all(&mut self, bytes: &[u8]) -> Result<(), PortIoError> {
    if self.behavior.write_fails {
      return Err(PortIoError::new(IoErrorKind::Other, "Boom!"));
    }
    self.log.lock().unwrap().push(String::from_utf8_lossy(bytes).into_owned());
    Ok(())
  }

  fn flush(&mut self) -> Result<(), PortIoError> {
    if self.behavior.log_flush {
      self.log.lock().unwrap().push(String::from("flush"));
    }
    Ok(())
  }

  fn close(&mut self) -> Result<(), PortIoError> {
    if self.behavior.close_fails {
      return Err(PortIoError::new(IoErrorKind::Other, "Boom!"));
    }
    self.log.lock().unwrap().push(String::from("closed"));
    Ok(())
  }
}

fn sink(log: &Log, behavior: Behavior, auto_flush: bool) -> OutputStreamSinkStage {
  let log = log.clone();
  OutputStreamSinkStage::new(
    move || Ok(Box::new(RecordingStream { log: log.clone(), behavior }) as Box<dyn BlockingByteSinkPort>),
    auto_flush,
  )
}

fn run(items: Vec<Result<ByteString, StreamError>>, sink: OutputStreamSinkStage) -> IoResultFuture {
  let (mut probe, future) =
    LinearStreamProbe::<ByteString, ByteString>::scripted_to_sink(items, Vec::new(), &sink, &Attributes::none());
  probe.run_until_idle();
  future
}

fn data(texts: &[&str]) -> Vec<Result<ByteString, StreamError>> {
  texts.iter().map(|t| Ok(ByteString::from_string(t))).collect()
}

fn assert_incomplete(future: &IoResultFuture) {
  let error = future.value().expect("completed").expect_err("failed");
  assert!(error.downcast_ref::<IoOperationIncompleteError>().is_some(), "got {error}");
}

// OutputStreamSink must: write bytes to void OutputStream
#[test]
fn write_bytes_to_void_output_stream() {
  let log = Log::default();
  let future = run(data(&["a", "c", "c"]), sink(&log, Behavior::default(), false));
  assert_eq!(log.lock().unwrap()[..3], ["a", "c", "c"]);
  let result = future.value().expect("completed").expect("successful");
  assert_eq!(result.count(), 3);
  assert!(result.was_successful());
}

// OutputStreamSink must: auto flush when enabled
#[test]
fn auto_flush_when_enabled() {
  let log = Log::default();
  run(data(&["a", "c"]), sink(&log, Behavior { log_flush: true, ..Behavior::default() }, true));
  assert_eq!(log.lock().unwrap()[..4], ["a", "flush", "c", "flush"]);
}

// OutputStreamSink must: close underlying stream when error received
#[test]
fn close_underlying_stream_when_error_received() {
  let log = Log::default();
  run(vec![Err(StreamError::from_message("Boom!"))], sink(&log, Behavior::default(), false));
  assert_eq!(*log.lock().unwrap(), ["closed"]);
}

// OutputStreamSink must: complete materialized value with the error for upstream
#[test]
fn complete_materialized_value_with_the_error_for_upstream() {
  let log = Log::default();
  assert_incomplete(&run(vec![Err(StreamError::from_message("Boom!"))], sink(&log, Behavior::default(), false)));
}

// OutputStreamSink must: complete materialized value with the error if creation fails
#[test]
fn complete_materialized_value_with_the_error_if_creation_fails() {
  let failing = OutputStreamSinkStage::new(|| Err(StreamError::from_message("Boom!")), false);
  assert_incomplete(&run(vec![Ok(ByteString::from_array(&[1], 0, 1))], failing));
}

// OutputStreamSink must: complete materialized value with the error if write fails
#[test]
fn complete_materialized_value_with_the_error_if_write_fails() {
  let log = Log::default();
  assert_incomplete(&run(
    vec![Ok(ByteString::from_array(&[1], 0, 1))],
    sink(&log, Behavior { write_fails: true, ..Behavior::default() }, false),
  ));
}

// OutputStreamSink must: complete materialized value with the error if close fails
#[test]
fn complete_materialized_value_with_the_error_if_close_fails() {
  let log = Log::default();
  assert_incomplete(&run(
    vec![Ok(ByteString::from_array(&[1], 0, 1))],
    sink(&log, Behavior { close_fails: true, ..Behavior::default() }, false),
  ));
}

// OutputStreamSink must: close underlying stream when completion received
#[test]
fn close_underlying_stream_when_completion_received() {
  let log = Log::default();
  run(Vec::new(), sink(&log, Behavior::default(), false));
  assert_eq!(*log.lock().unwrap(), ["closed"]);
}

struct ThreadRecordingWriter {
  written: Arc<Mutex<Vec<u8>>>,
  thread_names: Arc<Mutex<Vec<String>>>,
}

impl Write for ThreadRecordingWriter {
  fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
    let name = thread::current().name().unwrap_or("<unnamed>").to_owned();
    self.thread_names.lock().expect("thread_names").push(name);
    self.written.lock().expect("written").extend_from_slice(buf);
    Ok(buf.len())
  }

  fn flush(&mut self) -> io::Result<()> {
    Ok(())
  }
}

fn await_io_result(future: &IoResultFuture) {
  let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(5));
  while !future.is_completed() {
    assert!(Instant::now() < deadline, "timed out waiting for OutputStreamSink IoResult");
    thread::sleep(TestTime::dilated(Duration::from_millis(2)));
  }
}

#[test]
fn use_dedicated_blocking_io_dispatcher_by_default() {
  let (system, materializer) = started_system_with_dispatchers("OutputStreamDefaultDisp", &[]);
  let written = Arc::new(Mutex::new(Vec::new()));
  let thread_names = Arc::new(Mutex::new(Vec::new()));
  let written_for_sink = written.clone();
  let names_for_sink = thread_names.clone();
  let sink = StreamConverters::from_output_stream(
    move || Ok(ThreadRecordingWriter { written: written_for_sink.clone(), thread_names: names_for_sink.clone() }),
    false,
  )
  .into_sink();
  assert_eq!(
    sink.attributes().get::<DispatcherAttribute>().map(DispatcherAttribute::dispatcher),
    Some(DispatcherAttribute::IO_DISPATCHER)
  );

  let future = Source::single(ByteString::from_string("abc"))
    .run_with(&sink, &materializer)
    .expect("materialize output stream sink");
  await_io_result(&future);
  assert_eq!(future.value().expect("completed").expect("successful").count(), 3);
  assert_eq!(*written.lock().expect("written"), b"abc");

  let names = thread_names.lock().expect("thread_names");
  assert!(!names.is_empty(), "expected write to record executing thread names");
  assert!(
    names.iter().all(|name| name.starts_with("OutputStreamDefaultDisp-pekko.actor.default-blocking-io-dispatcher-")),
    "expected blocking-io-dispatcher threads, got {names:?}"
  );
  materializer.shutdown();
  system.terminate();
}

#[test]
fn allow_overriding_the_dispatcher_using_attributes() {
  let (system, materializer) = started_system_with_dispatchers("OutputStreamOverrideDisp", &[]);
  let written = Arc::new(Mutex::new(Vec::new()));
  let thread_names = Arc::new(Mutex::new(Vec::new()));
  let written_for_sink = written.clone();
  let names_for_sink = thread_names.clone();
  let sink = StreamConverters::from_output_stream(
    move || Ok(ThreadRecordingWriter { written: written_for_sink.clone(), thread_names: names_for_sink.clone() }),
    false,
  )
  .into_sink()
  .add_attributes(Attributes::dispatcher(DispatcherAttribute::DEFAULT_DISPATCHER));
  assert_eq!(
    sink.attributes().get::<DispatcherAttribute>().map(DispatcherAttribute::dispatcher),
    Some(DispatcherAttribute::DEFAULT_DISPATCHER)
  );

  let future = Source::single(ByteString::from_string("abc"))
    .run_with(&sink, &materializer)
    .expect("materialize overridden output stream sink");
  await_io_result(&future);
  assert_eq!(future.value().expect("completed").expect("successful").count(), 3);
  assert_eq!(*written.lock().expect("written"), b"abc");

  let names = thread_names.lock().expect("thread_names");
  assert!(!names.is_empty(), "expected write to record executing thread names");
  assert!(
    names.iter().all(|name| name.starts_with("OutputStreamOverrideDisp-pekko.actor.default-dispatcher-")),
    "expected default-dispatcher threads after override, got {names:?}"
  );
  materializer.shutdown();
  system.terminate();
}
