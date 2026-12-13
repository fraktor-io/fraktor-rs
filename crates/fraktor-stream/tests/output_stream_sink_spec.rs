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

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  io::{IoOperationIncompleteError, IoResultFuture, OutputStreamSinkStage},
};
use fraktor_stream_port::{BlockingByteSinkPort, IoErrorKind, PortIoError};
use fraktor_stream_testkit::testkit::LinearStreamProbe;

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

#[test]
fn write_bytes_to_void_output_stream() {
  let log = Log::default();
  let future = run(data(&["a", "c", "c"]), sink(&log, Behavior::default(), false));
  assert_eq!(log.lock().unwrap()[..3], ["a", "c", "c"]);
  let result = future.value().expect("completed").expect("successful");
  assert_eq!(result.count(), 3);
  assert!(result.was_successful());
}

#[test]
fn auto_flush_when_enabled() {
  let log = Log::default();
  run(data(&["a", "c"]), sink(&log, Behavior { log_flush: true, ..Behavior::default() }, true));
  assert_eq!(log.lock().unwrap()[..4], ["a", "flush", "c", "flush"]);
}

#[test]
fn close_underlying_stream_when_error_received() {
  let log = Log::default();
  run(vec![Err(StreamError::from_message("Boom!"))], sink(&log, Behavior::default(), false));
  assert_eq!(*log.lock().unwrap(), ["closed"]);
}

#[test]
fn complete_materialized_value_with_the_error_for_upstream() {
  let log = Log::default();
  assert_incomplete(&run(vec![Err(StreamError::from_message("Boom!"))], sink(&log, Behavior::default(), false)));
}

#[test]
fn complete_materialized_value_with_the_error_if_creation_fails() {
  let failing = OutputStreamSinkStage::new(|| Err(StreamError::from_message("Boom!")), false);
  assert_incomplete(&run(vec![Ok(ByteString::from_array(&[1], 0, 1))], failing));
}

#[test]
fn complete_materialized_value_with_the_error_if_write_fails() {
  let log = Log::default();
  assert_incomplete(&run(
    vec![Ok(ByteString::from_array(&[1], 0, 1))],
    sink(&log, Behavior { write_fails: true, ..Behavior::default() }, false),
  ));
}

#[test]
fn complete_materialized_value_with_the_error_if_close_fails() {
  let log = Log::default();
  assert_incomplete(&run(
    vec![Ok(ByteString::from_array(&[1], 0, 1))],
    sink(&log, Behavior { close_fails: true, ..Behavior::default() }, false),
  ));
}

#[test]
fn close_underlying_stream_when_completion_received() {
  let log = Log::default();
  run(Vec::new(), sink(&log, Behavior::default(), false));
  assert_eq!(*log.lock().unwrap(), ["closed"]);
}
