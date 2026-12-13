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

//! Port of `stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSourceSpec.scala`
//! (#1900).
//!
//! `emit as soon as read` (`InputStreamSourceSpec.scala:144`) blocks the read until the test thread
//! releases a latch after it observed the first element, so the stage must run on its own
//! (blocking-io) thread (#256, `GAP-SSC-002`); it is not ported.

extern crate fraktor_actor;

use std::{
  error::Error,
  fmt,
  io::Cursor,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
  },
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream::dsl::StreamConverters;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::{AbruptTerminationError, StreamError},
  io::{InputStreamSourceStage, IoOperationIncompleteError, IoResultFuture},
  operators::ForeachSink,
};
use fraktor_stream_port::{BlockingByteSourcePort, IoErrorKind, PortIoError};
use fraktor_stream_testkit::testkit::LinearStreamProbe;

fn run_to_ignore(source: InputStreamSourceStage) -> IoResultFuture {
  let future = source.io_result();
  LinearStreamProbe::<ByteString, ByteString>::from_source_stage_to_sink(
    Box::new(source),
    Vec::new(),
    Box::new(ForeachSink::new(|_: ByteString| {}, |_| {})),
    &Attributes::none(),
  )
  .run_until_idle();
  future
}

#[derive(Debug)]
struct OhDear(&'static str);

impl fmt::Display for OhDear {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for OhDear {}

struct ScriptedStream {
  read_fails: bool,
  close_fails: bool,
  closed: Arc<AtomicBool>,
}

impl BlockingByteSourcePort for ScriptedStream {
  fn read(&mut self, _buffer: &mut [u8]) -> Result<usize, PortIoError> {
    if self.read_fails {
      Err(PortIoError::new(IoErrorKind::Other, "oh dear indeed"))
    } else {
      Ok(0)
    }
  }

  fn close(&mut self) -> Result<(), PortIoError> {
    self.closed.store(true, Ordering::SeqCst);
    if self.close_fails {
      Err(PortIoError::new(IoErrorKind::Other, "oh dear"))
    } else {
      Ok(())
    }
  }
}

fn scripted(read_fails: bool, close_fails: bool, closed: Arc<AtomicBool>) -> InputStreamSourceStage {
  InputStreamSourceStage::new(
    move || Ok(Box::new(ScriptedStream { read_fails, close_fails, closed }) as Box<dyn BlockingByteSourcePort>),
    8192,
  )
}

fn cause_message(future: &IoResultFuture) -> String {
  let error = future.value().expect("completed").expect_err("failed");
  error.downcast_ref::<IoOperationIncompleteError>().expect("IOOperationIncompleteException").cause().to_string()
}

#[test]
fn read_bytes_from_input_stream() {
  let elements = LinearStreamProbe::<ByteString, ByteString>::from_source_stage(
    Box::new(StreamConverters::from_input_stream(|| Ok(Cursor::new(b"abc".to_vec())))),
    Vec::new(),
    &Attributes::none(),
  )
  .run_to_seq()
  .unwrap();
  assert_eq!(elements.first(), Some(&ByteString::from_string("abc")));
}

#[test]
fn record_number_of_bytes_read() {
  let future = run_to_ignore(StreamConverters::from_input_stream(|| Ok(Cursor::new(vec![1, 2, 3]))));
  let result = future.value().expect("completed").expect("successful");
  assert_eq!(result.count(), 3);
  assert!(result.was_successful());
}

#[test]
fn return_fail_if_close_fails() {
  let future = run_to_ignore(scripted(false, true, Arc::new(AtomicBool::new(false))));
  assert_eq!(cause_message(&future), "oh dear");
}

#[test]
fn return_failure_if_creation_fails() {
  let source = InputStreamSourceStage::new(|| Err(StreamError::from_error(OhDear("oh dear indeed"))), 8192);
  let future = run_to_ignore(source);
  assert_eq!(cause_message(&future), "oh dear indeed");
}

#[test]
fn handle_failure_on_read() {
  let future = run_to_ignore(scripted(true, false, Arc::new(AtomicBool::new(false))));
  assert_eq!(cause_message(&future), "oh dear indeed");
}

#[test]
fn include_number_of_bytes_when_downstream_does_not_read_all_of_it() {
  let source = StreamConverters::from_input_stream_with(|| Ok(Cursor::new(vec![1_u8; 100])), 1);
  let future = source.io_result();
  let mut probe =
    LinearStreamProbe::<ByteString, ByteString>::from_source_stage(Box::new(source), Vec::new(), &Attributes::none());
  probe.request_next(ByteString::from_array(&[1], 0, 1)).cancel(None);
  let result = future.value().expect("completed").expect("successful");
  assert!(result.was_successful());
  assert!(result.count() >= 1);
}

#[test]
fn handle_actor_materializer_shutdown() {
  let source = StreamConverters::from_input_stream(|| Ok(Cursor::new(vec![1, 2, 3])));
  let future = source.io_result();
  let mut probe =
    LinearStreamProbe::<ByteString, ByteString>::from_source_stage(Box::new(source), Vec::new(), &Attributes::none());
  probe.shutdown();
  let error = future.value().expect("completed").expect_err("failed");
  assert!(error.downcast_ref::<AbruptTerminationError>().is_some());
}

#[test]
fn close_the_input_stream_on_actor_materializer_shutdown() {
  let closed = Arc::new(AtomicBool::new(false));
  let source = scripted(false, false, closed.clone());
  let future = source.io_result();
  let mut probe =
    LinearStreamProbe::<ByteString, ByteString>::from_source_stage(Box::new(source), Vec::new(), &Attributes::none());
  probe.shutdown();
  let error = future.value().expect("completed").expect_err("failed");
  assert!(error.downcast_ref::<AbruptTerminationError>().is_some());
  assert!(closed.load(Ordering::SeqCst));
}
