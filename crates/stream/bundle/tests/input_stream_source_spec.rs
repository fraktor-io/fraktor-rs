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
//! (#1900, #2790).

extern crate fraktor_actor;

use std::{
  error::Error,
  fmt,
  io::{self, Cursor, Read},
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Condvar, Mutex,
  },
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream::dsl::StreamConverters;
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, DispatcherAttribute},
  error::{AbruptStageTerminationError, StreamError},
  io::{IllegalArgumentError, InputStreamSourceStage, IoOperationIncompleteError, IoResultFuture},
  operators::sink::ForeachSink,
};
use fraktor_stream_port::{BlockingByteSourcePort, IoErrorKind, PortIoError};
use fraktor_stream_testkit::testkit::{LinearStreamProbe, SubscriberEvent, TestSink};

use crate::support::{started_system_with_dispatchers, TestTime};

fn run_to_ignore(source: InputStreamSourceStage) -> IoResultFuture {
  let sink = ForeachSink::new(|_: ByteString| {});
  let (mut probe, future, _sink_completion) = LinearStreamProbe::<ByteString, ByteString>::from_source_stage_to_sink(
    &source,
    Vec::new(),
    &sink,
    &Attributes::none(),
  );
  probe.run_until_idle();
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
    move || {
      Ok(Box::new(ScriptedStream { read_fails, close_fails, closed: closed.clone() }) as Box<dyn BlockingByteSourcePort>)
    },
    8192,
  )
  .expect("a positive chunk size")
}

fn cause_message(future: &IoResultFuture) -> String {
  let error = future.value().expect("completed").expect_err("failed");
  error.downcast_ref::<IoOperationIncompleteError>().expect("IOOperationIncompleteException").cause().to_string()
}

// InputStream Source must: read bytes from InputStream
#[test]
fn read_bytes_from_input_stream() {
  let source = StreamConverters::from_input_stream(|| Ok(Cursor::new(b"abc".to_vec())));
  let (mut probe, _future) =
    LinearStreamProbe::<ByteString, ByteString>::from_source_stage(&source, Vec::new(), &Attributes::none());
  let elements = probe.run_to_seq().unwrap();
  assert_eq!(elements.first(), Some(&ByteString::from_string("abc")));
}

// InputStream Source must: record number of bytes read
#[test]
fn record_number_of_bytes_read() {
  let future = run_to_ignore(StreamConverters::from_input_stream(|| Ok(Cursor::new(vec![1, 2, 3]))));
  let result = future.value().expect("completed").expect("successful");
  assert_eq!(result.count(), 3);
  assert!(result.was_successful());
}

// InputStream Source must: return fail if close fails
#[test]
fn return_fail_if_close_fails() {
  let future = run_to_ignore(scripted(false, true, Arc::new(AtomicBool::new(false))));
  assert_eq!(cause_message(&future), "oh dear");
}

// InputStream Source must: return failure if creation fails
#[test]
fn return_failure_if_creation_fails() {
  let source = InputStreamSourceStage::new(|| Err(StreamError::from_error(OhDear("oh dear indeed"))), 8192)
    .expect("a positive chunk size");
  let future = run_to_ignore(source);
  assert_eq!(cause_message(&future), "oh dear indeed");
}

#[test]
fn refuse_a_chunk_size_of_zero() {
  let error = StreamConverters::from_input_stream_with(|| Ok(Cursor::new(vec![1, 2, 3])), 0)
    .err()
    .expect("a chunk size of zero is refused");
  assert_eq!(
    error.downcast_ref::<IllegalArgumentError>(),
    Some(&IllegalArgumentError::requirement_failed("chunkSize must be > 0 (was 0)"))
  );
}

// InputStream Source must: handle failure on read
#[test]
fn handle_failure_on_read() {
  let future = run_to_ignore(scripted(true, false, Arc::new(AtomicBool::new(false))));
  assert_eq!(cause_message(&future), "oh dear indeed");
}

// InputStream Source must: include number of bytes when downstream doesn't read all of it
#[test]
fn include_number_of_bytes_when_downstream_does_not_read_all_of_it() {
  let source =
    StreamConverters::from_input_stream_with(|| Ok(Cursor::new(vec![1_u8; 100])), 1).expect("a positive chunk size");
  let (mut probe, future) =
    LinearStreamProbe::<ByteString, ByteString>::from_source_stage(&source, Vec::new(), &Attributes::none());
  probe.request_next(ByteString::from_array(&[1], 0, 1)).cancel(None);
  let result = future.value().expect("completed").expect("successful");
  assert!(result.was_successful());
  assert!(result.count() >= 1);
}

// InputStream Source must: handle actor materializer shutdown
#[test]
fn handle_actor_materializer_shutdown() {
  let source = StreamConverters::from_input_stream(|| Ok(Cursor::new(vec![1, 2, 3])));
  let (mut probe, future) =
    LinearStreamProbe::<ByteString, ByteString>::from_source_stage(&source, Vec::new(), &Attributes::none());
  probe.shutdown();
  let error = future.value().expect("completed").expect_err("failed");
  assert!(error.downcast_ref::<AbruptStageTerminationError>().is_some());
}

// InputStream Source must: close the input stream on actor materializer shutdown
#[test]
fn close_the_input_stream_on_actor_materializer_shutdown() {
  let closed = Arc::new(AtomicBool::new(false));
  let source = scripted(false, false, closed.clone());
  let (mut probe, future) =
    LinearStreamProbe::<ByteString, ByteString>::from_source_stage(&source, Vec::new(), &Attributes::none());
  probe.shutdown();
  let error = future.value().expect("completed").expect_err("failed");
  assert!(error.downcast_ref::<AbruptStageTerminationError>().is_some());
  assert!(closed.load(Ordering::SeqCst));
}

struct LatchedReader {
  emitted: bool,
  latch: Arc<(Mutex<bool>, Condvar)>,
  thread_names: Arc<Mutex<Vec<String>>>,
}

impl Read for LatchedReader {
  fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
    let name = thread::current().name().unwrap_or("<unnamed>").to_owned();
    self.thread_names.lock().expect("thread_names").push(name);
    if !self.emitted {
      self.emitted = true;
      buf[0] = b'M';
      Ok(1)
    } else {
      let (lock, cv) = &*self.latch;
      let mut released = lock.lock().expect("latch");
      while !*released {
        released = cv.wait(released).expect("latch wait");
      }
      Ok(0)
    }
  }
}

// InputStream Source must: emit as soon as read
#[test]
fn emit_as_soon_as_read() {
  let (system, materializer) = started_system_with_dispatchers("InputStreamSourceSpec", &[]);
  let latch = Arc::new((Mutex::new(false), Condvar::new()));
  let latch_for_reader = latch.clone();
  let thread_names = Arc::new(Mutex::new(Vec::new()));
  let names_for_reader = thread_names.clone();

  let source = StreamConverters::from_input_stream_with(
    move || {
      Ok(LatchedReader { emitted: false, latch: latch_for_reader.clone(), thread_names: names_for_reader.clone() })
    },
    1,
  )
  .expect("a positive chunk size")
  .into_source();
  assert_eq!(
    source.attributes().get::<DispatcherAttribute>().map(DispatcherAttribute::dispatcher),
    Some(DispatcherAttribute::IO_DISPATCHER)
  );

  let probe = source.run_with(&TestSink::probe(), &materializer).expect("materialize input stream source");
  probe.request(4);
  let timeout = TestTime::dilated(Duration::from_secs(5));
  probe.expect_next_with_timeout_pf(timeout, |bs| (bs == &ByteString::from_string("M")).then_some(()));

  {
    let (lock, cv) = &*latch;
    *lock.lock().expect("latch") = true;
    cv.notify_all();
  }
  assert!(matches!(probe.expect_event_within(timeout), SubscriberEvent::OnComplete));

  let names = thread_names.lock().expect("thread_names");
  assert!(!names.is_empty(), "expected read to record executing thread names");
  assert!(
    names.iter().all(|name| name.starts_with("InputStreamSourceSpec-pekko.actor.default-blocking-io-dispatcher-")),
    "expected blocking-io-dispatcher threads, got {names:?}"
  );
  materializer.shutdown();
  system.terminate();
}

#[test]
fn allow_overriding_the_dispatcher_using_attributes() {
  let (system, materializer) = started_system_with_dispatchers("InputStreamOverrideDisp", &[]);
  let thread_names = Arc::new(Mutex::new(Vec::new()));
  let names_for_reader = thread_names.clone();
  let latch = Arc::new((Mutex::new(true), Condvar::new()));

  let source = StreamConverters::from_input_stream_with(
    move || Ok(LatchedReader { emitted: false, latch: latch.clone(), thread_names: names_for_reader.clone() }),
    1,
  )
  .expect("a positive chunk size")
  .into_source()
  .add_attributes(Attributes::dispatcher(DispatcherAttribute::DEFAULT_DISPATCHER));
  assert_eq!(
    source.attributes().get::<DispatcherAttribute>().map(DispatcherAttribute::dispatcher),
    Some(DispatcherAttribute::DEFAULT_DISPATCHER)
  );

  let probe = source.run_with(&TestSink::probe(), &materializer).expect("materialize overridden input stream source");
  probe.request(2);
  let timeout = TestTime::dilated(Duration::from_secs(5));
  probe.expect_next_with_timeout_pf(timeout, |bs| (bs == &ByteString::from_string("M")).then_some(()));
  assert!(matches!(probe.expect_event_within(timeout), SubscriberEvent::OnComplete));

  let names = thread_names.lock().expect("thread_names");
  assert!(!names.is_empty(), "expected read to record executing thread names");
  assert!(
    names.iter().all(|name| name.starts_with("InputStreamOverrideDisp-pekko.actor.default-dispatcher-")),
    "expected default-dispatcher threads after override, got {names:?}"
  );
  materializer.shutdown();
  system.terminate();
}
