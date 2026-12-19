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

//! The read timeouts of `StreamConverters.asInputStream` (`InputStreamSinkStage.scala:171-175`,
//! `:229-235`): a read gives up with the message of the wait it timed out in.

use std::{
  io::{ErrorKind, Read},
  sync::mpsc::{self, RecvTimeoutError},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream::dsl::{InputStream, StreamConverters};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  operators::SinkStage,
  stage::{CreateContext, MaterializationEnv},
};
use fraktor_stream_testkit::testkit::LinearStreamProbe;

use crate::support::TestTime;

fn read_timeout() -> Duration {
  TestTime::dilated(Duration::from_millis(100))
}

fn materialize(timeout: Duration) -> (LinearStreamProbe<ByteString, ByteString>, InputStream) {
  LinearStreamProbe::manual_to_sink(Vec::new(), &StreamConverters::as_input_stream_with(timeout), &Attributes::none())
}

fn failed(timeout: Duration, data: &[u8]) -> (InputStream, StreamError) {
  let (mut probe, stream) = materialize(timeout);
  if !data.is_empty() {
    probe.send_next(ByteString::from_array(data, 0, data.len()));
  }
  let failure = StreamError::from_message("original");
  probe.send_error(failure.clone());
  (stream, failure)
}

#[test]
fn a_read_without_data_times_out_waiting_for_new_data() {
  let (_probe, mut stream) = materialize(read_timeout());
  let error = stream.read_byte().unwrap_err();
  assert_eq!(error.to_string(), "Timeout on waiting for new data");
}

#[test]
fn a_read_before_the_stage_starts_times_out_waiting_for_initialized() {
  let timeout = read_timeout();
  let attributes = Attributes::none();
  let env = MaterializationEnv::empty();
  let (logic, mut stream) = StreamConverters::as_input_stream_with(timeout)
    .create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env))
    .unwrap();
  let error = stream.read_byte().unwrap_err();
  assert_eq!(error.to_string(), format!("Timeout after {timeout:?} waiting for Initialized message from stage"));
  drop(logic);
}

#[test]
fn maximum_timeout_reads_data_then_eof() {
  let (mut probe, mut stream) = materialize(Duration::MAX);
  probe.send_next(ByteString::from_array(&[42], 0, 1));
  probe.send_complete();
  assert_eq!(stream.read_byte().unwrap(), Some(42));
  assert_eq!(stream.read_byte().unwrap(), None);
}

#[test]
fn maximum_timeout_waits_for_data() {
  let (mut probe, mut stream) = materialize(Duration::MAX);
  let (send, receive) = mpsc::channel();
  let reader = thread::spawn(move || send.send(stream.read_byte().unwrap()).unwrap());
  assert_eq!(receive.recv_timeout(read_timeout()), Err(RecvTimeoutError::Timeout));
  probe.send_next(ByteString::from_array(&[42], 0, 1));
  assert_eq!(receive.recv_timeout(TestTime::dilated(Duration::from_secs(2))).unwrap(), Some(42));
  reader.join().unwrap();
}

#[test]
fn a_failure_after_copying_data_leaves_the_next_read_waiting_for_data() {
  let (mut stream, _) = failed(read_timeout(), &[42]);
  let mut bytes = [42, 0];
  assert_eq!(stream.read_range(&mut bytes, 0, 2).unwrap_err().to_string(), "original");
  assert_eq!(bytes, [42, 0]);
  assert_eq!(stream.read_byte().unwrap_err().to_string(), "Timeout on waiting for new data");
}

#[test]
fn a_failure_before_copying_data_leaves_the_next_read_at_eof() {
  let (mut stream, _) = failed(read_timeout(), &[]);
  assert_eq!(stream.read_byte().unwrap_err().to_string(), "original");
  assert_eq!(stream.read_byte().unwrap(), None);
}

#[test]
fn partial_read_defers_the_original_error_once() {
  let (mut stream, failure) = failed(read_timeout(), &[42]);
  let mut bytes = [42, 7];
  assert_eq!(stream.read(&mut bytes).unwrap(), 1);
  assert_eq!(bytes, [42, 7]);
  assert_eq!(stream.read_range(&mut bytes, 0, 0).unwrap(), Some(0));
  assert_eq!(stream.read_range(&mut bytes, 2, 1).unwrap_err().kind(), ErrorKind::InvalidInput);
  let error = stream.read_byte().unwrap_err();
  assert!(failure.same_instance(error.get_ref().unwrap().downcast_ref::<StreamError>().unwrap()));
  for _ in 0..2 {
    let start = Instant::now();
    assert_eq!(stream.read(&mut bytes).unwrap_err().to_string(), "Timeout on waiting for new data");
    assert!(start.elapsed() >= read_timeout());
  }
  stream.close();
  assert_eq!(stream.read_range(&mut bytes, 0, 0).unwrap(), Some(0));
  assert_eq!(stream.read_byte().unwrap_err().to_string(), "Reactive stream is terminated, no reads are possible");
}

#[test]
fn close_discards_a_deferred_error() {
  let (mut stream, _) = failed(Duration::MAX, &[1]);
  assert_eq!(stream.read(&mut [0; 2]).unwrap(), 1);
  stream.close();
  assert_eq!(stream.read_byte().unwrap_err().to_string(), "Reactive stream is terminated, no reads are possible");
}

#[test]
fn exact_read_leaves_the_failure_at_the_head() {
  let (mut stream, _) = failed(Duration::MAX, &[42]);
  assert_eq!(stream.read(&mut [0]).unwrap(), 1);
  assert_eq!(stream.read(&mut [0]).unwrap_err().to_string(), "original");
  assert_eq!(stream.read_byte().unwrap(), None);
}

#[test]
fn partial_read_with_zero_timeout_reports_error_before_expiry() {
  let (mut stream, _) = failed(Duration::ZERO, &[10, 20]);
  let mut bytes = [0; 3];
  assert_eq!(stream.read(&mut bytes).unwrap(), 2);
  assert_eq!(bytes, [10, 20, 0]);
  assert_eq!(stream.read(&mut bytes).unwrap_err().to_string(), "original");
  assert_eq!(stream.read(&mut bytes).unwrap_err().to_string(), "Timeout on waiting for new data");
}
