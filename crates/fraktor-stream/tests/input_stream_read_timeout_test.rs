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
  sync::mpsc::{self, RecvTimeoutError},
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream::dsl::StreamConverters;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  operators::SinkStage,
  stage::{CreateContext, MaterializationEnv},
};
use fraktor_stream_testkit::testkit::LinearStreamProbe;

use crate::support::TestTime;

fn read_timeout() -> Duration {
  TestTime::dilated(Duration::from_millis(100))
}

#[test]
fn a_read_without_data_times_out_waiting_for_new_data() {
  let sink = StreamConverters::as_input_stream_with(read_timeout());
  let (_probe, mut stream) =
    LinearStreamProbe::<ByteString, ByteString>::manual_to_sink(Vec::new(), &sink, &Attributes::none());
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
  let sink = StreamConverters::as_input_stream_with(Duration::MAX);
  let (mut probe, mut stream) =
    LinearStreamProbe::<ByteString, ByteString>::manual_to_sink(Vec::new(), &sink, &Attributes::none());
  probe.send_next(ByteString::from_array(&[42], 0, 1));
  probe.send_complete();
  assert_eq!(stream.read_byte().unwrap(), Some(42));
  assert_eq!(stream.read_byte().unwrap(), None);
}

#[test]
fn maximum_timeout_waits_for_data() {
  let sink = StreamConverters::as_input_stream_with(Duration::MAX);
  let (mut probe, mut stream) =
    LinearStreamProbe::<ByteString, ByteString>::manual_to_sink(Vec::new(), &sink, &Attributes::none());
  let (send, receive) = mpsc::channel();
  let reader = thread::spawn(move || send.send(stream.read_byte().unwrap()).unwrap());
  assert_eq!(receive.recv_timeout(read_timeout()), Err(RecvTimeoutError::Timeout));
  probe.send_next(ByteString::from_array(&[42], 0, 1));
  assert_eq!(receive.recv_timeout(TestTime::dilated(Duration::from_secs(2))).unwrap(), Some(42));
  reader.join().unwrap();
}
