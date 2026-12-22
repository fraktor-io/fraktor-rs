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

//! Port of `stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala`
//! (#1209).
//!
//! Real-time waits use `support::TestTime::dilated`, which scales them as `TestKitSettings.dilated`
//! does; this crate may not depend on the actor testkit.
//!
//! `Source(...)` and `TestSource` are the manual upstream of `LinearStreamProbe`, driven on the test
//! thread. A read that has to wait for the stream runs on its own thread, as the original's
//! `Future(inputStream.read(...))`. Reads acknowledge chunks through the stage's async callback,
//! which the probe runs when it next looks at upstream. The original's random byte strings are fixed
//! patterns here.

extern crate fraktor_actor;

use std::{
  io::{self, ErrorKind, Read},
  slice,
  sync::mpsc::{self, Receiver, RecvTimeoutError},
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream::dsl::{InputStream, InputStreamSink, StreamConverters};
use fraktor_stream_kernel::kernel::{attributes::Attributes, error::StreamError};
use fraktor_stream_testkit::testkit::LinearStreamProbe;

use crate::support::TestTime;

type Probe = LinearStreamProbe<ByteString, ByteString>;

const TIMEOUT: Duration = Duration::from_millis(300);

fn pattern(seed: u8, size: usize) -> ByteString {
  let bytes: Vec<u8> = (0..size).map(|index| seed.wrapping_add(u8::try_from(index).unwrap())).collect();
  ByteString::from_array(&bytes, 0, size)
}

fn materialize(sink: &InputStreamSink, attributes: &Attributes) -> (Probe, InputStream) {
  Probe::manual_to_sink(Vec::new(), sink, attributes)
}

// `TestSource[ByteString]().toMat(StreamConverters.asInputStream())(Keep.both).run()`
fn test_source() -> (Probe, InputStream) {
  materialize(&StreamConverters::as_input_stream_with(TestTime::dilated(Duration::from_secs(5))), &Attributes::none())
}

// `Source(elements).runWith(StreamConverters.asInputStream())`
fn source(elements: &[ByteString]) -> (Probe, InputStream) {
  let (mut probe, stream) = materialize(&StreamConverters::as_input_stream(), &Attributes::none());
  for element in elements {
    probe.send_next(element.clone());
  }
  probe.send_complete();
  (probe, stream)
}

fn read_n(stream: &mut InputStream, n: usize) -> (usize, ByteString) {
  let mut array = vec![0_u8; n];
  let read = stream.read_range(&mut array, 0, n).unwrap().unwrap();
  (read, ByteString::from_array(&array, 0, read))
}

fn concat(left: &ByteString, right: &ByteString) -> ByteString {
  let mut bytes = left.to_vec();
  bytes.extend(right.to_vec());
  ByteString::from_array(&bytes, 0, bytes.len())
}

// `Future(...)`: runs `read` on its own thread and sends back its result with the stream.
fn in_background<R: Send + 'static>(
  mut stream: InputStream,
  read: impl FnOnce(&mut InputStream) -> R + Send + 'static,
) -> Receiver<(R, InputStream)> {
  let (sender, receiver) = mpsc::channel();
  thread::spawn(move || {
    let result = read(&mut stream);
    sender.send((result, stream)).unwrap();
  });
  receiver
}

fn cause(error: &io::Error) -> String {
  error.get_ref().and_then(|inner| inner.downcast_ref::<StreamError>()).map(ToString::to_string).unwrap()
}

#[test]
fn read_bytes_from_input_stream() {
  let byte_string = pattern(1, 3);
  let (_probe, mut stream) = source(slice::from_ref(&byte_string));
  assert_eq!(read_n(&mut stream, byte_string.len()), (byte_string.len(), byte_string));
  stream.close();
}

#[test]
fn read_bytes_correctly_if_requested_by_input_stream_not_in_chunk_size() {
  let (byte_string, byte_string2) = (pattern(1, 3), pattern(10, 3));
  let (_probe, mut stream) = source(&[byte_string.clone(), byte_string2.clone()]);
  assert_eq!(read_n(&mut stream, 2), (2, byte_string.take(2)));
  assert_eq!(read_n(&mut stream, 2), (2, concat(&byte_string.drop(2), &byte_string2.take(1))));
  assert_eq!(read_n(&mut stream, 2), (2, byte_string2.drop(1)));
  stream.close();
}

#[test]
fn returns_less_than_was_expected_when_the_data_source_has_provided_some_but_not_enough_data() {
  let byte_string = pattern(1, 3);
  let (_probe, mut stream) = source(slice::from_ref(&byte_string));
  let mut array = vec![0_u8; byte_string.len() + 1];
  assert_eq!(stream.read(&mut array).unwrap(), array.len() - 1);
  let mut expected = byte_string.to_vec();
  expected.push(0);
  assert_eq!(array, expected);
  stream.close();
}

#[test]
fn block_read_until_get_requested_number_of_bytes_from_upstream() {
  let byte_string = pattern(1, 3);
  let (mut probe, stream) = test_source();
  let size = byte_string.len();
  let read = in_background(stream, move |stream| stream.read(&mut vec![0_u8; size]).unwrap());

  assert_eq!(read.recv_timeout(TestTime::dilated(TIMEOUT)).err(), Some(RecvTimeoutError::Timeout));
  probe.send_next(byte_string);
  let (read, mut stream) = read.recv_timeout(TestTime::dilated(Duration::from_secs(3))).unwrap();
  assert_eq!(read, size);

  probe.run_async_inputs();
  probe.send_complete();
  assert_eq!(stream.read_byte().unwrap(), None);
  stream.close();
}

#[test]
fn ignore_an_empty_byte_string() {
  let (mut probe, stream) = test_source();
  probe.send_next(ByteString::empty());
  let read = in_background(stream, |stream| stream.read_byte().unwrap());

  assert_eq!(read.recv_timeout(TestTime::dilated(TIMEOUT)).err(), Some(RecvTimeoutError::Timeout));
  probe.send_complete();
  let (read, mut stream) = read.recv_timeout(TestTime::dilated(Duration::from_secs(3))).unwrap();
  assert_eq!(read, None);
  stream.close();
}

#[test]
fn fill_up_buffer_by_default() {
  let (byte_string, byte_string2) = (pattern(1, 3), pattern(10, 3));
  let (_probe, mut stream) = source(&[byte_string.clone(), byte_string2.clone()]);
  assert_eq!(read_n(&mut stream, 3), (3, byte_string));
  assert_eq!(read_n(&mut stream, 3), (3, byte_string2));
  stream.close();
}

#[test]
fn throw_error_when_reactive_stream_is_closed() {
  let (mut probe, mut stream) = test_source();
  probe.send_next(pattern(1, 3));
  stream.close();
  assert!(probe.expect_cancellation().is_none(), "closing the stream cancels upstream without a cause");
  assert_eq!(stream.read_byte().unwrap_err().kind(), ErrorKind::Other);
}

#[test]
fn return_all_data_when_upstream_is_completed() {
  let bytes = pattern(1, 1);
  let (mut probe, mut stream) = test_source();
  probe.send_next(bytes.clone());
  probe.send_complete();
  assert_eq!(read_n(&mut stream, 3), (1, bytes));
}

#[test]
fn work_when_read_chunks_smaller_than_stream_chunks() {
  let bytes = pattern(1, 10);
  let (_probe, mut stream) = source(slice::from_ref(&bytes));
  for start in (0..bytes.len()).step_by(3) {
    let expect = bytes.slice(start, (start + 3).min(bytes.len()));
    assert_eq!(read_n(&mut stream, 3), (expect.len(), expect));
  }
  stream.close();
}

// The original's `read(buf, -1, 2)` and `read(buf, 0, -1)` take negative `Int`s; `begin` and
// `length` are `usize`s here, so those two calls do not compile.
#[test]
fn throw_exception_when_call_read_with_wrong_parameters() {
  let (_probe, mut stream) = source(&[pattern(1, 3)]);
  let mut buf = [0_u8; 3];
  assert_eq!(stream.read_range(&mut buf, 0, 5).unwrap_err().kind(), ErrorKind::InvalidInput);
  assert_eq!(stream.read_range(&mut [], 0, 1).unwrap_err().kind(), ErrorKind::InvalidInput);
  assert_eq!(stream.read_range(&mut buf, 4, 0).unwrap_err().kind(), ErrorKind::InvalidInput);
  stream.close();
}

#[test]
fn successfully_read_several_chunks_at_once() {
  let bytes: Vec<ByteString> = (0..4).map(|seed| pattern(seed * 10, 4)).collect();
  let (_probe, mut stream) = source(&bytes);
  for i in 0..2 {
    assert_eq!(read_n(&mut stream, 8), (8, concat(&bytes[i * 2], &bytes[i * 2 + 1])));
  }
  stream.close();
}

#[test]
fn work_when_read_chunks_bigger_than_stream_chunks() {
  let (bytes1, bytes2) = (pattern(1, 10), pattern(100, 10));
  let (_probe, mut stream) = source(&[bytes1.clone(), bytes2.clone()]);
  assert_eq!(read_n(&mut stream, 15), (15, concat(&bytes1, &bytes2.take(5))));
  assert_eq!(read_n(&mut stream, 15), (5, bytes2.drop(5)));
  stream.close();
}

#[test]
fn return_minus_one_when_read_after_stream_is_completed() {
  let byte_string = pattern(1, 3);
  let (_probe, mut stream) = source(slice::from_ref(&byte_string));
  assert_eq!(read_n(&mut stream, byte_string.len()), (byte_string.len(), byte_string));
  assert_eq!(stream.read_byte().unwrap(), None);
  stream.close();
}

#[test]
fn return_io_exception_when_stream_is_failed() {
  let byte_string = pattern(1, 3);
  let (mut probe, mut stream) = test_source();
  probe.send_next(byte_string.clone());
  assert_eq!(read_n(&mut stream, byte_string.len()), (byte_string.len(), byte_string));

  probe.send_error(StreamError::from_message("Stream failed."));
  let read = in_background(stream, |stream| stream.read_byte());
  let (read, _stream) = read.recv_timeout(TestTime::dilated(TIMEOUT)).unwrap();
  let error = read.unwrap_err();
  assert_eq!(error.kind(), ErrorKind::Other);
  assert_eq!(cause(&error), "Stream failed.");
}

#[test]
fn work_when_more_bytes_pulled_from_input_stream_than_available() {
  let byte_string = pattern(1, 3);
  let (_probe, mut stream) = source(slice::from_ref(&byte_string));
  assert_eq!(read_n(&mut stream, byte_string.len() * 2), (byte_string.len(), byte_string));
  assert_eq!(stream.read_byte().unwrap(), None);
  stream.close();
}

#[test]
fn read_next_byte_as_an_int_from_input_stream() {
  let bytes = ByteString::from_array(&[0, 100, 200, 255], 0, 4);
  let (_probe, mut stream) = source(&[bytes]);
  let read: Vec<Option<u8>> = (0..5).map(|_| stream.read_byte().unwrap()).collect();
  assert_eq!(read, vec![Some(0), Some(100), Some(200), Some(255), None]);
  stream.close();
}

// `inputBuffer(0, 0)` fails when the attribute is built, before anything materializes.
#[test]
fn fail_to_materialize_with_zero_sized_input_buffer() {
  assert!(Attributes::input_buffer(0, 0).is_err(), "a zero sized input buffer is rejected");
}

#[test]
fn throw_from_inputstream_read_if_terminated_abruptly() {
  let (mut probe, mut stream) = materialize(&StreamConverters::as_input_stream(), &Attributes::none());
  probe.shutdown();
  assert_eq!(stream.read_byte().unwrap_err().kind(), ErrorKind::Other);
}

#[test]
fn propagate_error_to_input_stream() {
  let read_timeout = TestTime::dilated(Duration::from_secs(3));
  let (mut probe, mut stream) = materialize(&StreamConverters::as_input_stream_with(read_timeout), &Attributes::none());
  probe.send_error(StreamError::from_message("failure"));
  let mut buffer = [0_u8; 5];
  let thrown = stream.read(&mut buffer).unwrap_err();
  assert_eq!(thrown.kind(), ErrorKind::Other);
  assert_eq!(cause(&thrown), "failure");
}

#[test]
fn a_read_of_length_0_should_not_request_bytes_from_upstream() {
  let byte_string = pattern(1, 3);
  let (mut probe, mut stream) = test_source();
  probe.expect_request();

  assert_eq!(stream.read_range(&mut vec![0_u8; byte_string.len()], 0, 0).unwrap(), Some(0));
  probe.expect_no_upstream_message();

  stream.close();
  assert!(probe.expect_cancellation().is_none(), "closing the stream cancels upstream without a cause");
}
