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

//! Port of `stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala`
//! (`#2790`).
//!
//! Real-time waits use `support::TestTime::dilated`, matching `TestKitSettings.dilated`.

extern crate fraktor_actor;

use std::{
  io::{self, ErrorKind, Write},
  sync::{
    mpsc::{self, Receiver, RecvTimeoutError},
    Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream::dsl::{OutputStream, OutputStreamSource, StreamConverters};
use fraktor_stream_kernel::kernel::{attributes::Attributes, operators::sink::ForeachSink};
use fraktor_stream_testkit::testkit::LinearStreamProbe;

use crate::support::TestTime;

type Probe = LinearStreamProbe<ByteString, ByteString>;

const SHORT_TIMEOUT: Duration = Duration::from_millis(200);
const WAIT_TIMEOUT: Duration = Duration::from_secs(3);

fn bytes_array() -> [u8; 3] {
  [11, 42, 99]
}

fn byte_string() -> ByteString {
  let bytes = bytes_array();
  ByteString::from_array(&bytes, 0, bytes.len())
}

fn materialize(source: &OutputStreamSource, attributes: &Attributes) -> (Probe, OutputStream) {
  Probe::from_source_stage(source, Vec::new(), attributes)
}

fn in_background<R: Send + 'static>(
  mut stream: OutputStream,
  op: impl FnOnce(&mut OutputStream) -> R + Send + 'static,
) -> Receiver<(R, OutputStream)> {
  let (sender, receiver) = mpsc::channel();
  thread::spawn(move || {
    let result = op(&mut stream);
    sender.send((result, stream)).unwrap();
  });
  receiver
}

fn pump_until<R>(probe: &mut Probe, receiver: &Receiver<R>, timeout: Duration) -> R {
  let deadline = Instant::now() + TestTime::dilated(timeout);
  let step = TestTime::dilated(Duration::from_millis(5));
  loop {
    probe.run_async_inputs();
    match receiver.recv_timeout(step) {
      | Ok(value) => return value,
      | Err(RecvTimeoutError::Timeout) => {
        assert!(Instant::now() < deadline, "timed out waiting for background writer");
      },
      | Err(RecvTimeoutError::Disconnected) => panic!("background writer thread disconnected"),
    }
  }
}

fn drive_write(probe: &mut Probe, stream: OutputStream, data: &'static [u8]) -> (io::Result<usize>, OutputStream) {
  let rx = in_background(stream, move |out| out.write(data));
  pump_until(probe, &rx, WAIT_TIMEOUT)
}

fn drive_close(probe: &mut Probe, stream: OutputStream) -> (io::Result<()>, OutputStream) {
  let rx = in_background(stream, OutputStream::close);
  pump_until(probe, &rx, WAIT_TIMEOUT)
}

#[test]
fn read_bytes_from_output_stream() {
  let (mut probe, stream) = materialize(
    &StreamConverters::as_output_stream_with(TestTime::dilated(Duration::from_secs(5))),
    &Attributes::none(),
  );

  let (written, stream) = drive_write(&mut probe, stream, &[11, 42, 99]);
  assert_eq!(written.unwrap(), 3);

  probe.request(1);
  probe.expect_next(byte_string());

  let (closed, _stream) = drive_close(&mut probe, stream);
  closed.unwrap();
  probe.expect_complete();
}

// https://github.com/akka/akka/issues/25983
#[test]
fn not_truncate_the_stream_on_close() {
  for _ in 0..10 {
    let source = StreamConverters::as_output_stream_with(TestTime::dilated(Duration::from_secs(5)));
    let collected: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));
    let sink_buf = collected.clone();
    let sink = ForeachSink::new(move |elem: ByteString| {
      sink_buf.lock().unwrap().extend(elem.to_vec());
    });
    let (mut probe, stream, completion) =
      Probe::from_source_stage_to_sink(&source, Vec::new(), &sink, &Attributes::none());

    let rx = in_background(stream, |out| {
      out.write_all(&bytes_array())?;
      out.close()
    });
    let (res, _stream) = pump_until(&mut probe, &rx, WAIT_TIMEOUT);
    res.unwrap();
    probe.run_until_idle();
    completion.value().expect("sink completed").unwrap();
    assert_eq!(*collected.lock().unwrap(), bytes_array().to_vec());
  }
}

#[test]
fn not_block_flushes_when_buffer_is_empty() {
  let (mut probe, stream) = materialize(
    &StreamConverters::as_output_stream_with(TestTime::dilated(Duration::from_secs(5))),
    &Attributes::none(),
  );

  let (written, stream) = drive_write(&mut probe, stream, &[11, 42, 99]);
  assert_eq!(written.unwrap(), 3);

  let rx = in_background(stream, |out| out.flush());
  probe.request(1);
  let (flushed, mut stream) = pump_until(&mut probe, &rx, WAIT_TIMEOUT);
  flushed.unwrap();
  probe.expect_next(byte_string());

  stream.flush().unwrap();

  let (closed, _stream) = drive_close(&mut probe, stream);
  closed.unwrap();
  probe.expect_complete();
}

#[test]
fn block_writes_when_buffer_is_full() {
  let attrs = Attributes::input_buffer(16, 16).unwrap();
  let (mut probe, mut stream) =
    materialize(&StreamConverters::as_output_stream_with(TestTime::dilated(Duration::from_secs(5))), &attrs);

  for _ in 0..16 {
    let (written, next_stream) = drive_write(&mut probe, stream, &[11, 42, 99]);
    assert_eq!(written.unwrap(), 3);
    stream = next_stream;
  }

  // 17th write must block because all 16 permits are held by buffered elements.
  let blocked = in_background(stream, |out| out.write(&[11, 42, 99]));
  assert_eq!(blocked.recv_timeout(TestTime::dilated(SHORT_TIMEOUT)).err(), Some(RecvTimeoutError::Timeout));
  probe.expect_no_message();

  // Requesting 17 elements drains the buffer, frees permits, unblocks the 17th write, and delivers
  // all 17.
  probe.request(17);
  let (written, stream) = pump_until(&mut probe, &blocked, WAIT_TIMEOUT);
  assert_eq!(written.unwrap(), 3);
  probe.expect_next_n(vec![byte_string(); 17]);

  let (closed, _stream) = drive_close(&mut probe, stream);
  closed.unwrap();
  probe.expect_complete();
}

#[test]
fn throw_error_when_write_after_stream_is_closed() {
  let (mut probe, stream) = materialize(
    &StreamConverters::as_output_stream_with(TestTime::dilated(Duration::from_secs(5))),
    &Attributes::none(),
  );

  let (closed, mut stream) = drive_close(&mut probe, stream);
  closed.unwrap();
  probe.expect_complete();

  let err = stream.write(&bytes_array()).unwrap_err();
  assert_eq!(err.kind(), ErrorKind::Other);
}

#[test]
fn throw_io_error_when_writing_after_subscriber_cancels() {
  let (mut probe, stream) = materialize(
    &StreamConverters::as_output_stream_with(TestTime::dilated(Duration::from_secs(5))),
    &Attributes::none(),
  );

  let (written, mut stream) = drive_write(&mut probe, stream, &[11, 42, 99]);
  assert_eq!(written.unwrap(), 3);

  probe.request(1);
  probe.expect_next(byte_string());
  probe.cancel(None);

  let err = stream.write(&bytes_array()).unwrap_err();
  assert_eq!(err.kind(), ErrorKind::Other);
}

// `inputBuffer(0, 0)` fails when the attribute is constructed, before materialization.
#[test]
fn fail_to_materialize_with_zero_sized_input_buffer() {
  assert!(Attributes::input_buffer(0, 0).is_err(), "a zero sized input buffer is rejected");
}

#[test]
fn not_leave_blocked_threads_on_downstream_cancel() {
  let attrs = Attributes::input_buffer(1, 1).unwrap();
  let (mut probe, stream) =
    materialize(&StreamConverters::as_output_stream_with(TestTime::dilated(Duration::from_secs(5))), &attrs);

  // Fill the single buffer permit, then start a blocked write.
  let (written, stream) = drive_write(&mut probe, stream, &[11, 42, 99]);
  assert_eq!(written.unwrap(), 3);
  let blocked = in_background(stream, |out| out.write(&[11, 42, 99]));
  assert_eq!(blocked.recv_timeout(TestTime::dilated(SHORT_TIMEOUT)).err(), Some(RecvTimeoutError::Timeout));

  // Downstream cancels: the blocked writer must wake promptly with an error instead of waiting for
  // writeTimeout.
  probe.cancel(None);
  let (res, _stream) = blocked.recv_timeout(TestTime::dilated(WAIT_TIMEOUT)).unwrap();
  assert!(res.is_err(), "cancelled stage must wake blocked writer with io::Error");
}

#[test]
fn not_leave_blocked_threads_when_materializer_shutdown() {
  let attrs = Attributes::input_buffer(1, 1).unwrap();
  let (mut probe, stream) =
    materialize(&StreamConverters::as_output_stream_with(TestTime::dilated(Duration::from_secs(5))), &attrs);

  let (written, stream) = drive_write(&mut probe, stream, &[11, 42, 99]);
  assert_eq!(written.unwrap(), 3);
  let blocked = in_background(stream, |out| out.write(&[11, 42, 99]));
  assert_eq!(blocked.recv_timeout(TestTime::dilated(SHORT_TIMEOUT)).err(), Some(RecvTimeoutError::Timeout));

  probe.shutdown();
  let (res, _stream) = blocked.recv_timeout(TestTime::dilated(WAIT_TIMEOUT)).unwrap();
  assert!(res.is_err(), "abrupt shutdown must wake blocked writer with io::Error");
}

#[test]
fn correctly_complete_the_stage_after_close() {
  let buf_size = 4_u32;
  let attrs = Attributes::input_buffer(buf_size, buf_size).unwrap();
  let (mut probe, mut stream) =
    materialize(&StreamConverters::as_output_stream_with(TestTime::dilated(Duration::from_secs(5))), &attrs);

  for byte in 1_u8..4_u8 {
    let rx = in_background(stream, move |out| out.write_byte(byte));
    let (res, next_stream) = pump_until(&mut probe, &rx, WAIT_TIMEOUT);
    res.unwrap();
    stream = next_stream;
  }

  let (closed, _stream) = drive_close(&mut probe, stream);
  closed.unwrap();

  probe.request(u64::from(buf_size - 1));
  probe.expect_next_n([
    ByteString::from_array(&[1], 0, 1),
    ByteString::from_array(&[2], 0, 1),
    ByteString::from_array(&[3], 0, 1),
  ]);
  probe.expect_complete();
}

#[test]
fn write_range_emits_the_part_of_the_range_that_is_in_the_array() {
  let (mut probe, mut stream) = materialize(
    &StreamConverters::as_output_stream_with(TestTime::dilated(Duration::from_secs(5))),
    &Attributes::none(),
  );

  stream.write_range(&[], 0, 1).unwrap();
  assert_eq!(stream.write(&[]).unwrap(), 0);
  probe.expect_no_message();

  let rx = in_background(stream, |out| {
    out.write_range(&[10, 20, 30, 40], 1, 2)?;
    out.write_range(&[1, 2, 3], 1, 0)?;
    out.write_range(&[1, 2, 3], 2, 2)
  });
  let (res, stream) = pump_until(&mut probe, &rx, WAIT_TIMEOUT);
  res.unwrap();
  probe.request(3);
  probe.expect_next_n([
    ByteString::from_array(&[20, 30], 0, 2),
    ByteString::empty(),
    ByteString::from_array(&[3], 0, 1),
  ]);

  let (closed, _stream) = drive_close(&mut probe, stream);
  closed.unwrap();
  probe.expect_complete();
}

#[test]
fn blocked_write_times_out_when_write_timeout_expires() {
  let attrs = Attributes::input_buffer(1, 1).unwrap();
  let (mut probe, stream) =
    materialize(&StreamConverters::as_output_stream_with(TestTime::dilated(Duration::from_millis(80))), &attrs);

  let (written, mut stream) = drive_write(&mut probe, stream, &[1, 2, 3]);
  assert_eq!(written.unwrap(), 3);

  let err = stream.write(&[4, 5, 6]).unwrap_err();
  assert_eq!(err.kind(), ErrorKind::TimedOut);
}
