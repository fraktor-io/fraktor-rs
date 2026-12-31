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
//! (#2790).
//!
//! Every stream runs on the actors of a real system, and the test thread writes, as in the original.
//! `asOutputStream()` waits 5 seconds and `asOutputStream(timeout)` 3 seconds for a write; both are
//! dilated here, as the waits of the test are, so that a write does not give up before the test does.
//! `TestSubscriber` dilates its own waits. The original's random bytes are fixed ones here.

extern crate fraktor_actor;

use std::{
  io::{self, ErrorKind, Write},
  sync::{
    mpsc::{self, Receiver, RecvTimeoutError},
    Arc,
  },
  thread::{self, JoinHandle},
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{actor::actor_system::ActorSystem, bytes::byte_string::ByteString};
use fraktor_stream::dsl::{OutputStream, StreamConverters};
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, NameAttribute},
  dsl::{Flow, Sink, Source},
  materializer::StreamMaterializer,
  operators::{basic_sources_sinks::SinkValue, AccumulateStage},
  stage_actor::StreamSupervisor,
  traversal::Keep,
};
use fraktor_stream_testkit::testkit::{TestSink, TestSubscriber};

use crate::support::{await_result, head_sink, started_system_with_dispatchers, TestTime};

/// `val timeout` (`OutputStreamSourceSpec.scala:42`), which is also `remainingOrDefault`.
const TIMEOUT: Duration = Duration::from_secs(3);
/// The default of `asOutputStream(writeTimeout)` (`StreamConverters.scala:73`).
const DEFAULT_WRITE_TIMEOUT: Duration = Duration::from_secs(5);
/// How long `assertNoBlockedThreads` asks (`OutputStreamSourceSpec.scala:62`).
const NO_BLOCKED_THREADS: Duration = Duration::from_secs(5);
/// The interval of `assertNoBlockedThreads` (`OutputStreamSourceSpec.scala:62`).
const NO_BLOCKED_THREADS_INTERVAL: Duration = Duration::from_millis(500);
/// The write timeout of the supplementary tests whose writes run into it.
const SHORT_WRITE_TIMEOUT: Duration = Duration::from_secs(1);
/// How long a write must have been waiting before a supplementary test calls it blocked.
const BLOCKED: Duration = Duration::from_millis(200);

const BYTES_ARRAY: [u8; 3] = [11, 42, 99];

fn chunk(bytes: &[u8]) -> ByteString {
  ByteString::from_array(bytes, 0, bytes.len())
}

fn as_output_stream(write_timeout: Duration) -> Source<ByteString, OutputStream> {
  StreamConverters::as_output_stream_with(TestTime::dilated(write_timeout)).into_source()
}

fn buffer(size: u32) -> Attributes {
  Attributes::input_buffer(size, size).expect("a valid buffer")
}

fn with_system(test: impl FnOnce(&ActorSystem, &StreamMaterializer)) {
  let (system, materializer) = started_system_with_dispatchers("OutputStreamSourceSpec", &[]);
  test(&system, &materializer);
  materializer.shutdown();
  system.terminate();
}

/// `source.toMat(TestSink())(Keep.both).withAttributes(attributes).run()`.
fn run_to_probe(
  source: Source<ByteString, OutputStream>,
  attributes: Attributes,
  materializer: &StreamMaterializer,
) -> (OutputStream, Arc<TestSubscriber<ByteString>>) {
  source.to_mat(TestSink::probe(), Keep::both).with_attributes(attributes).run(materializer).expect("the stream runs")
}

/// `Sink.fold(ByteString.empty)(_ ++ _)`.
fn concat_sink() -> Sink<ByteString, SinkValue<ByteString>> {
  Flow::from_function(|element: ByteString| element)
    .via_stage(AccumulateStage::fold(ByteString::empty(), |all: &mut ByteString, element: ByteString| {
      *all = all.concat(&element);
    }))
    .to_mat(head_sink(), Keep::right)
}

/// `Future(...)`: a call on the output stream that runs on a thread of its own.
struct Call<R> {
  result: Receiver<(R, OutputStream)>,
  thread: JoinHandle<()>,
}

impl<R: Send + 'static> Call<R> {
  fn start(mut stream: OutputStream, call: impl FnOnce(&mut OutputStream) -> R + Send + 'static) -> Self {
    let (sender, result) = mpsc::channel();
    let thread = thread::spawn(move || {
      let value = call(&mut stream);
      sender.send((value, stream)).expect("the test waits for the call");
    });
    Self { result, thread }
  }

  /// `expectTimeout(f, timeout)`.
  fn expect_timeout(&self, timeout: Duration) {
    let result = self.result.recv_timeout(TestTime::dilated(timeout));
    assert_eq!(result.err(), Some(RecvTimeoutError::Timeout), "the call is blocked");
  }

  /// The result of the call, whose thread has ended.
  fn result_within(self, timeout: Duration) -> (R, OutputStream) {
    let result = self.result.recv_timeout(TestTime::dilated(timeout)).expect("the call returns");
    self.thread.join().expect("the thread of the call ends");
    result
  }
}

/// `Future(outputStream.write(bytesArray))`.
fn write_in_background(stream: OutputStream) -> Call<io::Result<()>> {
  Call::start(stream, |stream| stream.write_all(&BYTES_ARRAY))
}

/// `assertNoBlockedThreads()` (`OutputStreamSourceSpec.scala:51-63`).
///
/// The original looks for threads that are blocked in the stage. Here a thread writes until it is
/// refused, and has to end: a stage that blocked its thread would never stop and so never refuse a
/// write, which would then give up with `TimedOut`. A write uses up a permit once nobody asks any more,
/// so the interval leaves some of the 16 for every attempt. Each test joins its own threads, so there
/// is nothing that an earlier test could have left behind.
fn assert_no_blocked_threads(stream: OutputStream) {
  let writer = Call::start(stream, |stream| loop {
    if let Err(error) = stream.write_all(&BYTES_ARRAY) {
      break error;
    }
    thread::sleep(TestTime::dilated(NO_BLOCKED_THREADS_INTERVAL));
  });
  let (error, _stream) = writer.result_within(NO_BLOCKED_THREADS);
  assert_eq!(error.kind(), ErrorKind::Other, "the stage is gone: {error}");
}

// OutputStreamSource must: read bytes from OutputStream
#[test]
fn read_bytes_from_output_stream() {
  with_system(|_, materializer| {
    let (mut output_stream, probe) =
      run_to_probe(as_output_stream(DEFAULT_WRITE_TIMEOUT), Attributes::none(), materializer);
    let s = probe.expect_subscription();

    output_stream.write_all(&BYTES_ARRAY).unwrap();
    s.request(1).unwrap();
    probe.expect_next(chunk(&BYTES_ARRAY));
    output_stream.close().unwrap();
    probe.expect_complete();
  });
}

// OutputStreamSource must: not truncate the stream on close
// https://github.com/akka/akka/issues/25983
#[test]
fn not_truncate_the_stream_on_close() {
  with_system(|_, materializer| {
    for _ in 0..10 {
      let (mut output_stream, result) = as_output_stream(DEFAULT_WRITE_TIMEOUT)
        .to_mat(concat_sink(), Keep::both)
        .run(materializer)
        .expect("the stream runs");
      output_stream.write_all(&BYTES_ARRAY).unwrap();
      output_stream.close().unwrap();
      assert_eq!(await_result(result), chunk(&BYTES_ARRAY));
    }
  });
}

// OutputStreamSource must: not block flushes when buffer is empty
#[test]
fn not_block_flushes_when_buffer_is_empty() {
  with_system(|_, materializer| {
    let (mut output_stream, probe) =
      run_to_probe(as_output_stream(DEFAULT_WRITE_TIMEOUT), Attributes::none(), materializer);
    let s = probe.expect_subscription();

    output_stream.write_all(&BYTES_ARRAY).unwrap();

    let f = Call::start(output_stream, Write::flush);
    s.request(1).unwrap();
    let (flushed, output_stream) = f.result_within(TIMEOUT);
    flushed.unwrap();
    probe.expect_next(chunk(&BYTES_ARRAY));

    let f2 = Call::start(output_stream, Write::flush);
    let (flushed, mut output_stream) = f2.result_within(TIMEOUT);
    flushed.unwrap();

    output_stream.close().unwrap();
    probe.expect_complete();
  });
}

// OutputStreamSource must: block writes when buffer is full
#[test]
fn block_writes_when_buffer_is_full() {
  with_system(|_, materializer| {
    let (mut output_stream, probe) = run_to_probe(as_output_stream(DEFAULT_WRITE_TIMEOUT), buffer(16), materializer);
    let s = probe.expect_subscription();

    for _ in 1..=16 {
      output_stream.write_all(&BYTES_ARRAY).unwrap();
    }

    // blocked call
    let f = write_in_background(output_stream);

    f.expect_timeout(TIMEOUT);
    probe.expect_no_message();

    s.request(17).unwrap();
    let (written, mut output_stream) = f.result_within(TIMEOUT);
    written.unwrap();
    probe.expect_next_n_elements(vec![chunk(&BYTES_ARRAY); 17]);

    output_stream.close().unwrap();
    probe.expect_complete();
  });
}

// OutputStreamSource must: throw error when write after stream is closed
#[test]
fn throw_error_when_write_after_stream_is_closed() {
  with_system(|_, materializer| {
    let (mut output_stream, probe) =
      run_to_probe(as_output_stream(DEFAULT_WRITE_TIMEOUT), Attributes::none(), materializer);

    probe.expect_subscription();
    output_stream.close().unwrap();
    probe.expect_complete();
    assert_eq!(output_stream.write_all(&BYTES_ARRAY).unwrap_err().kind(), ErrorKind::Other);
  });
}

// OutputStreamSource must: throw IOException when writing to the stream after the subscriber has cancelled the
// reactive stream
#[test]
fn throw_io_error_when_writing_to_the_stream_after_the_subscriber_has_cancelled_the_reactive_stream() {
  with_system(|_, materializer| {
    let (mut output_stream, sink) =
      run_to_probe(as_output_stream(DEFAULT_WRITE_TIMEOUT), Attributes::none(), materializer);

    let s = sink.expect_subscription();

    output_stream.write_all(&BYTES_ARRAY).unwrap();
    s.request(1).unwrap();

    sink.expect_next(chunk(&BYTES_ARRAY));
    s.cancel().unwrap();

    // `awaitAssert`: the cancellation reaches the stage at some later time. Every write until then uses up
    // one of the 16 permits, and the interval leaves one for the last attempt.
    let deadline = Instant::now() + TestTime::dilated(TIMEOUT);
    let error = loop {
      match output_stream.write_all(&BYTES_ARRAY) {
        | Err(error) => break error,
        | Ok(()) => {
          assert!(Instant::now() < deadline, "a write after the cancellation still succeeds");
          thread::sleep(TestTime::dilated(Duration::from_millis(200)));
        },
      }
    };
    assert_eq!(error.kind(), ErrorKind::Other);
  });
}

// Not a port of "fail to materialize with zero sized input buffer" (`OutputStreamSourceSpec.scala:161-171`),
// where the stage itself refuses the size (`OutputStreamSourceStage.scala:46`). `Attributes::input_buffer`
// returns an error for it here, so `run_with` is not reached.
#[test]
fn fail_to_materialize_with_zero_sized_input_buffer() {
  with_system(|_, materializer| {
    let materialized = Attributes::input_buffer(0, 0).and_then(|zero_sized| {
      as_output_stream(TIMEOUT).with_attributes(zero_sized).run_with(&head_sink(), materializer)
    });
    assert!(materialized.is_err(), "a zero sized input buffer is refused");
  });
}

// OutputStreamSource must: not leave blocked threads
#[test]
fn not_leave_blocked_threads() {
  with_system(|_, materializer| {
    let (output_stream, probe) = run_to_probe(as_output_stream(TIMEOUT), Attributes::none(), materializer);

    let sub = probe.expect_subscription();

    // asks for a chunk, and then cancels the stage before there is one
    sub.request(1).unwrap();
    sub.cancel().unwrap();

    assert_no_blocked_threads(output_stream);
  });
}

// OutputStreamSource must: not leave blocked threads when materializer shutdown
#[test]
fn not_leave_blocked_threads_when_materializer_shutdown() {
  with_system(|system, _| {
    let materializer2 = second_materializer(system);
    let (output_stream, probe) = run_to_probe(as_output_stream(TIMEOUT), Attributes::none(), &materializer2);

    let sub = probe.expect_subscription();

    // asks for a chunk, and then shuts down the materializer before there is one
    sub.request(1).unwrap();
    materializer2.shutdown();

    assert_no_blocked_threads(output_stream);
  });
}

// OutputStreamSource must: correctly complete the stage after close
#[test]
fn correctly_complete_the_stage_after_close() {
  // actually this was a race, so it only happened in at least one of 20 runs
  const BUF_SIZE: u8 = 4;
  with_system(|_, materializer| {
    let (mut output_stream, probe) = as_output_stream(TIMEOUT)
      .add_attributes(buffer(u32::from(BUF_SIZE)))
      .to_mat(TestSink::probe(), Keep::both)
      .run(materializer)
      .expect("the stream runs");

    // fill the buffer up
    for byte in 1..BUF_SIZE {
      output_stream.write_byte(byte).unwrap();
    }
    let closing = Call::start(output_stream, OutputStream::close);
    // here is the race, has the elements reached the stage buffer yet?
    thread::sleep(TestTime::dilated(Duration::from_millis(500)));
    probe.request(i64::from(BUF_SIZE - 1));
    probe.expect_next_n_elements((1..BUF_SIZE).map(|byte| chunk(&[byte])));
    probe.expect_complete();
    let (closed, _stream) = closing.result_within(TIMEOUT);
    closed.unwrap();
  });
}

/// `Materializer(system)`.
fn second_materializer(system: &ActorSystem) -> StreamMaterializer {
  let supervisor = StreamSupervisor::start(system).expect("a second supervisor");
  StreamMaterializer::defaults().with_supervisor(&supervisor)
}

// `DefaultAttributes.outputStreamSource` (`Stages.scala:144`).
#[test]
fn the_source_has_the_name_of_the_stage() {
  let source = StreamConverters::as_output_stream().into_source();
  assert_eq!(source.attributes().get::<NameAttribute>().map(NameAttribute::name), Some("outputStreamSource"));
  let named = source.named("custom");
  assert_eq!(named.attributes().get::<NameAttribute>().map(NameAttribute::name), Some("custom"));
}

// `write(b, off, len)` looks at the array only, and `ByteString.fromArray` takes the part of the range that
// is there (`OutputStreamSourceStage.scala:101-106`, `ByteString.scala:3177-3185`).
#[test]
fn write_range_emits_the_part_of_the_range_that_is_in_the_array() {
  with_system(|_, materializer| {
    let (mut output_stream, probe) =
      run_to_probe(as_output_stream(DEFAULT_WRITE_TIMEOUT), Attributes::none(), materializer);
    probe.request(10);

    output_stream.write_range(&[], 0, 1).unwrap();
    output_stream.write_all(&[]).unwrap();
    output_stream.write_range(&[10, 20, 30, 40], 1, 2).unwrap();
    output_stream.write_range(&[1, 2, 3], 1, 0).unwrap();
    output_stream.write_range(&[1, 2, 3], 2, 2).unwrap();
    output_stream.write_range(&[1, 2, 3], 4, usize::MAX).unwrap();
    output_stream.close().unwrap();

    probe.expect_next_n_elements([chunk(&[20, 30]), ByteString::empty(), chunk(&[3]), ByteString::empty()]);
    probe.expect_complete();
  });
}

// `OutputStreamSourceStage.scala:85-87`.
#[test]
fn a_blocked_write_gives_up_after_the_write_timeout() {
  with_system(|_, materializer| {
    let (mut output_stream, _probe) =
      run_to_probe(as_output_stream(Duration::from_millis(500)), buffer(1), materializer);
    output_stream.write_all(&BYTES_ARRAY).unwrap();
    assert_eq!(output_stream.write_all(&BYTES_ARRAY).unwrap_err().kind(), ErrorKind::TimedOut);
  });
}

/// Fills a buffer of one chunk and ends the stream while a second write waits for the permit.
///
/// The end neither gives the permit back nor wakes the writer: `tryAcquire` runs out
/// (`OutputStreamSourceStage.scala:53-69,85-87`, `GraphStage.scala:1342-1350`). A later write waits as long.
fn the_end_does_not_wake_a_blocked_writer(
  system: &ActorSystem,
  end: impl FnOnce(&TestSubscriber<ByteString>, &StreamMaterializer),
) {
  let materializer = second_materializer(system);
  let (mut output_stream, probe) = run_to_probe(as_output_stream(SHORT_WRITE_TIMEOUT), buffer(1), &materializer);
  probe.expect_subscription();
  output_stream.write_all(&BYTES_ARRAY).unwrap();
  let blocked = timed_write_in_background(output_stream);
  blocked.expect_timeout(BLOCKED);

  end(&probe, &materializer);

  let (written, output_stream) = blocked.result_within(TIMEOUT);
  assert_timed_out(&written);
  let (written, _stream) = timed_write_in_background(output_stream).result_within(TIMEOUT);
  assert_timed_out(&written);
  materializer.shutdown();
}

/// A write, and how long it lasted.
fn timed_write_in_background(stream: OutputStream) -> Call<(io::Result<()>, Duration)> {
  Call::start(stream, |stream| {
    let start = Instant::now();
    (stream.write_all(&BYTES_ARRAY), start.elapsed())
  })
}

fn assert_timed_out((written, lasted): &(io::Result<()>, Duration)) {
  let error = written.as_ref().unwrap_err();
  assert_eq!(error.kind(), ErrorKind::TimedOut, "{error} after {lasted:?}");
  assert_eq!(error.to_string(), "Timed out trying to write data to stream");
  assert!(*lasted >= TestTime::dilated(SHORT_WRITE_TIMEOUT), "the write gave up after {lasted:?}");
}

#[test]
fn a_cancellation_does_not_wake_a_blocked_writer() {
  with_system(|system, _| {
    the_end_does_not_wake_a_blocked_writer(system, |probe, _| {
      probe.cancel();
    });
  });
}

#[test]
fn a_materializer_shutdown_does_not_wake_a_blocked_writer() {
  with_system(|system, _| the_end_does_not_wake_a_blocked_writer(system, |_, materializer| materializer.shutdown()));
}

// A write takes its permit before it finds the stage gone, and nothing gives the permit back
// (`OutputStreamSourceStage.scala:63,85-93`, `GraphStage.scala:1499-1503`).
#[test]
fn each_write_after_the_end_uses_up_a_permit() {
  with_system(|_, materializer| {
    let (mut output_stream, probe) = run_to_probe(as_output_stream(SHORT_WRITE_TIMEOUT), buffer(2), materializer);
    probe.expect_subscription();
    output_stream.close().unwrap();
    probe.expect_complete();
    let kinds = [(); 3].map(|()| output_stream.write_all(&BYTES_ARRAY).unwrap_err().kind());
    assert_eq!(kinds, [ErrorKind::Other, ErrorKind::Other, ErrorKind::TimedOut]);
  });
}
