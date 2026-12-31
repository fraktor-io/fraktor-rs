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

//! Port of `stream-tests/src/test/scala/org/apache/pekko/stream/io/FileSinkSpec.scala` (#1900,
//! #2790).

extern crate fraktor_actor;

use std::{
  env,
  error::Error,
  fmt, fs,
  io::ErrorKind,
  path::{Path, PathBuf},
  process,
  sync::{Arc, Mutex},
  thread,
  time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream::dsl::FileIO;
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, DispatcherAttribute},
  dsl::Source,
  error::{AbruptStageTerminationError, StreamError},
  io::{FileSinkStage, IoOperationIncompleteError, IoResult, IoResultFuture},
  operators::{basic_sources_sinks::NeverSource, FlowStage, MapStage},
  traversal::NotUsed,
};
use fraktor_stream_port::{
  file::{FileChannelOpenerPort, FileChannelPort, FileWriteOptions},
  IoErrorKind, PortIoError,
};
use fraktor_stream_testkit::testkit::LinearStreamProbe;

use crate::support::{started_system_with_dispatchers, TestTime};

/// A directory created exclusively for one test, removed with everything in it when dropped.
struct TempDir(PathBuf);

impl TempDir {
  fn new(prefix: &str) -> Self {
    let mut attempt = 0_u32;
    loop {
      let nanos = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_nanos());
      let path = env::temp_dir().join(format!("{prefix}-{}-{nanos}-{attempt}", process::id()));
      match fs::create_dir(&path) {
        | Ok(()) => return Self(path),
        | Err(error) if error.kind() == ErrorKind::AlreadyExists => attempt += 1,
        | Err(error) => panic!("cannot create a temporary directory: {error}"),
      }
    }
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.0));
  }
}

fn test_lines() -> Vec<String> {
  ["a", "b", "c", "d", "e", "f"].iter().map(|c| c.repeat(1000) + "\n").collect()
}

fn target_file(create: bool, block: impl FnOnce(&PathBuf)) {
  let dir = TempDir::new("synchronous-file-sink");
  let path = dir.0.join("target.tmp");
  if create {
    fs::write(&path, b"").unwrap();
  }
  block(&path);
}

fn write(lines: &[String], sink: FileSinkStage) -> Result<IoResult, StreamError> {
  let (mut probe, result) = LinearStreamProbe::<ByteString, ByteString>::scripted_to_sink(
    lines.iter().map(|l| Ok(ByteString::from_string(l))).collect(),
    Vec::new(),
    &sink,
    &Attributes::none(),
  );
  probe.run_until_idle();
  result.value().expect("the sink completes its materialized value")
}

fn check_file_contents(path: &PathBuf, contents: &str) {
  assert_eq!(fs::read_to_string(path).unwrap(), contents);
}

#[test]
fn write_lines_to_a_file() {
  target_file(true, |f| {
    let result = write(&test_lines(), FileIO::to_path(f).expect("UTF-8 path")).unwrap();
    assert_eq!(result.count(), 6006);
    check_file_contents(f, &test_lines().concat());
  });
}

#[test]
fn create_new_file_if_not_exists() {
  target_file(false, |f| {
    let result = write(&test_lines(), FileIO::to_path(f).expect("UTF-8 path")).unwrap();
    assert_eq!(result.count(), 6006);
    check_file_contents(f, &test_lines().concat());
  });
}

#[test]
fn write_into_existing_file_without_wiping_existing_data() {
  target_file(true, |f| {
    write(&test_lines(), FileIO::to_path_with(f, FileWriteOptions::write_in_place(), 0).expect("UTF-8 path")).unwrap();
    let last_write = vec!["x".repeat(100)];
    let result =
      write(&last_write, FileIO::to_path_with(f, FileWriteOptions::write_in_place(), 0).expect("UTF-8 path")).unwrap();
    assert_eq!(result.count(), 100);
    check_file_contents(f, &(last_write.concat() + &test_lines().concat()[100..]));
  });
}

#[test]
fn by_default_replace_the_existing_file() {
  target_file(true, |f| {
    write(&test_lines(), FileIO::to_path(f).expect("UTF-8 path")).unwrap();
    let last_write = vec!["x".repeat(100)];
    let result = write(&last_write, FileIO::to_path(f).expect("UTF-8 path")).unwrap();
    assert_eq!(result.count(), 100);
    check_file_contents(f, &last_write.concat());
  });
}

#[test]
fn allow_appending_to_file() {
  target_file(true, |f| {
    let append_only = FileWriteOptions { create: false, create_new: false, truncate: false, append: true };
    let result1 = write(&test_lines(), FileIO::to_path_with(f, append_only, 0).expect("UTF-8 path")).unwrap();
    let last_write = vec!["x".repeat(100)];
    let result2 = write(&last_write, FileIO::to_path_with(f, append_only, 0).expect("UTF-8 path")).unwrap();
    assert_eq!(fs::metadata(f).unwrap().len(), result1.count() + result2.count());
    check_file_contents(f, &(test_lines().concat() + &last_write.concat()));
  });
}

#[test]
fn allow_writing_from_specific_position_to_the_file() {
  target_file(true, |f| {
    let common: Vec<String> = ["a", "b", "c", "d"].iter().map(|c| c.repeat(1000) + "\n").collect();
    let start_position = common.concat().len() as u64;
    let part2: Vec<String> = (0..2).map(|_| "x".repeat(1000) + "\n").collect();
    write(&test_lines(), FileIO::to_path_with(f, FileWriteOptions::write_in_place(), 0).expect("UTF-8 path")).unwrap();
    let result2 =
      write(&part2, FileIO::to_path_with(f, FileWriteOptions::write_in_place(), start_position).expect("UTF-8 path"))
        .unwrap();
    assert_eq!(fs::metadata(f).unwrap().len(), start_position + result2.count());
    check_file_contents(f, &(common.concat() + &part2.concat()));
  });
}

#[derive(Debug)]
struct TestError(&'static str);

impl fmt::Display for TestError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for TestError {}

#[test]
fn complete_materialized_future_with_an_exception_when_upstream_fails() {
  target_file(true, |f| {
    let sink = FileIO::to_path(f).expect("UTF-8 path");
    let failing: Arc<dyn FlowStage<Mat = NotUsed>> =
      Arc::new(MapStage::try_new(
        |bytes: ByteString| {
          if bytes.contains(b'b') {
            Err(TestError("oh no"))
          } else {
            Ok(bytes)
          }
        },
      ));
    let (mut probe, result) = LinearStreamProbe::<ByteString, ByteString>::scripted_to_sink(
      test_lines().iter().map(|l| Ok(ByteString::from_string(l))).collect(),
      vec![failing],
      &sink,
      &Attributes::none(),
    );
    probe.run_until_idle();
    let error = result.value().expect("completed").expect_err("failed");
    let incomplete = error.downcast_ref::<IoOperationIncompleteError>().expect("IOOperationIncompleteException");
    assert_eq!(incomplete.count(), 1001);
    assert_eq!(incomplete.cause().downcast_ref::<TestError>().map(|e| e.0), Some("oh no"));
    check_file_contents(f, &test_lines()[0]);
  });
}

#[test]
fn complete_with_failure_when_file_cannot_be_open() {
  let sink = FileIO::to_path(Path::new("/I/hope/this/file/doesnt/exist.txt")).expect("UTF-8 path");
  let (mut probe, result) = LinearStreamProbe::<ByteString, ByteString>::scripted_to_sink(
    vec![Ok(ByteString::from_string("42"))],
    Vec::new(),
    &sink,
    &Attributes::none(),
  );
  probe.run_until_idle();
  let error = result.value().expect("completed").expect_err("failed");
  let incomplete = error.downcast_ref::<IoOperationIncompleteError>().expect("IOOperationIncompleteException");
  assert_eq!(incomplete.cause().downcast_ref::<PortIoError>().map(PortIoError::kind), Some(IoErrorKind::NotFound));
}

// `FileOutputStage.scala:92-97`; the upstream spec has no test of its own for the stop.
#[test]
fn abrupt_stop_fails_the_materialized_future() {
  target_file(true, |f| {
    let sink = FileIO::to_path(f).expect("UTF-8 path");
    // No source of the probe, as it would fail the sink before the stop.
    let (mut probe, _, future) = LinearStreamProbe::<ByteString, ByteString>::from_source_stage_to_sink(
      &NeverSource,
      Vec::new(),
      &sink,
      &Attributes::none(),
    );
    probe.shutdown();
    let error = future.value().expect("completed").expect_err("an abrupt stop is no success");
    assert!(error.downcast_ref::<AbruptStageTerminationError>().is_some(), "{error:?}");
  });
}

struct ThreadRecordingWriteChannel {
  written: Arc<Mutex<Vec<u8>>>,
  thread_names: Arc<Mutex<Vec<String>>>,
}

impl FileChannelPort for ThreadRecordingWriteChannel {
  fn read_at(&mut self, _buffer: &mut [u8], _position: u64) -> Result<usize, PortIoError> {
    Err(PortIoError::new(IoErrorKind::Other, "write-only"))
  }

  fn write_all(&mut self, bytes: &[u8]) -> Result<(), PortIoError> {
    let name = thread::current().name().unwrap_or("<unnamed>").to_owned();
    self.thread_names.lock().expect("thread_names").push(name);
    self.written.lock().expect("written").extend_from_slice(bytes);
    Ok(())
  }

  fn close(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }

  fn force(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }
}

struct ThreadRecordingWriteOpener {
  written: Arc<Mutex<Vec<u8>>>,
  thread_names: Arc<Mutex<Vec<String>>>,
}

impl FileChannelOpenerPort for ThreadRecordingWriteOpener {
  fn open_read(&self, _path: &str) -> Result<Box<dyn FileChannelPort>, PortIoError> {
    Err(PortIoError::new(IoErrorKind::Other, "write-only"))
  }

  fn open_write(
    &self,
    _path: &str,
    _options: FileWriteOptions,
    _start_position: u64,
  ) -> Result<Box<dyn FileChannelPort>, PortIoError> {
    let name = thread::current().name().unwrap_or("<unnamed>").to_owned();
    self.thread_names.lock().expect("thread_names").push(name);
    Ok(Box::new(ThreadRecordingWriteChannel { written: self.written.clone(), thread_names: self.thread_names.clone() }))
  }
}

fn await_io_result(future: &IoResultFuture) -> Result<IoResult, StreamError> {
  let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(5));
  while !future.is_completed() {
    assert!(Instant::now() < deadline, "timed out waiting for FileSink IoResult");
    thread::sleep(TestTime::dilated(Duration::from_millis(2)));
  }
  future.value().expect("completed IoResult")
}

#[test]
fn use_dedicated_blocking_io_dispatcher_by_default() {
  target_file(true, |f| {
    let file_sink = FileIO::to_path(f).expect("UTF-8 path").into_sink();
    assert_eq!(
      file_sink.attributes().get::<DispatcherAttribute>().map(DispatcherAttribute::dispatcher),
      Some(DispatcherAttribute::IO_DISPATCHER)
    );
  });

  let (system, materializer) = started_system_with_dispatchers("FileSinkDefaultDisp", &[]);
  let written = Arc::new(Mutex::new(Vec::new()));
  let thread_names = Arc::new(Mutex::new(Vec::new()));
  let opener: Arc<dyn FileChannelOpenerPort> =
    Arc::new(ThreadRecordingWriteOpener { written: written.clone(), thread_names: thread_names.clone() });
  let sink = FileSinkStage::new(opener, "virtual", FileWriteOptions::overwrite(), 0).into_sink();
  assert_eq!(
    sink.attributes().get::<DispatcherAttribute>().map(DispatcherAttribute::dispatcher),
    Some(DispatcherAttribute::IO_DISPATCHER)
  );

  let future =
    Source::single(ByteString::from_string("payload")).run_with(&sink, &materializer).expect("materialize file sink");
  let result = await_io_result(&future).expect("successful file write");
  assert_eq!(result.count(), 7);
  assert_eq!(*written.lock().expect("written"), b"payload");

  let names = thread_names.lock().expect("thread_names");
  assert!(!names.is_empty(), "expected open_write/write_all to record executing thread names");
  assert!(
    names.iter().all(|name| name.starts_with("FileSinkDefaultDisp-pekko.actor.default-blocking-io-dispatcher-")),
    "expected blocking-io-dispatcher threads, got {names:?}"
  );
  materializer.shutdown();
  system.terminate();
}

#[test]
fn allow_overriding_the_dispatcher_using_attributes() {
  let (system, materializer) = started_system_with_dispatchers("FileSinkOverrideDisp", &[]);
  let written = Arc::new(Mutex::new(Vec::new()));
  let thread_names = Arc::new(Mutex::new(Vec::new()));
  let opener: Arc<dyn FileChannelOpenerPort> =
    Arc::new(ThreadRecordingWriteOpener { written: written.clone(), thread_names: thread_names.clone() });
  let sink = FileSinkStage::new(opener, "virtual", FileWriteOptions::overwrite(), 0)
    .into_sink()
    .add_attributes(Attributes::dispatcher(DispatcherAttribute::DEFAULT_DISPATCHER));
  assert_eq!(
    sink.attributes().get::<DispatcherAttribute>().map(DispatcherAttribute::dispatcher),
    Some(DispatcherAttribute::DEFAULT_DISPATCHER)
  );

  let future = Source::single(ByteString::from_string("payload"))
    .run_with(&sink, &materializer)
    .expect("materialize overridden file sink");
  let result = await_io_result(&future).expect("successful file write");
  assert_eq!(result.count(), 7);
  assert_eq!(*written.lock().expect("written"), b"payload");

  let names = thread_names.lock().expect("thread_names");
  assert!(!names.is_empty(), "expected open_write/write_all to record executing thread names");
  assert!(
    names.iter().all(|name| name.starts_with("FileSinkOverrideDisp-pekko.actor.default-dispatcher-")),
    "expected default-dispatcher threads after override, got {names:?}"
  );
  materializer.shutdown();
  system.terminate();
}
