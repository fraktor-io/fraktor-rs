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

//! Regression tests for the IO stages found in the review of #1900 stage 10B-1.

extern crate fraktor_actor;

use std::{
  env, fs,
  io::ErrorKind,
  path::PathBuf,
  process,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
  time::{SystemTime, UNIX_EPOCH},
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_adaptor_std::{StdFileChannel, StdFileChannelOpener};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  io::{FileSinkStage, FileSourceStage, InputStreamSourceStage, IoResultFuture, OutputStreamSinkStage},
  operators::sink::ForeachSink,
};
use fraktor_stream_port::file::{FileChannelOpenerPort, FileChannelPort, FileWriteOptions};
use fraktor_stream_port::{BlockingByteSinkPort, BlockingByteSourcePort, IoErrorKind, PortIoError};
use fraktor_stream_testkit::testkit::LinearStreamProbe;

struct EndThenFailingClose;

impl BlockingByteSourcePort for EndThenFailingClose {
  fn read(&mut self, _buffer: &mut [u8]) -> Result<usize, PortIoError> {
    Ok(0)
  }

  fn close(&mut self) -> Result<(), PortIoError> {
    Err(PortIoError::new(IoErrorKind::Other, "close failed"))
  }
}

#[test]
fn input_stream_source_reports_only_the_close_failure_at_end_of_stream() {
  let source = InputStreamSourceStage::new(|| Ok(Box::new(EndThenFailingClose) as Box<dyn BlockingByteSourcePort>), 8)
    .expect("a positive chunk size");
  let (mut probe, _) =
    LinearStreamProbe::<ByteString, ByteString>::from_source_stage(&source, Vec::new(), &Attributes::none());
  probe.request(1);
  assert_eq!(probe.expect_error().to_string(), "close failed");
  probe.expect_no_message();
}

struct PanickingSource;

impl BlockingByteSourcePort for PanickingSource {
  fn read(&mut self, _buffer: &mut [u8]) -> Result<usize, PortIoError> {
    panic!("read panicked")
  }

  fn close(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }
}

fn run_to_ignore(source: InputStreamSourceStage) -> IoResultFuture {
  let sink = ForeachSink::new(|_: ByteString| {});
  let (mut probe, future, _) = LinearStreamProbe::<ByteString, ByteString>::from_source_stage_to_sink(
    &source,
    Vec::new(),
    &sink,
    &Attributes::none(),
  );
  probe.run_until_idle();
  future
}

#[test]
fn input_stream_source_completes_its_io_result_when_the_read_panics() {
  let future = run_to_ignore(
    InputStreamSourceStage::new(|| Ok(Box::new(PanickingSource) as Box<dyn BlockingByteSourcePort>), 8)
      .expect("a positive chunk size"),
  );
  let outcome = future.value().expect("the IOResult is completed");
  assert!(outcome.is_err());
}

struct PanickingSink {
  closed: Arc<AtomicBool>,
}

impl BlockingByteSinkPort for PanickingSink {
  fn write_all(&mut self, _bytes: &[u8]) -> Result<(), PortIoError> {
    panic!("write panicked")
  }

  fn flush(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }

  fn close(&mut self) -> Result<(), PortIoError> {
    self.closed.store(true, Ordering::SeqCst);
    Ok(())
  }
}

#[test]
fn output_stream_sink_completes_its_io_result_and_closes_when_the_write_panics() {
  let closed = Arc::new(AtomicBool::new(false));
  let flag = closed.clone();
  let sink = OutputStreamSinkStage::new(
    move || Ok(Box::new(PanickingSink { closed: flag.clone() }) as Box<dyn BlockingByteSinkPort>),
    false,
  );
  let (mut probe, future) = LinearStreamProbe::<ByteString, ByteString>::scripted_to_sink(
    vec![Ok(ByteString::from_string("a"))],
    Vec::new(),
    &sink,
    &Attributes::none(),
  );
  probe.run_until_idle();
  assert!(future.value().expect("the IOResult is completed").is_err());
  assert!(closed.load(Ordering::SeqCst), "the stream is closed after the panic");
}

#[test]
fn output_stream_sink_finishes_on_upstream_completion() {
  let log: Arc<Mutex<Vec<String>>> = Arc::default();
  struct Recording(Arc<Mutex<Vec<String>>>);
  impl BlockingByteSinkPort for Recording {
    fn write_all(&mut self, bytes: &[u8]) -> Result<(), PortIoError> {
      self.0.lock().unwrap().push(String::from_utf8_lossy(bytes).into_owned());
      Ok(())
    }

    fn flush(&mut self) -> Result<(), PortIoError> {
      Ok(())
    }

    fn close(&mut self) -> Result<(), PortIoError> {
      self.0.lock().unwrap().push(String::from("closed"));
      Ok(())
    }
  }
  let recorder = log.clone();
  let sink = OutputStreamSinkStage::new(
    move || Ok(Box::new(Recording(recorder.clone())) as Box<dyn BlockingByteSinkPort>),
    false,
  );
  let (mut probe, future) = LinearStreamProbe::<ByteString, ByteString>::scripted_to_sink(
    vec![Ok(ByteString::from_string("ab")), Ok(ByteString::from_string("c"))],
    Vec::new(),
    &sink,
    &Attributes::none(),
  );
  probe.run_until_idle();
  assert_eq!(future.value().expect("completed").expect("successful").count(), 3);
  assert_eq!(*log.lock().unwrap(), ["ab", "c", "closed"]);
}

/// A directory created exclusively for one test and removed with everything in it when dropped.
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

  fn file(&self, name: &str) -> PathBuf {
    self.0.join(name)
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.0));
  }
}

#[test]
fn std_file_channel_read_at_keeps_the_write_position() {
  let dir = TempDir::new("std-file-channel");
  let path = dir.file("abcdef");
  fs::write(&path, b"abcdef").unwrap();
  let file = fs::OpenOptions::new().read(true).write(true).open(&path).unwrap();
  let mut channel = StdFileChannel::new(file);
  let mut buffer = [0_u8; 1];
  assert_eq!(channel.read_at(&mut buffer, 3).unwrap(), 1);
  assert_eq!(&buffer, b"d");
  channel.write_all(b"X").unwrap();
  channel.close().unwrap();
  assert_eq!(fs::read(&path).unwrap(), b"Xbcdef");
}

#[test]
fn std_file_channel_opener_rejects_append_with_truncate() {
  let dir = TempDir::new("std-file-channel-opener");
  let path = dir.file("existing");
  fs::write(&path, b"keep").unwrap();
  let options = FileWriteOptions { create: true, create_new: false, truncate: true, append: true };
  let error = StdFileChannelOpener.open_write(&path.to_string_lossy(), options, 0).err().expect("rejected");
  assert_eq!(error.kind(), IoErrorKind::InvalidArgument);
  assert_eq!(fs::read(&path).unwrap(), b"keep");
}

#[cfg(unix)]
#[test]
fn file_io_never_redirects_a_non_utf8_path_to_another_file() {
  use std::{ffi::OsStr, os::unix::ffi::OsStrExt};

  use fraktor_stream::dsl::FileIO;
  let dir = TempDir::new("file-io-non-utf8");
  let target = dir.file("f_").join(OsStr::from_bytes(b"\xff"));
  fs::create_dir(dir.file("f_")).unwrap();
  let lossy = dir.file("f_").join("\u{FFFD}");
  let sink_error = FileIO::to_path(&target).err().expect("a non-UTF-8 path is rejected");
  assert_eq!(sink_error.kind(), IoErrorKind::InvalidArgument);
  let source_error = FileIO::from_path(&target).err().expect("a non-UTF-8 path is rejected");
  assert_eq!(source_error.downcast_ref::<PortIoError>().map(PortIoError::kind), Some(IoErrorKind::InvalidArgument));
  assert!(!lossy.exists());
}

struct DropPanickingChannel;

impl FileChannelPort for DropPanickingChannel {
  fn read_at(&mut self, _buffer: &mut [u8], _position: u64) -> Result<usize, PortIoError> {
    Ok(0)
  }

  fn write_all(&mut self, _bytes: &[u8]) -> Result<(), PortIoError> {
    Ok(())
  }

  fn force(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }

  fn close(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }
}

impl Drop for DropPanickingChannel {
  fn drop(&mut self) {
    panic!("channel drop panicked");
  }
}

struct DropPanickingOpener;

impl FileChannelOpenerPort for DropPanickingOpener {
  fn open_read(&self, _path: &str) -> Result<Box<dyn FileChannelPort>, PortIoError> {
    Ok(Box::new(DropPanickingChannel))
  }

  fn open_write(
    &self,
    _path: &str,
    _options: FileWriteOptions,
    _start: u64,
  ) -> Result<Box<dyn FileChannelPort>, PortIoError> {
    Ok(Box::new(DropPanickingChannel))
  }
}

#[test]
fn file_sink_completes_its_io_result_when_the_channel_drop_panics() {
  let sink = FileSinkStage::new(Arc::new(DropPanickingOpener), "f", FileWriteOptions::overwrite(), 0);
  let (mut probe, future) = LinearStreamProbe::<ByteString, ByteString>::scripted_to_sink(
    vec![Ok(ByteString::from_string("a"))],
    Vec::new(),
    &sink,
    &Attributes::none(),
  );
  probe.run_until_idle();
  assert!(future.value().expect("the IOResult is completed").is_err());
}

#[test]
fn file_source_completes_its_io_result_when_the_channel_drop_panics() {
  let source = FileSourceStage::new(Arc::new(DropPanickingOpener), "f", 8, 0).expect("a positive chunk size");
  let (mut probe, future) =
    LinearStreamProbe::<ByteString, ByteString>::from_source_stage(&source, Vec::new(), &Attributes::none());
  probe.request(1).expect_complete();
  assert!(future.value().expect("the IOResult is completed").is_ok());
}

struct FlushFailingSink {
  closed: Arc<AtomicBool>,
}

impl BlockingByteSinkPort for FlushFailingSink {
  fn write_all(&mut self, _bytes: &[u8]) -> Result<(), PortIoError> {
    Ok(())
  }

  fn flush(&mut self) -> Result<(), PortIoError> {
    Err(PortIoError::new(IoErrorKind::Other, "flush failed"))
  }

  fn close(&mut self) -> Result<(), PortIoError> {
    self.closed.store(true, Ordering::SeqCst);
    Ok(())
  }
}

#[test]
fn output_stream_sink_leaves_the_stream_open_after_a_failed_flush() {
  let closed = Arc::new(AtomicBool::new(false));
  let flag = closed.clone();
  let sink = OutputStreamSinkStage::new(
    move || Ok(Box::new(FlushFailingSink { closed: flag.clone() }) as Box<dyn BlockingByteSinkPort>),
    false,
  );
  let (mut probe, future) = LinearStreamProbe::<ByteString, ByteString>::scripted_to_sink(
    vec![Ok(ByteString::from_string("a"))],
    Vec::new(),
    &sink,
    &Attributes::none(),
  );
  probe.run_until_idle();
  assert!(future.value().expect("completed").is_err(), "the flush failure is the outcome");
  assert!(!closed.load(Ordering::SeqCst), "a failed flush skips the call of close");
  assert_eq!(Arc::strong_count(&closed), 2, "only the test and the factory are left: the port was dropped");
}

struct ClosePanicking;

impl BlockingByteSourcePort for ClosePanicking {
  fn read(&mut self, _buffer: &mut [u8]) -> Result<usize, PortIoError> {
    Ok(0)
  }

  fn close(&mut self) -> Result<(), PortIoError> {
    panic!("close panicked")
  }
}

impl BlockingByteSinkPort for ClosePanicking {
  fn write_all(&mut self, _bytes: &[u8]) -> Result<(), PortIoError> {
    Ok(())
  }

  fn flush(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }

  fn close(&mut self) -> Result<(), PortIoError> {
    panic!("close panicked")
  }
}

impl Drop for ClosePanicking {
  fn drop(&mut self) {
    panic!("drop panicked")
  }
}

#[test]
fn input_stream_source_survives_a_port_whose_close_and_drop_panic() {
  let future = run_to_ignore(
    InputStreamSourceStage::new(|| Ok(Box::new(ClosePanicking) as Box<dyn BlockingByteSourcePort>), 8)
      .expect("a positive chunk size"),
  );
  assert!(future.value().expect("the IOResult is completed").is_err());
}

#[test]
fn output_stream_sink_survives_a_port_whose_close_and_drop_panic() {
  let sink = OutputStreamSinkStage::new(|| Ok(Box::new(ClosePanicking) as Box<dyn BlockingByteSinkPort>), false);
  let (mut probe, future) = LinearStreamProbe::<ByteString, ByteString>::scripted_to_sink(
    vec![Ok(ByteString::from_string("a"))],
    Vec::new(),
    &sink,
    &Attributes::none(),
  );
  probe.run_until_idle();
  assert!(future.value().expect("the IOResult is completed").is_err());
}
