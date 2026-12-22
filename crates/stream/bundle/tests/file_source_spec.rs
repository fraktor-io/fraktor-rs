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

//! Port of `stream-tests/src/test/scala/org/apache/pekko/stream/io/FileSourceSpec.scala` (#1900).
//!
//! `use dedicated blocking-io-dispatcher by default` and `allow overriding the dispatcher using
//! Attributes` (`FileSourceSpec.scala:278`, `:291`) need the blocking-io dispatcher (#256,
//! `GAP-SFI-002`); they are not ported.

extern crate fraktor_actor;

use std::{
  env, fs,
  io::ErrorKind,
  path::PathBuf,
  process,
  sync::Arc,
  time::{SystemTime, UNIX_EPOCH},
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream::dsl::FileIO;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  io::{FileSourceStage, IllegalArgumentError, IoOperationIncompleteError, IoResultFuture},
  operators::{sink::ForeachSink, FlowStage, MapStage},
  traversal::NotUsed,
};
use fraktor_stream_port::{IoErrorKind, PortIoError};
use fraktor_stream_testkit::testkit::LinearStreamProbe;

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
    fs::remove_dir_all(&self.0).ok();
  }
}

/// A path inside its own temporary directory; the file is not created.
struct TempFile {
  path: PathBuf,
  _dir: TempDir,
}

fn temp_path(prefix: &str) -> TempFile {
  let dir = TempDir::new(prefix);
  TempFile { path: dir.0.join("target"), _dir: dir }
}

fn test_text() -> String {
  ["a", "b", "c", "d", "e", "f"].iter().map(|c| c.repeat(1000)).collect()
}

fn test_file() -> TempFile {
  let file = temp_path("file-source-spec");
  fs::write(&file.path, test_text()).unwrap();
  file
}

fn many_lines() -> (TempFile, usize) {
  let lines_count = 2000 + (process::id() as usize % 300);
  let file = temp_path("file-source-spec-lines");
  let text: String = (1..=lines_count).map(|l| "a".repeat(l) + "\n").collect();
  fs::write(&file.path, text).unwrap();
  (file, lines_count)
}

fn input_buffer(initial: u32, max: u32) -> Attributes {
  Attributes::input_buffer(initial, max).unwrap()
}

fn utf8(bytes: ByteString) -> String {
  bytes.decode_string()
}

fn probe_of(source: FileSourceStage) -> (LinearStreamProbe<ByteString, String>, IoResultFuture) {
  LinearStreamProbe::from_source_stage(
    &source,
    vec![Arc::new(MapStage::new(utf8)) as Arc<dyn FlowStage<Mat = NotUsed>>],
    &Attributes::none(),
  )
}

fn chunks(text: &str, chunk_size: usize) -> Vec<String> {
  text.as_bytes().chunks(chunk_size).map(|c| String::from_utf8(c.to_vec()).unwrap()).collect()
}

#[test]
fn read_contents_from_a_file() {
  let file = test_file();
  let (mut p, _) =
    probe_of(FileIO::from_path_with(&file.path, 512, 0).expect("UTF-8 path").with_attributes(input_buffer(1, 2)));
  let mut expected = chunks(&test_text(), 512).into_iter();
  p.request_next(expected.next().unwrap());
  p.request_next(expected.next().unwrap());
  p.expect_no_message();
  p.request(200);
  for chunk in expected {
    p.expect_next(chunk);
  }
  p.request(1).expect_complete();
}

#[test]
fn complete_future_even_when_abrupt_termination_happened() {
  let file = test_file();
  let source = FileIO::from_path_with(&file.path, 512, 0).expect("UTF-8 path").with_attributes(input_buffer(1, 2));
  let (mut p, future) = probe_of(source);
  p.request_next(test_text()[..512].to_string());
  p.shutdown();
  assert!(future.value().expect("completed").expect("successful").was_successful());
}

#[test]
fn read_partial_contents_from_a_file() {
  let file = test_file();
  let source = FileIO::from_path_with(&file.path, 512, 1000).expect("UTF-8 path");
  let (mut p, _) = LinearStreamProbe::<ByteString, String>::from_source_stage(
    &source,
    vec![Arc::new(MapStage::new(utf8))],
    &input_buffer(1, 2),
  );
  p.request(5000);
  let expected = chunks(&test_text()[1000..], 512);
  assert_eq!(expected.len(), 10);
  for chunk in expected {
    p.expect_next(chunk);
  }
  p.expect_complete();
}

#[test]
fn be_able_to_read_not_whole_file() {
  let file = test_file();
  let source = FileIO::from_path_with(&file.path, 512, 0).expect("UTF-8 path").with_attributes(input_buffer(1, 2));
  let (mut p, future) = probe_of(source);
  p.request_next(test_text()[..512].to_string());
  p.cancel(None);
  assert!(future.value().expect("completed").expect("successful").was_successful());
}

#[test]
fn complete_only_when_all_contents_of_a_file_have_been_signalled() {
  let file = test_file();
  let chunk_size = 256;
  let demand_all_but_one = test_text().len() / chunk_size - 1;
  let (mut p, _) = probe_of(
    FileIO::from_path_with(&file.path, chunk_size, 0).expect("UTF-8 path").with_attributes(input_buffer(4, 8)),
  );
  let mut expected = chunks(&test_text(), chunk_size).into_iter();
  p.request(demand_all_but_one as u64);
  for _ in 0..demand_all_but_one {
    p.expect_next(expected.next().unwrap());
  }
  p.expect_no_message();
  p.request_next(expected.next().unwrap());
  p.expect_no_message();
  p.request_next(expected.next().unwrap());
  p.expect_complete();
}

fn assert_failed_io_result(source: FileSourceStage) -> StreamError {
  let (mut p, future) = probe_of(source);
  let error = p.expect_error();
  assert!(!future.value().expect("completed").expect("an IOResult").was_successful());
  error
}

#[test]
fn on_error_with_failure_and_return_a_failed_io_result_when_trying_to_read_from_file_which_does_not_exist() {
  let missing = temp_path("not-existing-file");
  let error = assert_failed_io_result(FileIO::from_path(&missing.path).expect("UTF-8 path"));
  assert_eq!(error.downcast_ref::<PortIoError>().map(PortIoError::kind), Some(IoErrorKind::NotFound));
}

#[test]
fn on_error_with_failure_and_return_a_failed_io_result_when_trying_to_read_from_a_directory_instead_of_a_file() {
  let directory = temp_path("directory-instead-of-file");
  fs::create_dir(&directory.path).unwrap();
  let error = assert_failed_io_result(FileIO::from_path(&directory.path).expect("UTF-8 path"));
  assert!(error.downcast_ref::<IllegalArgumentError>().is_some(), "expected IllegalArgumentException, got {error}");
  assert_eq!(error.to_string(), format!("requirement failed: Path '{}' is a directory", directory.path.display()));
}

#[test]
fn count_lines_in_real_file() {
  let (file, lines_count) = many_lines();
  for (chunk_size, read_ahead) in [(512, 2), (512, 4), (2048, 2), (2048, 4)] {
    let source = FileIO::from_path_with(&file.path, chunk_size, 0)
      .expect("UTF-8 path")
      .with_attributes(input_buffer(read_ahead, read_ahead));
    let (mut probe, _) = LinearStreamProbe::<ByteString, usize>::from_source_stage(
      &source,
      vec![Arc::new(MapStage::new(|l: ByteString| l.decode_string().matches('\n').count()))],
      &Attributes::none(),
    );
    let counts = probe.run_to_seq().unwrap();
    assert_eq!(counts.iter().sum::<usize>(), lines_count, "chunkSize = {chunk_size}, readAhead = {read_ahead}");
  }
}

#[test]
fn complete_materialized_future_with_a_failure_if_upstream_fails() {
  let (file, _) = many_lines();
  let source = FileIO::from_path_with(&file.path, 4, 0).expect("UTF-8 path");
  let sink = ForeachSink::new(|_: ByteString| {});
  let (mut p, future, _) = LinearStreamProbe::<ByteString, ByteString>::from_source_stage_to_sink(
    &source,
    vec![Arc::new(MapStage::try_new(|_: ByteString| -> Result<ByteString, StreamError> {
      Err(StreamError::from_message("RuntimeException"))
    }))],
    &sink,
    &Attributes::none(),
  );
  p.run_until_idle();
  let error = future.value().expect("completed").expect_err("failed");
  assert!(error.downcast_ref::<IoOperationIncompleteError>().is_some());
}

#[test]
fn not_signal_on_complete_more_than_once() {
  let file = test_file();
  let text = test_text();
  let (mut p, _) = probe_of(FileIO::from_path_with(&file.path, 2 * text.len(), 0).expect("UTF-8 path"));
  p.request_next(text).expect_complete().expect_no_message();
}
