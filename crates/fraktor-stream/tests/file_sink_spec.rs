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

//! Port of `stream-tests/src/test/scala/org/apache/pekko/stream/io/FileSinkSpec.scala` (#1900).
//!
//! `use dedicated blocking-io-dispatcher by default` and `allow overriding the dispatcher using
//! Attributes` (`FileSinkSpec.scala:169`, `:190`) need the blocking-io dispatcher (#256,
//! `GAP-SFI-002`); they are not ported.

extern crate fraktor_actor;

use std::{
  env,
  error::Error,
  fmt, fs,
  io::ErrorKind,
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream::dsl::FileIO;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  io::{FileSinkStage, IoOperationIncompleteError, IoResult},
  operators::{FlowStage, MapStage},
};
use fraktor_stream_port::{FileWriteOptions, IoErrorKind, PortIoError};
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
  let result = sink.io_result();
  let elements = lines.iter().map(|l| ByteString::from_string(l)).collect::<Vec<_>>();
  let mut probe = LinearStreamProbe::<ByteString, ByteString>::scripted_to_sink(
    elements.into_iter().map(Ok).collect(),
    Vec::new(),
    Box::new(sink),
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
struct TestException(&'static str);

impl fmt::Display for TestException {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for TestException {}

#[test]
fn complete_materialized_future_with_an_exception_when_upstream_fails() {
  target_file(true, |f| {
    let sink = FileIO::to_path(f).expect("UTF-8 path");
    let result = sink.io_result();
    let failing: Box<dyn FlowStage> =
      Box::new(MapStage::try_new(
        |bytes: ByteString| {
          if bytes.contains(b'b') {
            Err(TestException("oh no"))
          } else {
            Ok(bytes)
          }
        },
      ));
    let mut probe = LinearStreamProbe::<ByteString, ByteString>::scripted_to_sink(
      test_lines().iter().map(|l| Ok(ByteString::from_string(l))).collect(),
      vec![failing],
      Box::new(sink),
      &Attributes::none(),
    );
    probe.run_until_idle();
    let error = result.value().expect("completed").expect_err("failed");
    let incomplete = error.downcast_ref::<IoOperationIncompleteError>().expect("IOOperationIncompleteException");
    assert_eq!(incomplete.count(), 1001);
    assert_eq!(incomplete.cause().downcast_ref::<TestException>().map(|e| e.0), Some("oh no"));
    check_file_contents(f, &test_lines()[0]);
  });
}

#[test]
fn complete_with_failure_when_file_cannot_be_open() {
  let sink = FileIO::to_path(Path::new("/I/hope/this/file/doesnt/exist.txt")).expect("UTF-8 path");
  let result = sink.io_result();
  let mut probe = LinearStreamProbe::<ByteString, ByteString>::scripted_to_sink(
    vec![Ok(ByteString::from_string("42"))],
    Vec::new(),
    Box::new(sink),
    &Attributes::none(),
  );
  probe.run_until_idle();
  let error = result.value().expect("completed").expect_err("failed");
  let incomplete = error.downcast_ref::<IoOperationIncompleteError>().expect("IOOperationIncompleteException");
  assert_eq!(incomplete.cause().downcast_ref::<PortIoError>().map(PortIoError::kind), Some(IoErrorKind::NotFound));
}
