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

//! Replay the public file channel contract against real files and an unsyncable pipe.

#[cfg(unix)]
use std::os::fd::OwnedFd as PipeHandle;
#[cfg(windows)]
use std::os::windows::io::OwnedHandle as PipeHandle;
use std::{
  collections::BTreeMap,
  env, fs,
  fs::File,
  io::{self, Read, Seek, Write},
  path::PathBuf,
  process,
  sync::atomic::{AtomicUsize, Ordering},
};

use fraktor_stream_adaptor_std::StdFileChannel;
use fraktor_stream_port::{file::FileChannelPort, IoErrorKind, PortIoError};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
  action: String,
  contents: String,
  position: i64,
  closed: bool,
  outcome: String,
}

struct Channel {
  port: StdFileChannel,
  cursor: File,
  path: Option<PathBuf>,
}

impl Channel {
  fn open(action: &str) -> Self {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let (file, path) = match action {
      | "openFile" => {
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = env::temp_dir().join(format!("fraktor-channel-{}-{id}", process::id()));
        let mut file = File::create_new(&path).unwrap();
        file.write_all(b"abcd").unwrap();
        file.rewind().unwrap();
        (file, Some(path))
      },
      | "openPipe" => {
        let (reader, writer) = io::pipe().unwrap();
        drop(writer);
        (File::from(PipeHandle::from(reader)), None)
      },
      | _ => panic!("unexpected initial action {action}"),
    };
    let cursor = file.try_clone().unwrap();
    Self { port: StdFileChannel::new(file), cursor, path }
  }

  fn observe(&mut self) -> (String, i64, bool) {
    let contents = if let Some(path) = &self.path {
      fs::read_to_string(path).unwrap()
    } else {
      let mut bytes = String::new();
      self.cursor.read_to_string(&mut bytes).unwrap();
      bytes
    };
    let position = self.cursor.stream_position().map_or(-1, |n| i64::try_from(n).unwrap());
    // An empty write checks liveness without altering the file or cursor.
    let closed = match self.port.write_all(&[]) {
      | Ok(()) => false,
      | Err(error) if error.kind() == IoErrorKind::Closed => true,
      | Err(error) => panic!("empty write failed: {error}"),
    };
    (contents, position, closed)
  }
}

impl Drop for Channel {
  fn drop(&mut self) {
    if let Some(path) = &self.path {
      fs::remove_file(path).unwrap();
    }
  }
}

fn apply(port: &mut dyn FileChannelPort, action: &str) -> Result<String, PortIoError> {
  match action {
    | "writePair" => port.write_all(b"XY")?,
    | "writeLast" => port.write_all(b"Z")?,
    | "readTail" | "readMiddle" => {
      let mut buffer = [0; 2];
      let position = if action == "readTail" { 3 } else { 1 };
      let count = port.read_at(&mut buffer, position)?;
      return Ok(String::from_utf8(buffer[..count].to_vec()).unwrap());
    },
    | "force" => port.force()?,
    | "close" => port.close()?,
    | _ => panic!("unexpected action {action}"),
  }
  Ok("ok".into())
}

fn outcome(error: PortIoError) -> String {
  match error.kind() {
    | IoErrorKind::Closed => "closed".into(),
    #[cfg(unix)]
    | IoErrorKind::Other => "syncError".into(),
    #[cfg(windows)]
    | IoErrorKind::PermissionDenied => "syncError".into(),
    | kind => panic!("unexpected error {kind:?}: {error}"),
  }
}

fn replay(json: &str) -> Result<(), String> {
  let runs: BTreeMap<String, Vec<Step>> = serde_json::from_str(json).unwrap();
  if runs.is_empty() {
    return Err("missing channel runs".into());
  }
  for (name, steps) in runs {
    let mut channel = Channel::open(&steps[0].action);
    for (index, step) in steps.iter().enumerate() {
      let result = if index == 0 {
        channel.port.write_all(&[]).map(|()| "opened".into()).unwrap_or_else(outcome)
      } else {
        apply(&mut channel.port, &step.action).unwrap_or_else(outcome)
      };
      let (contents, position, closed) = channel.observe();
      let field = if result != step.outcome {
        "outcome"
      } else if contents != step.contents {
        "contents"
      } else if position != step.position {
        "position"
      } else if closed != step.closed {
        "closed"
      } else {
        continue;
      };
      let (expected, actual) = match field {
        | "outcome" => (step.outcome.clone(), result),
        | "contents" => (step.contents.clone(), contents),
        | "position" => (step.position.to_string(), position.to_string()),
        | _ => (step.closed.to_string(), closed.to_string()),
      };
      return Err(format!("{name} step {index} {} {field} (expected {expected}, actual {actual})", step.action));
    }
  }
  Ok(())
}

#[test]
fn std_file_channel_replays_public_port() {
  replay(include_str!("std_file_channel_traces.json")).unwrap();
}

#[test]
fn std_file_channel_rejects_mutants() {
  for (json, expected) in [
    (
      include_str!("std_file_channel_false_success_traces.json"),
      "failedForceTest step 1 force outcome (expected ok, actual syncError)",
    ),
    (
      include_str!("std_file_channel_moved_cursor_traces.json"),
      "overwriteTest step 2 readTail position (expected 4, actual 2)",
    ),
    (
      include_str!("std_file_channel_lost_write_traces.json"),
      "overwriteTest step 4 writeLast contents (expected XYcd, actual XYZd)",
    ),
  ] {
    let divergence = replay(json).unwrap_err();
    assert_eq!(divergence, expected);
  }
}
