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

//! Replay file opening through the public port on an isolated temporary directory.

use std::{
  collections::BTreeMap,
  env, fs,
  io::ErrorKind,
  path::PathBuf,
  process,
  sync::atomic::{AtomicUsize, Ordering},
};

use fraktor_stream_adaptor_std::StdFileChannelOpener;
use fraktor_stream_port::{
  file::{FileChannelOpenerPort, FileWriteOptions},
  PortIoError,
};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
  action: String,
  contents: String,
  outcome: String,
}

struct Directory(PathBuf);

impl Directory {
  fn new() -> Self {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("fraktor-opener-{}-{id}", process::id()));
    fs::create_dir(&path).unwrap();
    Self(path)
  }
}

impl Drop for Directory {
  fn drop(&mut self) {
    fs::remove_dir_all(&self.0).unwrap();
  }
}

fn apply(opener: &dyn FileChannelOpenerPort, path: &str, directory: &str, action: &str) -> Result<String, PortIoError> {
  let in_place = FileWriteOptions::write_in_place();
  let (options, offset, bytes) = match action {
    | "init" => return Ok("ready".into()),
    | "readFile" | "readDirectory" => {
      let mut channel = opener.open_read(if action == "readDirectory" { directory } else { path })?;
      let mut buffer = [0; 8];
      let count = channel.read_at(&mut buffer, 0)?;
      channel.close()?;
      return Ok(String::from_utf8(buffer[..count].to_vec()).unwrap());
    },
    | "requireExisting" => (FileWriteOptions { create: false, ..in_place }, 0, "X"),
    | "createNew" => (FileWriteOptions { create_new: true, ..in_place }, 0, "abcd"),
    | "overwrite" => (FileWriteOptions::overwrite(), 0, "X"),
    | "writeAtTwo" => (in_place, 2, "X"),
    | "appendAtOne" => (FileWriteOptions::append(), 1, "Y"),
    | "conflictingFlags" => (FileWriteOptions { truncate: true, ..FileWriteOptions::append() }, 0, "X"),
    | _ => panic!("unexpected action {action}"),
  };
  let mut channel = opener.open_write(path, options, offset)?;
  channel.write_all(bytes.as_bytes())?;
  channel.force()?;
  channel.close()?;
  Ok("written".into())
}

fn replay(json: &str) -> Result<(), String> {
  let runs: BTreeMap<String, Vec<Step>> = serde_json::from_str(json).unwrap();
  if runs.is_empty() {
    return Err("missing runs".into());
  }
  for (name, steps) in runs {
    let directory = Directory::new();
    let path = directory.0.join("data");
    if steps.first().is_none_or(|step| step.action != "init") {
      return Err(format!("{name} missing init"));
    }
    for (index, step) in steps.iter().enumerate() {
      let outcome = apply(&StdFileChannelOpener, path.to_str().unwrap(), directory.0.to_str().unwrap(), &step.action)
        .unwrap_or_else(|error| format!("{:?}", error.kind()));
      let contents = match fs::read_to_string(&path) {
        | Ok(bytes) => bytes,
        | Err(error) if error.kind() == ErrorKind::NotFound => "missing".into(),
        | Err(error) => panic!("cannot observe file: {error}"),
      };
      for (field, actual, expected) in [("outcome", outcome, &step.outcome), ("contents", contents, &step.contents)] {
        if &actual != expected {
          return Err(format!("{name} step {index} {} {field}: expected {expected}, got {actual}", step.action));
        }
      }
    }
  }
  Ok(())
}

#[test]
fn std_file_channel_opener_replays_public_port() {
  replay(include_str!("std_file_channel_opener_traces.json")).unwrap();
}

#[test]
fn std_file_channel_opener_rejects_mutants() {
  for (json, expected) in [
    (
      include_str!("std_file_channel_opener_directory_traces.json"),
      "readFailuresTest step 1 readDirectory outcome: expected NotFound, got IsDirectory",
    ),
    (
      include_str!("std_file_channel_opener_exclusive_traces.json"),
      "exclusiveTest step 3 createNew outcome: expected written, got AlreadyExists",
    ),
    (
      include_str!("std_file_channel_opener_append_traces.json"),
      "positionTest step 3 appendAtOne contents: expected aYXd, got abXdY",
    ),
  ] {
    let divergence = replay(json).unwrap_err();
    assert_eq!(divergence, expected);
  }
}
