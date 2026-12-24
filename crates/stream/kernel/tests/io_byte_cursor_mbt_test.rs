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

//! Replay ByteStringParser cursor runs through the public reader.

extern crate fraktor_actor;

use std::collections::BTreeMap;

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel::kernel::io::ByteReader;
use serde::Deserialize;

#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Cursor {
  before: usize,
  count: usize,
  offset: usize,
  prefix: Vec<u8>,
  remaining: Vec<u8>,
  ok: bool,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  st: Cursor,
}

fn replay(json: &str) -> Result<(), String> {
  let runs: BTreeMap<String, Vec<Step>> = serde_json::from_str(json).unwrap();
  assert!(!runs.is_empty(), "missing cursor runs");
  for (name, steps) in runs {
    let mut reader = ByteReader::new(ByteString::from_iterator([31, 139, 0, 255]));
    assert_eq!(steps[0].action, "init");
    for (index, step) in steps.into_iter().enumerate() {
      let before = reader.current_offset();
      let (count, ok) = if index == 0 {
        (0, true)
      } else {
        let (action, argument) = step.action.split_once('(').unwrap();
        assert!(matches!(action, "skip" | "bugSkip"), "{name} step {index} unknown action {action}");
        let n = argument.strip_suffix(')').unwrap().parse().unwrap();
        (n, reader.skip(n).is_ok())
      };
      let actual = Cursor {
        before,
        count,
        offset: reader.current_offset(),
        prefix: reader.from_start_to_here().to_vec(),
        remaining: reader.remaining_data().to_vec(),
        ok,
      };
      if actual != step.st {
        return Err(format!("{name} step {index} {} expected {:?}, got {actual:?}", step.action, step.st));
      }
    }
  }
  Ok(())
}

#[test]
fn byte_cursor_replays_skip() {
  replay(include_str!("io_byte_cursor_traces.json")).unwrap();
}

#[test]
fn byte_cursor_rejects_mutants() {
  for (fixture, divergence) in [
    (include_str!("io_byte_cursor_advance_on_short_traces.json"), "advanceOnShortTest step 2 bugSkip(3)"),
    (include_str!("io_byte_cursor_reject_exact_traces.json"), "exactTest step 1 skip(4)"),
    (include_str!("io_byte_cursor_lost_prefix_traces.json"), "everyBoundaryTest step 2 skip(1)"),
  ] {
    let error = replay(fixture).unwrap_err();
    assert!(error.starts_with(divergence), "expected {divergence}, got {error}");
  }
}
