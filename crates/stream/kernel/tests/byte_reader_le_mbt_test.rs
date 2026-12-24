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

//! Replay ByteReader reads across every split of the initial ByteString.

extern crate fraktor_actor;

use std::collections::BTreeMap;

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel::kernel::io::ByteReader;
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
  action: String,
  offset: usize,
  unread: Vec<u8>,
  result: Vec<i64>,
}

fn replay(steps: &[Step], split: usize) -> Result<(), (usize, &str, &'static str)> {
  let input = &steps[0].unread;
  let left = ByteString::from_array(input, 0, split);
  let right = ByteString::from_array(input, split, input.len() - split);
  let mut reader = ByteReader::new(left.concat(&right));
  for (index, step) in steps.iter().enumerate() {
    let action = step.action.as_str();
    let result = match action {
      | "init" if index == 0 => None,
      | "readByte" => reader.read_byte().ok().map(i64::from),
      | "readShortLe" => reader.read_short_le().ok().map(i64::from),
      | "readIntLe" | "bugReadIntLe" => reader.read_int_le().ok().map(i64::from),
      | _ => panic!("unexpected action {action} at step {index}"),
    };
    if result.as_slice() != step.result {
      return Err((index, action, "result"));
    }
    if reader.current_offset() != step.offset {
      return Err((index, action, "offset"));
    }
    if reader.remaining_data().to_vec() != step.unread || reader.remaining_size() != step.unread.len() {
      return Err((index, action, "unread"));
    }
  }
  Ok(())
}

fn traces(json: &str) -> BTreeMap<String, Vec<Step>> {
  serde_json::from_str(json).expect("Quint ByteReader traces")
}

#[test]
fn replay_byte_reader_le() {
  let runs = traces(include_str!("byte_reader_le_traces.json"));
  for name in ["signedTrailerTest", "partialReadsTest", "exactShortTest"] {
    let steps = &runs[name];
    for split in 0..=steps[0].unread.len() {
      assert_eq!(replay(steps, split), Ok(()), "{name} split {split}");
    }
  }
}

#[test]
fn reject_byte_reader_le_mutants() {
  let swapped = traces(include_str!("byte_reader_le_swapped_short_traces.json"));
  let unsigned = traces(include_str!("byte_reader_le_unsigned_int_traces.json"));
  let advanced = traces(include_str!("byte_reader_le_advance_on_short_input_traces.json"));
  assert_eq!(replay(&swapped["signedTrailerTest"], 2), Err((2, "readShortLe", "result")));
  assert_eq!(replay(&unsigned["signedTrailerTest"], 5), Err((3, "readIntLe", "result")));
  assert_eq!(replay(&advanced["bugAdvanceOnShortInputTest"], 4), Err((2, "bugReadIntLe", "offset")));
}
