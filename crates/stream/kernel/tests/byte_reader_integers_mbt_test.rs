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

//! Replay ByteReader integer reads across every split of each input prefix.

extern crate fraktor_actor;

use std::collections::BTreeMap;

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel::kernel::io::ByteReader;
use serde::Deserialize;

const INPUT: [u8; 10] = [128, 1, 2, 3, 4, 5, 6, 255, 8, 9];

#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct State {
  offset: usize,
  rest: Vec<u8>,
  ok: bool,
  little: bool,
  value: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
  action: String,
  st: State,
}

fn replay(json: &str) -> Result<(), String> {
  let runs: BTreeMap<String, Vec<Step>> = serde_json::from_str(json).expect("integer traces");
  if runs.is_empty() {
    return Err("missing ByteReader runs".into());
  }
  for (name, steps) in runs {
    let first = &steps[0].action;
    let length = match first.as_str() {
      | "init" => INPUT.len(),
      | action => action
        .strip_prefix("prefix(")
        .and_then(|n| n.strip_suffix(')'))
        .expect("prefix action")
        .parse()
        .expect("length"),
    };
    for split in 0..=length {
      let left = ByteString::from_array(&INPUT, 0, split);
      let right = ByteString::from_array(&INPUT, split, length - split);
      let mut reader = ByteReader::new(left.concat(&right));
      for (index, step) in steps.iter().enumerate() {
        let result = match step.action.as_str() {
          | _ if index == 0 => None,
          | "shortBE" => reader.read_short_be().map(i64::from).ok(),
          | "intBE" => reader.read_int_be().map(i64::from).ok(),
          | "longBE" => reader.read_long_be().ok(),
          | "longLE" => reader.read_long_le().ok(),
          | other => panic!("unexpected action {other}"),
        };
        let actual = State {
          offset: reader.current_offset(),
          rest: reader.remaining_data().to_vec(),
          ok: result.is_some(),
          little: step.action == "longLE",
          value: result.unwrap_or_default(),
        };
        if actual != step.st {
          return Err(format!(
            "{name} split {split} step {index} {} expected {:?}, got {actual:?}",
            step.action, step.st
          ));
        }
      }
    }
  }
  Ok(())
}

#[test]
fn replay_integer_reads() {
  replay(include_str!("byte_reader_integers_traces.json")).unwrap();
}

#[test]
fn reject_integer_mutants() {
  let order = replay(include_str!("byte_reader_integers_wrong_order_traces.json")).unwrap_err();
  assert!(order.starts_with("mixedTest split 0 step 2 longLE "), "{order}");
  let advance = replay(include_str!("byte_reader_integers_short_advance_traces.json")).unwrap_err();
  assert!(advance.starts_with("prefix7Test split 0 step 1 longBE "), "{advance}");
}
