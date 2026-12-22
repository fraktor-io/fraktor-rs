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

//! Port of `stream-tests/.../scaladsl/WithContextUsageSpec.scala` (#1893).
//!
//! The original's `commitOffsets` sink (`statefulMap` + `collect` into a `TestSink`) is test
//! code; here it is the same fold over the contexts the probe received.

extern crate fraktor_actor;

use std::{fmt::Debug, ops::RangeInclusive};

use fraktor_stream_kernel::{
  async_time::{FlowWithContext, SourceWithContext, StageTimerRegistry},
  kernel::error::StreamError,
};
use fraktor_stream_testkit::testkit::async_time::{AsyncTimeChain, AsyncTimeProbe};

#[derive(Debug, Clone, PartialEq)]
struct Record {
  key: String,
  value: String,
}

#[derive(Debug, Clone, PartialEq)]
struct CommittableMessage {
  record: Record,
  offset: i32,
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Offset(i32);

const UNINITIALIZED: Offset = Offset(-1);

#[derive(Debug, Clone, PartialEq)]
struct MultiRecord(Vec<Record>);

fn gen_input(range: RangeInclusive<i32>) -> Vec<CommittableMessage> {
  range
    .map(|ix| CommittableMessage { record: Record { key: format!("k{ix}"), value: format!("v{ix}") }, offset: ix })
    .collect()
}

fn create_source_with_context() -> SourceWithContext<CommittableMessage, Record, Offset> {
  SourceWithContext::as_source_with_context(|m: &CommittableMessage| Offset(m.offset)).map(|m| m.record)
}

fn stage<I: Send + 'static, O: Send + 'static, C: Send + 'static>(
  flow: FlowWithContext<I, O, C>,
) -> impl FnOnce(AsyncTimeChain) -> AsyncTimeChain {
  move |chain| {
    chain.via(move |_id, in_conn, out_conn, _registry: &StageTimerRegistry| flow.build_stage_logic(in_conn, out_conn))
  }
}

/// Runs the source to completion and returns its `(element, context)` pairs.
fn run<O: Debug + PartialEq + Send + 'static>(
  input: &[CommittableMessage],
  flow: FlowWithContext<CommittableMessage, O, Offset>,
) -> Vec<(O, Offset)> {
  let elements: Vec<Result<CommittableMessage, StreamError>> = input.iter().cloned().map(Ok).collect();
  let mut probe = AsyncTimeProbe::<CommittableMessage, (O, Offset)>::from_elements(elements, stage(flow));
  probe.request(u64::MAX / 2);
  let pairs = probe.received_elements();
  probe.expect_complete();
  pairs
}

/// `commitOffsets`: emits the previous context whenever the context changes.
fn commit_offsets(contexts: impl IntoIterator<Item = Offset>) -> Vec<Offset> {
  let mut previous = UNINITIALIZED;
  let mut committed = Vec::new();
  for context in contexts {
    if previous != UNINITIALIZED && context != previous {
      committed.push(previous);
    }
    previous = context;
  }
  committed
}

fn records(input: &[CommittableMessage]) -> Vec<Record> {
  input.iter().map(|m| m.record.clone()).collect()
}

fn offsets_except_last(range: RangeInclusive<i32>) -> Vec<Offset> {
  let mut offsets: Vec<Offset> = range.map(Offset).collect();
  offsets.pop();
  offsets
}

#[test]
fn context_propagation_used_for_committing_offsets_must_be_able_to_commit_on_offset_change() {
  let input = gen_input(0..=10);
  let pairs = run(&input, create_source_with_context().map(|r| Record { value: r.value + "1", ..r }));
  let expected: Vec<Record> = records(&input).into_iter().map(|r| Record { value: r.value + "1", ..r }).collect();
  assert_eq!(pairs.iter().map(|(e, _)| e.clone()).collect::<Vec<_>>(), expected);
  assert_eq!(commit_offsets(pairs.iter().map(|(_, c)| *c)), offsets_except_last(0..=10));
}

#[test]
fn context_propagation_used_for_committing_offsets_must_only_commit_filtered_offsets_on_offset_change() {
  let input = gen_input(0..=10);
  let keep = |r: &Record| r.key.ends_with('2');
  let pairs = run(&input, create_source_with_context().filter(keep));
  let expected_records: Vec<Record> = records(&input).into_iter().filter(keep).collect();
  let mut expected_offsets: Vec<Offset> = input.iter().filter(|m| keep(&m.record)).map(|m| Offset(m.offset)).collect();
  expected_offsets.pop();
  assert_eq!(pairs.iter().map(|(e, _)| e.clone()).collect::<Vec<_>>(), expected_records);
  assert_eq!(commit_offsets(pairs.iter().map(|(_, c)| *c)), expected_offsets);
}

#[test]
fn context_propagation_used_for_committing_offsets_must_only_commit_after_map_concat_on_offset_change() {
  let input = gen_input(0..=10);
  let pairs = run(&input, create_source_with_context().map_concat(|r: Record| vec![r.clone(), r.clone(), r]));
  let expected: Vec<Record> = records(&input).into_iter().flat_map(|r| vec![r.clone(), r.clone(), r]).collect();
  assert_eq!(pairs.iter().map(|(e, _)| e.clone()).collect::<Vec<_>>(), expected);
  assert_eq!(commit_offsets(pairs.iter().map(|(_, c)| *c)), offsets_except_last(0..=10));
}

#[test]
fn context_propagation_used_for_committing_offsets_must_commit_offsets_after_grouped_on_offset_change() {
  let input = gen_input(0..=10);
  let flow = create_source_with_context()
    .grouped(2)
    .map(MultiRecord)
    .map_context(|contexts: Vec<Offset>| *contexts.last().expect("non-empty group"));
  let pairs = run(&input, flow);
  let expected: Vec<MultiRecord> = records(&input).chunks(2).map(|chunk| MultiRecord(chunk.to_vec())).collect();
  let mut expected_offsets: Vec<Offset> =
    (0..=10).collect::<Vec<i32>>().chunks(2).map(|ixs| Offset(*ixs.last().expect("chunk"))).collect();
  expected_offsets.pop();
  assert_eq!(pairs.iter().map(|(e, _)| e.clone()).collect::<Vec<_>>(), expected);
  assert_eq!(commit_offsets(pairs.iter().map(|(_, c)| *c)), expected_offsets);
}

#[test]
fn context_propagation_used_for_committing_offsets_must_commit_offsets_after_map_concat_and_grouped_on_offset_change() {
  let input = gen_input(0..=10);
  let flow = create_source_with_context()
    .map_concat(|r: Record| vec![r.clone(), r.clone(), r])
    .grouped(2)
    .map(MultiRecord)
    .map_context(|contexts: Vec<Offset>| *contexts.last().expect("non-empty group"));
  let pairs = run(&input, flow);
  let expected: Vec<MultiRecord> = records(&input)
    .into_iter()
    .flat_map(|r| vec![r.clone(), r.clone(), r])
    .collect::<Vec<_>>()
    .chunks(2)
    .map(|chunk| MultiRecord(chunk.to_vec()))
    .collect();
  assert_eq!(pairs.iter().map(|(e, _)| e.clone()).collect::<Vec<_>>(), expected);
  assert_eq!(commit_offsets(pairs.iter().map(|(_, c)| *c)), offsets_except_last(0..=10));
}
