// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replay partition admission, emission and cancellation against the interpreter.

extern crate fraktor_actor;

use std::{
  collections::BTreeMap,
  sync::{Arc, Mutex},
};

use fraktor_stream_kernel::{
  async_map::map_async_partitioned::{MapAsyncPartitionedStage, PartitionOrder},
  kernel::{
    attributes::Attributes,
    operators::FlowStage,
    stage::{CreateContext, MaterializationEnv},
  },
};
use fraktor_stream_testkit::testkit::async_time::AsyncTimeProbe;
use fraktor_stream_testkit::testkit::TestPromise;
use serde::Deserialize;

#[derive(Deserialize)]
struct Step {
  action: String,
  ordered: bool,
  started: Vec<usize>,
  output: Vec<usize>,
}

fn replay(steps: &[Step]) -> Option<(String, Vec<usize>, Vec<usize>)> {
  let starts = Arc::new(Mutex::new(Vec::new()));
  let log = starts.clone();
  let gates: Vec<TestPromise<Option<usize>>> = (0..3).map(|_| TestPromise::new()).collect();
  let work = gates.clone();
  let order = if steps[0].ordered { PartitionOrder::Ordered } else { PartitionOrder::Unordered };
  let stage = MapAsyncPartitionedStage::new(
    3,
    order,
    |i: &usize| Ok(*i == 1),
    move |i, _| {
      log.lock().unwrap().push(i);
      Ok(work[i - 1].future())
    },
  )
  .unwrap();
  let mut probe = AsyncTimeProbe::<usize, usize>::manual(|chain| {
    chain.via(|_, i, o, _| {
      let env = MaterializationEnv::empty();
      let attrs = Attributes::none();
      stage.create_logic_and_materialized_value(i, o, &CreateContext::new(&attrs, &env)).unwrap().0
    })
  });
  let mut output = Vec::new();
  for step in steps {
    match step.action.as_str() {
      | "initWith(true)" | "initWith(false)" => {
        probe.request(3);
      },
      | "submit" => {
        probe.send_next(1).send_next(2).send_next(3);
      },
      | "finishB" | "earlyStart" | "bypass" | "lateWake" | "emitAfterCancel" => gates[1].success(Some(2)),
      | "finishA" => gates[0].success(Some(1)),
      | "finishLast" => gates[2].success(Some(3)),
      | "cancel" => {
        probe.cancel().expect_cancellation();
      },
      | other => panic!("unknown action {other}"),
    }
    output.extend(probe.settle().received_elements());
    let actual = starts.lock().unwrap().clone();
    if actual != step.started || output != step.output {
      return Some((step.action.clone(), actual, output));
    }
  }
  None
}

#[test]
fn partitioned_runs_replay_on_interpreter() {
  let traces: BTreeMap<String, Vec<Step>> =
    serde_json::from_str(include_str!("map_async_partitioned_traces.json")).unwrap();
  assert_eq!(traces.len(), 3);
  for (name, steps) in traces {
    assert_eq!(replay(&steps), None, "{name}");
  }
}

#[test]
fn partitioned_rejects_early_release_bypass_and_late_output() {
  let traces: BTreeMap<String, Vec<Step>> =
    serde_json::from_str(include_str!("map_async_partitioned_bug_runs_traces.json")).unwrap();
  assert_eq!(traces.len(), 3);
  for (name, steps) in traces {
    let action = match name.as_str() {
      | "lateTest" => "emitAfterCancel",
      | "earlyTest" => "earlyStart",
      | "bypassTest" => "bypass",
      | _ => panic!("unknown mutant"),
    };
    assert_eq!(replay(&steps), Some((action.to_owned(), vec![1, 2], vec![])), "{name}");
  }
}
