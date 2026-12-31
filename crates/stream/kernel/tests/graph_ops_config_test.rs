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

//! Configuration and supervision edges of the junction stages and `GraphDsl` (#1891).

extern crate fraktor_actor;

use std::{
  panic::panic_any,
  sync::{Arc, Mutex},
};

use fraktor_stream_domain::{graph_ops::GraphWiringError, supervision::SupervisionDirective};
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  graph_ops::{
    junction::{Broadcast, Interleave, JunctionConfigError, MergePreferred, MergePrioritized, Partition},
    zip_unzip::{latest_with::ZipLatestWith, ZipLatest, ZipN, ZipWithN},
    GraphDsl, GraphStage,
  },
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  traversal::NotUsed,
};

const LIMIT: usize = 1_000;

struct IdleSource;

impl OutHandler for IdleSource {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct SourceStage;

impl GraphStage for SourceStage {
  type Shape = Outlet<i64>;
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    _in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(Vec::new(), out_connections);
    logic.set_out_handler(0, Box::new(IdleSource));
    Ok((logic, NotUsed))
  }
}

struct CollectingSink {
  received: Arc<Mutex<Vec<i64>>>,
}

impl InHandler for CollectingSink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let value: i64 = cx.grab(InletId::new(0))?;
    self.received.lock().unwrap().push(value);
    cx.pull(InletId::new(0)).map_err(|error| StreamError::from_message(format!("{error:?}")))
  }
}

struct SinkStage {
  received: Arc<Mutex<Vec<i64>>>,
}

impl GraphStage for SinkStage {
  type Shape = Inlet<i64>;
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Inlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    _out_connections: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(in_connections, Vec::new());
    logic.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(|error| StreamError::from_message(format!("{error:?}"))));
    logic.set_in_handler(0, Box::new(CollectingSink { received: self.received.clone() }));
    Ok((logic, NotUsed))
  }
}

#[test]
fn broadcast_rejects_an_out_of_range_non_eager_index_before_allocating() {
  let rejected = Broadcast::<i64>::with_non_eager_cancel_outputs(usize::MAX, true, &[usize::MAX]).err();
  assert!(matches!(rejected, Some(JunctionConfigError::TooManyPorts(_))));
  let rejected = Broadcast::<i64>::with_non_eager_cancel_outputs(2, true, &[2]).err();
  assert_eq!(rejected, Some(JunctionConfigError::NonEagerOutputOutOfRange(2)));
}

#[test]
fn merge_prioritized_rejects_priorities_whose_sum_overflows() {
  assert_eq!(MergePrioritized::<i64>::new(&[u64::MAX, 1], false).err(), Some(JunctionConfigError::PrioritySumOverflow));
  assert!(MergePrioritized::<i64>::new(&[1 << 62, 1 << 63], false).is_ok());
}

#[test]
fn interleave_rejects_counts_beyond_its_cursor() {
  let too_long = usize::try_from(u64::from(u32::MAX) + 1).unwrap();
  assert_eq!(
    Interleave::<i64>::new(2, too_long, false).err(),
    Some(JunctionConfigError::SegmentSizeTooLarge(too_long))
  );
  assert_eq!(Interleave::<i64>::new(too_long, 1, false).err(), Some(JunctionConfigError::TooManyPorts(too_long)));
}

/// `UniformFanInShape(0)` is a shape of Pekko too (`UniformFanInShape.scala:29-45`).
#[test]
fn zip_n_accepts_no_input_and_rejects_more_than_its_counter_holds() {
  assert_eq!(ZipN::<i64>::new(0).unwrap().inlet_count(), 0);
  assert_eq!(ZipWithN::new(0, |row: Vec<i64>| row.len()).unwrap().inlet_count(), 0);
  let too_many = usize::try_from(u64::from(u32::MAX) + 1).unwrap();
  let rejected = Some(JunctionConfigError::TooManyPorts(too_many));
  assert_eq!(ZipN::<i64>::new(too_many).err(), rejected);
  assert_eq!(ZipWithN::new(too_many, |row: Vec<i64>| row.len()).err(), rejected);
}

/// `UniformFanInShape(n)` names the ports (`UniformFanInShape.scala:32-34`).
#[test]
fn zip_n_names_its_ports_after_the_shape() {
  let zip = ZipN::<i64>::new(2).unwrap();
  assert_eq!(zip.inlet_name(1).to_string(), "UniformFanIn.in1");
  assert_eq!(zip.outlet_name(0).to_string(), "UniformFanIn.out");
}

/// `FanInShapeN("ZipLatestWithN")` names the ports, also those of `ZipLatest`, which is a `ZipLatestWith2`
/// (`ZipLatestWithApply.scala.template:46-52`, `Graph.scala:1140`).
#[test]
fn zip_latest_with_names_its_ports_after_the_number_of_inputs() {
  let sum = ZipLatestWith::new(|(a, b, c): (i64, i64, i64)| a + b + c, true);
  assert_eq!(sum.inlet_name(2).to_string(), "ZipLatestWith3.in2");
  assert_eq!(sum.outlet_name(0).to_string(), "ZipLatestWith3.out");
  let pair = ZipLatest::<i64, i64>::new(true);
  assert_eq!(pair.inlet_name(1).to_string(), "ZipLatestWith2.in1");
  assert_eq!(pair.outlet_name(0).to_string(), "ZipLatestWith2.out");
}

#[test]
fn the_arrows_reach_a_fan_in_that_changes_the_element_type() {
  let mut b = GraphDsl::new();
  let sources = [b.add(SourceStage), b.add(SourceStage), b.add(SourceStage)];
  let rows = b.add(ZipN::<i64>::new(2).unwrap());
  let outer = b.add(ZipN::<Vec<i64>>::new(1).unwrap());
  b.to(outer.in_port(0)).from_fan_in(&rows).unwrap().from(sources[0]).unwrap();
  assert_eq!(b.from(sources[1]).to_fan_in(&rows).unwrap(), rows.in_port(1));
  let error = b.connect_to_fan_in(sources[2], &rows).unwrap_err();
  assert!(matches!(error, GraphWiringError::NoFreeInlet(_)), "{error}");
}

/// A detacher in front of an inlet takes an element ahead of the row (`GraphStages.scala:538-548`).
#[test]
fn detached_inputs_reach_a_fan_in_that_changes_the_element_type() {
  let received = Arc::new(Mutex::new(Vec::new()));
  let mut b = GraphDsl::new();
  let sources = [b.add(SourceStage), b.add(SourceStage)];
  let rows = b.add_with_detached_inputs(ZipN::<i64>::new(2).unwrap()).unwrap();
  let digits = ZipWithN::new(1, |row: Vec<Vec<i64>>| row[0][0] * 10 + row[0][1]).unwrap();
  let numbers = b.add_with_detached_inputs(digits).unwrap();
  let sink = b.add(SinkStage { received: received.clone() });
  for source in sources {
    b.connect_to_fan_in(source, &rows).unwrap();
  }
  b.connect_to_fan_in(rows.outlet(), &numbers).unwrap();
  b.connect(numbers.outlet(), sink).unwrap();
  let (mut interpreter, _) = b.build_closed().unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  interpreter.init();
  interpreter.execute(LIMIT);
  for (input, value) in [(0, 1_i64), (0, 2), (1, 3), (1, 4)] {
    interpreter
      .with_stage_context(sources[input].stage(), |cx| cx.push(OutletId::new(0), value))
      .expect("source running")
      .expect("the detacher pulled the source");
    interpreter.execute(LIMIT);
  }
  assert_eq!(*received.lock().unwrap(), vec![13, 24]);
}

#[test]
fn partition_passes_a_partitioner_panic_to_the_supervision_decider() {
  let received = Arc::new(Mutex::new(Vec::new()));
  let mut b = GraphDsl::new();
  let source = b.add(SourceStage);
  let partition = b.add(
    Partition::new(1, |value: &i64| {
      assert!(*value != 2, "partitioner panics on 2");
      0
    })
    .unwrap()
    .with_supervision_decider(SupervisionDecider::resuming()),
  );
  let sink = b.add(SinkStage { received: received.clone() });
  b.connect(source, partition.inlet()).unwrap();
  b.connect(partition.out(0), sink).unwrap();
  let (mut interpreter, _) = b.build_closed().unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  interpreter.init();
  interpreter.execute(LIMIT);
  for value in 1_i64..=3 {
    interpreter
      .with_stage_context(source.stage(), |cx| cx.push(OutletId::new(0), value))
      .expect("source running")
      .expect("partition pulled the source");
    interpreter.execute(LIMIT);
  }
  assert_eq!(*received.lock().unwrap(), vec![1, 3], "Resume drops the element whose partitioner panicked");
}

/// The decider gets the very error that the partitioner has thrown (`Graph.scala:897-903`, #3834).
#[test]
fn partition_passes_the_thrown_error_to_the_supervision_decider_as_it_is() {
  let thrown = StreamError::from_message("thrown");
  let asked = Arc::new(Mutex::new(Vec::new()));
  let (error, seen) = (thrown.clone(), asked.clone());
  let mut b = GraphDsl::new();
  let source = b.add(SourceStage);
  let partition = b.add(Partition::new(1, move |_: &i64| panic_any(error.clone())).unwrap().with_supervision_decider(
    SupervisionDecider::new(move |error| {
      seen.lock().unwrap().push(error.clone());
      SupervisionDirective::Resume
    }),
  ));
  let sink = b.add(SinkStage { received: Arc::default() });
  b.connect(source, partition.inlet()).unwrap();
  b.connect(partition.out(0), sink).unwrap();
  let (mut interpreter, _) = b.build_closed().unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  interpreter.init();
  interpreter.execute(LIMIT);
  interpreter
    .with_stage_context(source.stage(), |cx| cx.push(OutletId::new(0), 1_i64))
    .expect("source running")
    .expect("partition pulled the source");
  interpreter.execute(LIMIT);
  let asked = asked.lock().unwrap();
  assert_eq!(asked.len(), 1, "one failure: {asked:?}");
  assert!(asked[0].same_instance(&thrown), "expected the thrown instance, got {:?}", asked[0]);
}

#[test]
fn build_partial_rejects_an_exposed_port_that_is_also_wired() {
  let received = Arc::new(Mutex::new(Vec::new()));
  let mut b = GraphDsl::new();
  let source = b.add(SourceStage);
  let sink = b.add(SinkStage { received });
  b.connect(source, sink).unwrap();
  let root = b.not_used();
  let error = b.build_partial(source, root).err().unwrap();
  assert_eq!(error.to_string(), "[Source.out] is already connected");
}

/// The secondary inlets have a number even if there is only one (`UniformFanInShape.scala`, `Graph.scala:191-198`).
#[test]
fn merge_preferred_names_its_ports_as_pekko_does() {
  let names = |secondary_ports: usize| {
    let merge = MergePreferred::<i64>::new(secondary_ports, false).unwrap();
    let inlets: Vec<String> = (0..merge.inlet_count()).map(|port| merge.inlet_name(port).to_string()).collect();
    (inlets.join(" "), merge.outlet_name(0).to_string())
  };
  let out = || "MergePreferred.out".to_string();
  assert_eq!(names(1), ("MergePreferred.in0 MergePreferred.preferred".to_string(), out()));
  assert_eq!(names(2), ("MergePreferred.in0 MergePreferred.in1 MergePreferred.preferred".to_string(), out()));
}
