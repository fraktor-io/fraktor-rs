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

//! Pekko v2.0.0 stream-typed-tests MapAsyncPartitionedSpec.

extern crate fraktor_actor;

use std::{
  future::{pending, ready},
  ops::RangeInclusive,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_kernel::kernel::{
  async_map::map_async_partitioned::{
    MapAsyncPartitionedStage,
    PartitionOrder::{self, Ordered, Unordered},
  },
  async_time::{FlowWithContext, SourceWithContext},
  attributes::Attributes,
  dsl::Flow,
  error::StreamError,
  flow_control::{KillSwitch, KillSwitches},
  graph_ops::{junction::Concat, GraphDsl, TypedFlow},
  io::IllegalArgumentError,
  operators::FlowStage,
  shape::{InletId, OutletId},
  stage::{CreateContext, MaterializationEnv},
  supervision::SupervisionDecider,
};
use fraktor_stream_testkit::testkit::async_time::AsyncTimeProbe;
use fraktor_stream_testkit::testkit::graph::InterpreterTestEvent;
use fraktor_stream_testkit::testkit::graph::{GraphSinkProbe, GraphSourceProbe};
use fraktor_stream_testkit::testkit::{DispatchedFuture, LinearStreamProbe, TestPromise};

fn parallel(order: PartitionOrder, keys: [usize; 5], completion: [usize; 5], expected: [usize; 5]) {
  let gates: Vec<_> = (0..5).map(|_| TestPromise::new()).collect();
  let work = gates.clone();
  let starts = Arc::new(Mutex::new(Vec::new()));
  let log = starts.clone();
  let stage = MapAsyncPartitionedStage::new(
    2,
    order,
    move |i: &usize| Ok(keys[*i]),
    move |i, k| {
      assert_eq!(keys[i], k);
      log.lock().unwrap().push(i);
      Ok(work[i].future())
    },
  )
  .unwrap();
  let mut probe = LinearStreamProbe::<usize, usize>::from_elements((0..5).collect(), vec![Arc::new(stage)]);
  probe.request(5);
  assert_eq!(*starts.lock().unwrap(), [0, 1]);
  for i in completion {
    assert!(starts.lock().unwrap().contains(&i));
    gates[i].success(Some(i));
    probe.run_async_inputs();
  }
  probe.expect_next_n(expected).expect_complete();
  assert_eq!(*starts.lock().unwrap(), [0, 1, 2, 3, 4]);
}

fn sequences(order: PartitionOrder, widths: RangeInclusive<i32>, delayed: bool) {
  for width in widths {
    for count in 1..=100 {
      let partitions = (count + width) % 8 + 1;
      let elements: Vec<i32> = (0..count).collect();
      let key = move |i: i32| ((i * 37 + count) ^ (i / 3)) % partitions;
      let gates: Vec<_> = elements.iter().map(|_| TestPromise::new()).collect();
      let work = gates.clone();
      let stage = MapAsyncPartitionedStage::new(
        width,
        order,
        move |i: &i32| Ok(key(*i)),
        move |i, k| {
          let future = work[usize::try_from(i).unwrap()].future();
          Ok(async move {
            if delayed {
              future.await
            } else {
              DispatchedFuture::successful(Some((k, i))).await
            }
          })
        },
      )
      .unwrap();
      let mut probe = LinearStreamProbe::<i32, (i32, i32)>::from_elements(elements.clone(), vec![Arc::new(stage)]);
      probe.request(101);
      if delayed {
        for (i, gate) in elements.iter().zip(gates).rev() {
          gate.success(Some((key(*i), *i)));
          probe.run_async_inputs();
        }
      }
      let actual = probe.run_to_seq().unwrap();
      let expected: Vec<_> = elements.iter().map(|&i| (key(i), i)).collect();
      assert!(
        matches_sequence(order, partitions, &expected, &actual),
        "{order:?} width={width}, expected={expected:?}, actual={actual:?}"
      );
    }
  }
}

fn same_partition_sequences(partitions: i32, expected: &[(i32, i32)], actual: &[(i32, i32)]) -> bool {
  expected.len() == actual.len()
    && (0..partitions)
      .all(|k| expected.iter().filter(|p| p.0 == k).map(|p| p.1).eq(actual.iter().filter(|p| p.0 == k).map(|p| p.1)))
}

fn matches_sequence(order: PartitionOrder, partitions: i32, expected: &[(i32, i32)], actual: &[(i32, i32)]) -> bool {
  same_partition_sequences(partitions, expected, actual)
    && (order == Unordered || expected.iter().map(|p| p.1).eq(actual.iter().map(|p| p.1)))
}

#[test]
fn only_unordered_accepts_a_cross_key_swap() {
  let input = [(0, 0), (1, 1), (0, 2), (1, 3)];
  let mut swapped = input;
  swapped.swap(1, 2);
  assert!(same_partition_sequences(2, &input, &swapped));
  assert!(!matches_sequence(Ordered, 2, &input, &swapped));
  assert!(matches_sequence(Unordered, 2, &input, &swapped));

  let mut reversed_key = input;
  reversed_key.swap(0, 2);
  assert!(!matches_sequence(Unordered, 2, &input, &reversed_key));
}

fn shutdown(order: PartitionOrder) {
  let stage =
    MapAsyncPartitionedStage::new(6, order, |i: &i32| Ok(i % 6), |i, k| Ok(DispatchedFuture::successful(Some((k, i)))))
      .unwrap();
  let switch = KillSwitches::shared("partitioned");
  let mut probe = AsyncTimeProbe::<i32, (i32, i32)>::manual(|chain| {
    let env = MaterializationEnv::empty();
    let attrs = Attributes::none();
    let cx = CreateContext::new(&attrs, &env);
    chain
      .via(|_, i, o, _| stage.create_logic_and_materialized_value(i, o, &cx).unwrap().0)
      .via(|_, i, o, _| switch.flow::<(i32, i32)>().create_logic_and_materialized_value(i, o, &cx).unwrap().0)
  });
  probe.request(100);
  for i in 0..60 {
    probe.send_next(i).expect_next((i % 6, i));
  }
  switch.shutdown();
  probe.settle().expect_cancellation().expect_complete();
}

fn failure(order: PartitionOrder) {
  let stage = MapAsyncPartitionedStage::new(
    4,
    order,
    |i: &i32| Ok(i % 8),
    |i, _| {
      Ok(if i == 23 {
        DispatchedFuture::failed(StreamError::from_message("Ignore it"))
      } else {
        DispatchedFuture::successful(Some(i))
      })
    },
  )
  .unwrap();
  let mut probe = LinearStreamProbe::<i32, i32>::from_elements((0..100).collect(), vec![Arc::new(stage)]);
  assert_eq!(probe.run_to_seq().unwrap_err().to_string(), "Ignore it");
}

fn nulls(order: PartitionOrder) {
  let stage =
    MapAsyncPartitionedStage::new(2, order, |i: &i32| Ok(i % 2), |i, _| Ok(ready(Ok((i != 3).then_some(i))))).unwrap();
  let mut probe = LinearStreamProbe::<i32, i32>::from_elements(vec![1, 2, 3], vec![Arc::new(stage)]);
  assert_eq!(probe.run_to_seq().unwrap(), [1, 2]);
}

fn invalid(order: PartitionOrder) {
  for parallelism in [0, -1, i32::MIN] {
    let error = MapAsyncPartitionedStage::new(parallelism, order, |i: &i32| Ok(*i), |i, _| Ok(ready(Ok(Some(i)))))
      .map(drop)
      .unwrap_err();
    let cause = error.downcast_ref::<IllegalArgumentError>().expect("an IllegalArgumentError was expected");
    assert_eq!(cause.to_string(), "requirement failed: parallelism must be at least 1");
  }
}

fn single() -> MapAsyncPartitionedStage<i32, i32, i32> {
  MapAsyncPartitionedStage::new(1, Ordered, |i: &i32| Ok(*i), |_, k| Ok(ready(Ok(Some(k / 3))))).unwrap()
}

#[test]
fn applicable_to_source() {
  let mut probe = LinearStreamProbe::<i32, i32>::from_elements(vec![3], vec![Arc::new(single())]);
  assert_eq!(probe.run_to_seq().unwrap(), [1]);
}

#[test]
fn applicable_to_flow() {
  let (mut probe, _) = LinearStreamProbe::<i32, i32>::manual_flow(&single(), &Attributes::none());
  probe.request(1).send_next(3).send_complete().expect_next(1).expect_complete();
}

type Pair = (i32, &'static str);
fn context(flow: FlowWithContext<Pair, i32, &'static str>) {
  let stage =
    MapAsyncPartitionedStage::new(1, Ordered, |p: &Pair| Ok(p.0), |(_, c), k| Ok(ready(Ok(Some((k / 3, c)))))).unwrap();
  let mut probe = AsyncTimeProbe::<Pair, Pair>::from_elements_via(vec![Ok((3, "A"))], &flow.as_flow().via_stage(stage));
  probe.request_next((1, "A")).expect_complete();
}

#[test]
fn applicable_to_source_with_context() {
  context(SourceWithContext::identity());
}
#[test]
fn applicable_to_flow_with_context() {
  context(FlowWithContext::from_tuples(Flow::from_function(|p| p)));
}

fn junction(order: PartitionOrder) {
  let events = Arc::new(Mutex::new(DropOneByOne(Vec::new())));
  let mut b = GraphDsl::new();
  let junction = b.add(Concat::<(i32, i32)>::new(2).unwrap());
  let stage = b.add(TypedFlow::new(
    MapAsyncPartitionedStage::new(1, order, |_: &(i32, i32)| Ok(1), |p, _| Ok(ready(Ok(Some(p))))).unwrap(),
  ));
  let sink = b.add(GraphSinkProbe::<(i32, i32)>::new("sink", events.clone()));
  b.connect(junction.outlet(), stage.inlet()).unwrap();
  b.connect(stage.outlet(), sink).unwrap();
  let sources = [0, 1].map(|index| {
    let source = b.add(GraphSourceProbe::new("src", events.clone()));
    b.connect(source, junction.in_port(index)).unwrap();
    source
  });
  let (mut interpreter, _) = b.build_closed().unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  interpreter.init();
  interpreter.execute(1000);
  for (source, n) in sources.into_iter().zip([1_i32, 2]) {
    interpreter.with_stage_context(sink.stage(), |cx| cx.pull(InletId::new(0)).unwrap());
    interpreter.execute(1000);
    interpreter.with_stage_context(source.stage(), |cx| {
      cx.push(OutletId::new(0), (n, n)).unwrap();
      cx.complete_stage();
    });
    interpreter.execute(1000);
  }
  let seen = events.lock().unwrap();
  let outputs: Vec<_> = seen
    .iter()
    .filter_map(|e| if let InterpreterTestEvent::OnNext(_, s) = e { Some(s.as_str()) } else { None })
    .collect();
  assert_eq!(outputs, ["(1, 1)", "(2, 2)"]);
  assert!(seen.contains(&InterpreterTestEvent::OnComplete("sink".into())));
}

#[test]
fn ordered_parallel_by_partition() {
  parallel(Ordered, [1, 2, 1, 1, 2], [1, 0, 2, 3, 4], [0, 1, 2, 3, 4]);
}

#[test]
fn ordered_async_partition_order() {
  sequences(Ordered, 2..=8, false);
}

#[test]
fn ordered_sequential_partition_order() {
  sequences(Ordered, 1..=1, false);
}

#[test]
fn ordered_blocked_partition_order() {
  sequences(Ordered, 2..=8, true);
}

#[test]
fn ordered_kill_switch() {
  shutdown(Ordered);
}

#[test]
fn ordered_failed_operation() {
  failure(Ordered);
}

#[test]
fn ordered_nulls() {
  nulls(Ordered);
}

#[test]
fn ordered_invalid_parallelism() {
  invalid(Ordered);
}

#[test]
fn ordered_junction_outlet() {
  junction(Ordered);
}

#[test]
fn unordered_parallel_by_partition() {
  parallel(Unordered, [1, 2, 1, 2, 1], [1, 0, 2, 3, 4], [1, 0, 2, 3, 4]);
}

#[test]
fn unordered_async_partition_order() {
  sequences(Unordered, 2..=8, false);
}

#[test]
fn unordered_sequential_partition_order() {
  sequences(Unordered, 1..=1, false);
}

#[test]
fn unordered_blocked_partition_order() {
  sequences(Unordered, 2..=8, true);
}

#[test]
fn unordered_kill_switch() {
  shutdown(Unordered);
}

#[test]
fn unordered_failed_operation() {
  failure(Unordered);
}

#[test]
fn unordered_nulls() {
  nulls(Unordered);
}

#[test]
fn unordered_invalid_parallelism() {
  invalid(Unordered);
}

#[test]
fn unordered_junction_outlet() {
  junction(Unordered);
}

#[test]
fn cancellation_releases_running_and_queued_elements() {
  let stage = MapAsyncPartitionedStage::new(
    2,
    Ordered,
    |_: &Arc<i32>| Ok(0),
    |value, _| {
      Ok(async move {
        pending::<()>().await;
        Ok(Some(value))
      })
    },
  )
  .unwrap();
  let mut probe = LinearStreamProbe::<Arc<i32>, Arc<i32>>::manual(vec![Arc::new(stage)], &Attributes::none());
  let element = Arc::new(7);
  let retained = Arc::downgrade(&element);
  probe.request(1).send_next(element.clone()).send_next(element);
  assert_eq!(retained.strong_count(), 2);
  probe.cancel(None);
  assert!(retained.upgrade().is_none());
}

#[test]
fn resume_drops_failed_partition_mapper_and_future() {
  for order in [Ordered, Unordered] {
    let stage = MapAsyncPartitionedStage::new(
      4,
      order,
      |i: &i32| {
        if *i == 1 {
          Err(StreamError::from_message("partition"))
        } else {
          Ok(0)
        }
      },
      |i, _| match i {
        | 2 => Err(StreamError::from_message("mapper")),
        | 3 => Ok(DispatchedFuture::failed(StreamError::from_message("future"))),
        | _ => Ok(DispatchedFuture::successful(Some(i))),
      },
    )
    .unwrap();
    let attrs = Attributes::supervision_strategy(SupervisionDecider::resuming());
    let (mut probe, _) = LinearStreamProbe::<i32, i32>::scripted_flow((1..=5).map(Ok).collect(), &stage, &attrs);
    assert_eq!(probe.run_to_seq().unwrap(), [4, 5]);
  }
}

fn only_busy_key_waits(order: PartitionOrder) {
  let gates: [TestPromise<Option<usize>>; 3] = [TestPromise::new(), TestPromise::new(), TestPromise::new()];
  let work = gates.clone();
  let starts = Arc::new(Mutex::new(Vec::new()));
  let log = starts.clone();
  let stage = MapAsyncPartitionedStage::new(
    4,
    order,
    |i: &usize| Ok(['A', 'A', 'B'][*i]),
    move |i, key| {
      log.lock().unwrap().push((key, i));
      Ok(work[i].future())
    },
  )
  .unwrap();
  let mut probe = LinearStreamProbe::<usize, usize>::manual(vec![Arc::new(stage)], &Attributes::none());
  probe.request(3).send_next(0).send_next(1);
  assert_eq!(*starts.lock().unwrap(), [('A', 0)]);
  probe.send_next(2).send_complete();
  assert_eq!(*starts.lock().unwrap(), [('A', 0), ('B', 2)]);
  gates[2].success(Some(2));
  match order {
    | Ordered => probe.expect_no_message(),
    | Unordered => probe.expect_next(2),
  };
  assert_eq!(*starts.lock().unwrap(), [('A', 0), ('B', 2)]);
  gates[0].success(Some(0));
  probe.expect_next(0);
  assert_eq!(*starts.lock().unwrap(), [('A', 0), ('B', 2), ('A', 1)]);
  gates[1].success(Some(1));
  probe.expect_next(1);
  if order == Ordered {
    probe.expect_next(2);
  }
  probe.expect_complete();
}

#[test]
fn ordered_only_busy_key_waits() {
  only_busy_key_waits(Ordered);
}

#[test]
fn unordered_only_busy_key_waits() {
  only_busy_key_waits(Unordered);
}

#[test]
fn one_request_drains_two_pairs_with_parallelism_one() {
  for order in [Ordered, Unordered] {
    let stage =
      MapAsyncPartitionedStage::new(1, order, |_: &(i32, i32)| Ok(1), |pair, _| Ok(ready(Ok(Some(pair))))).unwrap();
    let pairs = [(1, 1), (2, 2)];
    let mut probe = LinearStreamProbe::<(i32, i32), (i32, i32)>::from_elements(pairs.to_vec(), vec![Arc::new(stage)]);
    probe.request(2).expect_next_n(pairs).expect_complete();
  }
}

#[test]
fn unordered_none_behind_buffered_some_releases_partition_without_demand() {
  let gates: [TestPromise<Option<usize>>; 4] =
    [TestPromise::new(), TestPromise::new(), TestPromise::new(), TestPromise::new()];
  let work = gates.clone();
  let starts = Arc::new(Mutex::new(Vec::new()));
  let log = starts.clone();
  let stage = MapAsyncPartitionedStage::new(
    4,
    Unordered,
    |i: &usize| Ok(['A', 'B', 'C', 'C'][*i]),
    move |i, key| {
      log.lock().unwrap().push((key, i));
      Ok(work[i].future())
    },
  )
  .unwrap();
  let mut probe = LinearStreamProbe::<usize, usize>::manual(vec![Arc::new(stage)], &Attributes::none());
  probe.request(1).send_next(0).send_next(1).send_next(2).send_next(3).send_complete();
  assert_eq!(*starts.lock().unwrap(), [('A', 0), ('B', 1), ('C', 2)]);

  gates[0].success(Some(0));
  probe.expect_next(0);

  gates[1].success(Some(1));
  probe.expect_no_message();

  gates[2].success(None);
  probe.expect_no_message();
  assert_eq!(*starts.lock().unwrap(), [('A', 0), ('B', 1), ('C', 2), ('C', 3)]);

  gates[3].success(Some(3));
  probe.request(2).expect_next_n([1, 3]).expect_complete();
}
