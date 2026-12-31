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

//! Regression tests for #2575: panics in user code of `ScanAsyncStage`,
//! `MapAsyncPartitionedStage`, `GroupByStage`, `SplitStage`, plus resumed-panic logging
//! and restarting supervision for `MapAsyncStage` and `MapAsyncUnorderedStage`.

extern crate fraktor_actor;

#[expect(dead_code, reason = "shared test support modules expose helpers used by sibling specs")]
mod support {
  mod log_probe;
  mod test_system;
  mod test_time;

  pub(super) use log_probe::LogProbe;
  pub(super) use test_system::TestSystem;
}

use std::{
  future::{poll_fn, ready, Future},
  mem,
  panic::panic_any,
  pin::Pin,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  task::{Context, Poll, Waker},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::logging::{LogClass, LogLevel, LogPublisher};
use fraktor_stream_domain::supervision::SupervisionDirective;
use fraktor_stream_kernel::kernel::{
  async_map::{
    map_async::MapAsyncStage,
    map_async_partitioned::{MapAsyncPartitionedStage, PartitionOrder},
    map_async_unordered::MapAsyncUnorderedStage,
    ScanAsyncStage,
  },
  async_time::{ManualClock, SharedClock, StageTimerRegistry},
  attributes::{Attributes, SubscriptionTimeoutAttribute, SubscriptionTimeoutMode, SupervisionStrategyAttribute},
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::{AccumulateStage, FlowStage, MapStage, SourceStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  substream::{source::SubSource, GroupByStage, SplitStage},
  supervision::SupervisionDecider,
};
use support::{LogProbe, TestSystem};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

struct VecSource<T>(Vec<T>);

impl<T: Send + 'static> OutHandler for VecSource<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.0.is_empty() {
      cx.complete(OUT);
    } else {
      let next = self.0.remove(0);
      cx.push(OUT, next).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }
}

struct CollectState<T> {
  items: Vec<T>,
  completed: bool,
  failed: Option<StreamError>,
}

impl<T> Default for CollectState<T> {
  fn default() -> Self {
    Self { items: Vec::new(), completed: false, failed: None }
  }
}

struct CollectSink<T>(Arc<Mutex<CollectState<T>>>);

impl<T: Send + 'static> InHandler for CollectSink<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let item = cx.grab::<T>(IN)?;
    self.0.lock().unwrap().items.push(item);
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().completed = true;
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.lock().unwrap().failed = Some(error);
    Ok(())
  }
}

fn run_flow<T: Send + 'static, O: Send + 'static>(inputs: Vec<T>, stage: StageLogic) -> CollectState<O> {
  let mut source = StageLogic::new(vec![], vec![0]);
  source.set_out_handler(0, Box::new(VecSource(inputs)));
  let state: Arc<Mutex<CollectState<O>>> = Arc::default();
  let mut sink = StageLogic::new(vec![1], vec![]);
  sink.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
  sink.set_in_handler(0, Box::new(CollectSink(state.clone())));
  let mut graph = GraphInterpreter::new(
    vec![source, stage, sink],
    vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
  );
  graph.init();
  graph.execute(1000);
  while !graph.async_inputs().is_empty() {
    graph.run_async_inputs(32, 1000);
  }
  graph.execute(1000);
  let mut guard = state.lock().unwrap();
  mem::take(&mut *guard)
}

#[test]
fn scan_async_resumes_panic_in_fn_and_future_and_stops_with_stopping_decider() {
  // Panic in function with resuming decider: element 2 dropped, 1 and 3 arrive.
  let stage = ScanAsyncStage::new(0_i32, |acc, elem: i32| {
    assert_ne!(elem, 2, "scan fn panic");
    Ok(ready(Ok(acc + elem)))
  })
  .with_supervision_decider(SupervisionDecider::resuming())
  .build_stage_logic(0, 1);
  let out: CollectState<i32> = run_flow(vec![1, 2, 3], stage);
  assert!(out.completed);
  assert_eq!(out.items, vec![0, 1, 4]);

  // Panic in future poll with resuming decider: element 2 dropped, 1 and 3 arrive.
  let stage = ScanAsyncStage::new(0_i32, |acc, elem: i32| {
    Ok(poll_fn(move |_cx| {
      assert_ne!(elem, 2, "scan future panic");
      Poll::Ready(Ok(acc + elem))
    }))
  })
  .with_supervision_decider(SupervisionDecider::resuming())
  .build_stage_logic(0, 1);
  let out: CollectState<i32> = run_flow(vec![1, 2, 3], stage);
  assert!(out.completed);
  assert_eq!(out.items, vec![0, 1, 4]);

  // Stopping decider is called and stream fails with panic's error.
  let calls = Arc::new(AtomicUsize::new(0));
  let seen = calls.clone();
  let stopping = SupervisionDecider::new(move |_| {
    seen.fetch_add(1, Ordering::SeqCst);
    SupervisionDirective::Stop
  });
  let stage = ScanAsyncStage::new(0_i32, |acc, elem: i32| {
    assert_ne!(elem, 2, "scan stop panic");
    Ok(ready(Ok(acc + elem)))
  })
  .with_supervision_decider(stopping)
  .build_stage_logic(0, 1);
  let out: CollectState<i32> = run_flow(vec![1, 2, 3], stage);
  assert_eq!(calls.load(Ordering::SeqCst), 1);
  assert!(out.failed.expect("failed").to_string().contains("scan stop panic"));
}

#[test]
fn map_async_partitioned_resumes_panics_in_partitioner_fn_and_future_and_stops_on_stop() {
  let env = MaterializationEnv::empty();
  let resume = Attributes::supervision_strategy(SupervisionDecider::resuming());

  // Panic in partitioner with resuming decider.
  let stage = MapAsyncPartitionedStage::new(
    2,
    PartitionOrder::Ordered,
    |x: &i32| {
      assert_ne!(*x, 2, "partitioner panic");
      Ok(*x % 2)
    },
    |x, _k| Ok(ready(Ok(Some(x * 10)))),
  )
  .unwrap()
  .create_logic_and_materialized_value(0, 1, &CreateContext::new(&resume, &env))
  .unwrap()
  .0;
  let out: CollectState<i32> = run_flow(vec![1, 2, 3], stage);
  assert!(out.completed);
  assert_eq!(out.items, vec![10, 30]);

  // Panic in map function (in on_push) with resuming decider.
  let stage = MapAsyncPartitionedStage::new(
    2,
    PartitionOrder::Ordered,
    |x: &i32| Ok(*x),
    |x, _k| {
      assert_ne!(x, 2, "map fn panic");
      Ok(ready(Ok(Some(x * 10))))
    },
  )
  .unwrap()
  .create_logic_and_materialized_value(0, 1, &CreateContext::new(&resume, &env))
  .unwrap()
  .0;
  let out: CollectState<i32> = run_flow(vec![1, 2, 3], stage);
  assert!(out.completed);
  assert_eq!(out.items, vec![10, 30]);

  // Panic in future poll with resuming decider.
  let stage = MapAsyncPartitionedStage::new(
    2,
    PartitionOrder::Ordered,
    |x: &i32| Ok(*x),
    |x, _k| {
      Ok(poll_fn(move |_cx| {
        assert_ne!(x, 2, "map future panic");
        Poll::Ready(Ok(Some(x * 10)))
      }))
    },
  )
  .unwrap()
  .create_logic_and_materialized_value(0, 1, &CreateContext::new(&resume, &env))
  .unwrap()
  .0;
  let out: CollectState<i32> = run_flow(vec![1, 2, 3], stage);
  assert!(out.completed);
  assert_eq!(out.items, vec![10, 30]);

  // Stopping decider is called and fails with panic error.
  let calls = Arc::new(AtomicUsize::new(0));
  let seen = calls.clone();
  let stop_attrs = Attributes::supervision_strategy(SupervisionDecider::new(move |_| {
    seen.fetch_add(1, Ordering::SeqCst);
    SupervisionDirective::Stop
  }));
  let stage = MapAsyncPartitionedStage::new(
    2,
    PartitionOrder::Ordered,
    |x: &i32| {
      assert_ne!(*x, 2, "partitioner stop panic");
      Ok(*x)
    },
    |x, _k| Ok(ready(Ok(Some(x)))),
  )
  .unwrap()
  .create_logic_and_materialized_value(0, 1, &CreateContext::new(&stop_attrs, &env))
  .unwrap()
  .0;
  let out: CollectState<i32> = run_flow(vec![1, 2, 3], stage);
  assert_eq!(calls.load(Ordering::SeqCst), 1);
  assert!(out.failed.expect("failed").to_string().contains("partitioner stop panic"));
}

#[test]
fn map_async_partitioned_drain_queue_throw_fails_stage_without_calling_decider_like_pekko() {
  // Pekko `MapAsyncPartitioned.scala:283-301`: `drainQueue` calls `processElement` outside
  // `onPush`'s `try/catch`, so a synchronous throw in `f` when starting a queued element of the
  // same partition fails the stage directly without consulting the decider.
  struct GateFuture(Arc<Mutex<(Option<i32>, Option<Waker>)>>);
  impl Future for GateFuture {
    type Output = Result<Option<i32>, StreamError>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
      let mut g = self.0.lock().unwrap();
      if let Some(v) = g.0.take() {
        Poll::Ready(Ok(Some(v)))
      } else {
        g.1 = Some(cx.waker().clone());
        Poll::Pending
      }
    }
  }
  let gate: Arc<Mutex<(Option<i32>, Option<Waker>)>> = Arc::default();
  let gate_for_map = gate.clone();
  let decider_calls = Arc::new(AtomicUsize::new(0));
  let calls = decider_calls.clone();
  let resume_attrs = Attributes::supervision_strategy(SupervisionDecider::new(move |_| {
    calls.fetch_add(1, Ordering::SeqCst);
    SupervisionDirective::Resume
  }));
  let env = MaterializationEnv::empty();
  let stage = MapAsyncPartitionedStage::new(
    2,
    PartitionOrder::Ordered,
    |_x: &i32| Ok(0_u8), // Same partition key so element 2 is queued until element 1 finishes.
    move |x, _k| {
      if x == 1 {
        Ok(Box::pin(GateFuture(gate_for_map.clone()))
          as Pin<Box<dyn Future<Output = Result<Option<i32>, StreamError>> + Send>>)
      } else {
        panic!("drainQueue fn panic")
      }
    },
  )
  .unwrap()
  .create_logic_and_materialized_value(0, 1, &CreateContext::new(&resume_attrs, &env))
  .unwrap()
  .0;

  let mut source = StageLogic::new(vec![], vec![0]);
  source.set_out_handler(0, Box::new(VecSource(vec![1, 2])));
  let state: Arc<Mutex<CollectState<i32>>> = Arc::default();
  let mut sink = StageLogic::new(vec![1], vec![]);
  sink.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
  sink.set_in_handler(0, Box::new(CollectSink(state.clone())));
  let mut graph = GraphInterpreter::new(
    vec![source, stage, sink],
    vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
  );
  graph.init();
  graph.execute(100);
  // Complete element 1's future so `advance` (drainQueue) starts queued element 2.
  let waker = {
    let mut g = gate.lock().unwrap();
    g.0 = Some(10);
    g.1.take().expect("waker")
  };
  waker.wake();
  graph.run_async_inputs(16, 100);
  graph.execute(100);

  let out = state.lock().unwrap();
  assert_eq!(out.items, vec![10]);
  assert_eq!(decider_calls.load(Ordering::SeqCst), 0, "drainQueue throw must bypass decider as in Pekko");
  assert!(out.failed.as_ref().expect("failed").to_string().contains("drainQueue fn panic"));
}

/// A decider that stops, and what it was asked about.
fn recording_decider() -> (SupervisionDecider, Arc<Mutex<Vec<StreamError>>>) {
  let asked: Arc<Mutex<Vec<StreamError>>> = Arc::default();
  let seen = asked.clone();
  let decider = SupervisionDecider::new(move |error| {
    seen.lock().unwrap().push(error.clone());
    SupervisionDirective::Stop
  });
  (decider, asked)
}

fn assert_same_instance(errors: &[StreamError], thrown: &StreamError) {
  assert_eq!(errors.len(), 1, "one failure: {errors:?}");
  assert!(errors[0].same_instance(thrown), "expected the thrown instance of {thrown:?}, got {:?}", errors[0]);
}

/// `case NonFatal(ex) => decider(ex) match { case Supervision.Stop => failStage(ex) }` (`Ops.scala:75-78`):
/// the decider and the receiver get the very error that the function has thrown (#3834).
#[test]
fn a_thrown_stream_error_reaches_the_decider_and_the_receiver_as_it_is() {
  let env = MaterializationEnv::empty();
  let thrown = StreamError::from_message("thrown");
  let throwing_map = |attributes: &Attributes| {
    let error = thrown.clone();
    MapStage::new(move |_: i32| -> i32 { panic_any(error.clone()) })
      .create_logic_and_materialized_value(0, 1, &CreateContext::new(attributes, &env))
      .unwrap()
      .0
  };

  // The default strategy: the panic goes to the interpreter.
  let out: CollectState<i32> = run_flow(vec![1], throwing_map(&Attributes::none()));
  assert_same_instance(out.failed.as_slice(), &thrown);

  // A decider of the user: the stage catches the panic itself.
  let (decider, asked) = recording_decider();
  let out: CollectState<i32> = run_flow(vec![1], throwing_map(&Attributes::supervision_strategy(decider)));
  assert_same_instance(&asked.lock().unwrap(), &thrown);
  assert_same_instance(out.failed.as_slice(), &thrown);

  // Another stage that catches the panics of its function.
  let (decider, asked) = recording_decider();
  let registry = StageTimerRegistry::new(SharedClock::new(Arc::new(ManualClock::new(Duration::ZERO))));
  let attributes = Attributes::from_attribute(SubscriptionTimeoutAttribute::new(SubscriptionTimeoutMode::Cancel, 5000))
    .and_attribute(SupervisionStrategyAttribute::new(decider));
  let error = thrown.clone();
  let group_by = GroupByStage::new(1, move |_: &i32| -> Result<i32, StreamError> { panic_any(error.clone()) })
    .build_stage_logic(1, 0, 1, &registry, &attributes)
    .unwrap();
  let out: CollectState<SubSource<i32>> = run_flow(vec![1], group_by);
  assert_same_instance(&asked.lock().unwrap(), &thrown);
  assert_same_instance(out.failed.as_slice(), &thrown);
}

/// The accumulating stages with a function that raises its error for every element, and whether the decider is
/// asked about it. `create` and `onComplete` of `statefulMap` fail the stage without it (`Ops.scala:2466-2516`).
fn failing_accumulators(
  raise: impl Fn() -> Result<(), StreamError> + Clone + Send + Sync + 'static,
) -> [(&'static str, AccumulateStage<i32, i32>, bool); 7] {
  let (scan, fold, reduce, map) = (raise.clone(), raise.clone(), raise.clone(), raise.clone());
  let (predicate, create, close) = (raise.clone(), raise.clone(), raise);
  [
    ("scan", AccumulateStage::try_scan(0, move |_, _| scan()), true),
    ("fold", AccumulateStage::try_fold(0, move |_, _| fold()), true),
    ("foldWhile", AccumulateStage::try_fold_while(0, move |_| predicate().map(|()| true), |_, _| Ok(())), true),
    ("reduce", AccumulateStage::try_reduce(move |_, _| reduce()), true),
    ("statefulMap", AccumulateStage::try_stateful_map(|| Ok(()), move |(), n| map().map(|()| n), |()| Ok(None)), true),
    ("create", AccumulateStage::try_stateful_map(create, |(), n| Ok(n), |()| Ok(None)), false),
    ("close", AccumulateStage::try_stateful_map(|| Ok(()), |(), n| Ok(n), move |()| close().map(|()| None)), false),
  ]
}

/// `Scan`, `Fold`, `Reduce`, and `StatefulMap` fail with the exception that they have caught as well (#3852).
#[test]
fn an_error_in_an_accumulating_stage_reaches_the_decider_and_the_receiver_as_it_is() {
  let env = MaterializationEnv::empty();
  for thrown in [false, true] {
    let raised = StreamError::from_message("raised");
    let error = raised.clone();
    let raise = move || if thrown { panic_any(error.clone()) } else { Err(error.clone()) };
    for (name, stage, supervised) in failing_accumulators(raise) {
      let is_raised = |got: &[StreamError]| got.len() == 1 && got[0].same_instance(&raised);
      let run = |attributes: &Attributes| -> CollectState<i32> {
        let context = CreateContext::new(attributes, &env);
        run_flow(vec![1, 2], stage.create_logic_and_materialized_value(0, 1, &context).unwrap().0)
      };
      let failed = run(&Attributes::none()).failed;
      assert!(is_raised(failed.as_slice()), "{name}, thrown: {thrown}: the receiver got {failed:?}");

      let (decider, asked) = recording_decider();
      let failed = run(&Attributes::supervision_strategy(decider)).failed;
      assert!(is_raised(failed.as_slice()), "{name}, thrown: {thrown}: the receiver got {failed:?}");
      let asked = asked.lock().unwrap();
      let expected = if supervised { is_raised(&asked) } else { asked.is_empty() };
      assert!(expected, "{name}, thrown: {thrown}: the decider got {asked:?}");
    }
  }
}

/// Only a thrown `StreamError` can be handed on: another payload keeps its text.
#[test]
fn another_payload_keeps_its_text_only() {
  assert_eq!(StreamError::from_panic_payload(Box::new("text")).to_string(), "text");
  assert_eq!(StreamError::from_panic_payload(Box::new(String::from("owned"))).to_string(), "owned");
  assert_eq!(StreamError::from_panic_payload(Box::new(7_u32)).to_string(), "stream stage panicked");
}

#[test]
fn group_by_and_split_resume_panic_in_key_fn_and_predicate() {
  let clock = Arc::new(ManualClock::new(Duration::ZERO));
  let registry = StageTimerRegistry::new(SharedClock::new(clock));
  let attrs = Attributes::from_attribute(SubscriptionTimeoutAttribute::new(SubscriptionTimeoutMode::Cancel, 5000))
    .and_attribute(SupervisionStrategyAttribute::new(SupervisionDecider::resuming()));

  // GroupBy: key_for panics on 2, elements 1 and 3 still open substreams.
  let gb = GroupByStage::new(4, |x: &i32| {
    assert_ne!(*x, 2, "groupBy key panic");
    Ok(*x)
  })
  .build_stage_logic(1, 0, 1, &registry, &attrs)
  .unwrap();
  let out: CollectState<SubSource<i32>> = run_flow(vec![1, 2, 3], gb);
  assert!(out.failed.is_none(), "groupBy must resume panic: {:?}", out.failed);
  assert_eq!(out.items.len(), 2, "expected 2 substreams (for 1 and 3)");

  // SplitWhen: predicate panics on 2, resumes without failing the stage, and remaining elements arrive.
  let sw_decider_calls = Arc::new(AtomicUsize::new(0));
  let sw_calls = sw_decider_calls.clone();
  let sw_attrs = Attributes::from_attribute(SubscriptionTimeoutAttribute::new(SubscriptionTimeoutMode::Cancel, 5000))
    .and_attribute(SupervisionStrategyAttribute::new(SupervisionDecider::new(move |_| {
      sw_calls.fetch_add(1, Ordering::SeqCst);
      SupervisionDirective::Resume
    })));
  let sw = SplitStage::when(|x: &i32| {
    assert_ne!(*x, 2, "splitWhen pred panic");
    Ok(*x == 3)
  })
  .build_stage_logic(1, 0, 1, &registry, &sw_attrs)
  .unwrap();
  let (sw_values, sw_failed) = run_split_and_drain(vec![1, 2, 3], sw);
  assert!(sw_failed.is_none(), "splitWhen must resume panic: {sw_failed:?}");
  assert_eq!(sw_decider_calls.load(Ordering::SeqCst), 1, "splitWhen decider must be called once for panic on 2");
  assert_eq!(sw_values, vec![vec![1], vec![3]], "splitWhen must deliver substreams [1] and [3]");

  // SplitAfter: predicate panics on 2, resumes without failing the stage, and remaining elements arrive.
  let sa_decider_calls = Arc::new(AtomicUsize::new(0));
  let sa_calls = sa_decider_calls.clone();
  let sa_attrs = Attributes::from_attribute(SubscriptionTimeoutAttribute::new(SubscriptionTimeoutMode::Cancel, 5000))
    .and_attribute(SupervisionStrategyAttribute::new(SupervisionDecider::new(move |_| {
      sa_calls.fetch_add(1, Ordering::SeqCst);
      SupervisionDirective::Resume
    })));
  let sa = SplitStage::after(|x: &i32| {
    assert_ne!(*x, 2, "splitAfter pred panic");
    Ok(*x == 1)
  })
  .build_stage_logic(1, 0, 1, &registry, &sa_attrs)
  .unwrap();
  let (sa_values, sa_failed) = run_split_and_drain(vec![1, 2, 3], sa);
  assert!(sa_failed.is_none(), "splitAfter must resume panic: {sa_failed:?}");
  assert_eq!(sa_decider_calls.load(Ordering::SeqCst), 1, "splitAfter decider must be called once for panic on 2");
  assert_eq!(sa_values, vec![vec![1], vec![3]], "splitAfter must deliver substreams [1] and [3]");
}

fn run_split_and_drain(inputs: Vec<i32>, stage: StageLogic) -> (Vec<Vec<i32>>, Option<StreamError>) {
  let mut source = StageLogic::new(vec![], vec![0]);
  source.set_out_handler(0, Box::new(VecSource(inputs)));
  let outer_state: Arc<Mutex<CollectState<SubSource<i32>>>> = Arc::default();
  let mut sink = StageLogic::new(vec![1], vec![]);
  sink.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
  sink.set_in_handler(0, Box::new(CollectSink(outer_state.clone())));
  let mut parent = GraphInterpreter::new(
    vec![source, stage, sink],
    vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
  );
  parent.init();
  parent.execute(100);

  let mut active_subs: Vec<(GraphInterpreter, Arc<Mutex<CollectState<i32>>>)> = Vec::new();
  let env = MaterializationEnv::empty();
  let attrs = Attributes::none();
  for _ in 0..32 {
    let pending: Vec<SubSource<i32>> = mem::take(&mut outer_state.lock().unwrap().items);
    for sub in pending {
      let (sub_src, _) = sub.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).unwrap();
      let sub_state: Arc<Mutex<CollectState<i32>>> = Arc::default();
      let mut sub_sink = StageLogic::new(vec![0], vec![]);
      sub_sink.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
      sub_sink.set_in_handler(0, Box::new(CollectSink(sub_state.clone())));
      let mut sub_graph =
        GraphInterpreter::new(vec![sub_src, sub_sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
      sub_graph.init();
      sub_graph.execute(100);
      active_subs.push((sub_graph, sub_state));
    }
    let _ = parent.run_async_inputs(32, 100);
    parent.execute(100);
    for (sub_graph, _) in &mut active_subs {
      let _ = sub_graph.run_async_inputs(32, 100);
      sub_graph.execute(100);
    }
  }
  let collected = active_subs.into_iter().map(|(_, s)| s.lock().unwrap().items.clone()).collect();
  let failed = outer_state.lock().unwrap().failed.clone();
  (collected, failed)
}

#[test]
fn map_async_and_map_async_unordered_log_resumed_panic_and_support_restarting_decider() {
  let (mut system, _sup) = TestSystem::start("MapAsyncPanicLog");
  let probe = LogProbe::attach(&mut system);
  let logger = LogPublisher::new(&system.event_stream(), "MapAsyncTest", LogClass::new(0));

  // MapAsync: resumed panic is logged + restarting decider drops panicked element and continues.
  let stage = MapAsyncStage::new(2, |x: i32| {
    assert_ne!(x, 2, "ma panic");
    Ok(ready(Ok(x * 10)))
  })
  .unwrap()
  .with_supervision_decider(SupervisionDecider::resuming())
  .with_logger(logger.clone())
  .build_stage_logic(0, 1)
  .0;
  let out: CollectState<i32> = run_flow(vec![1, 2, 3], stage);
  assert!(out.completed);
  assert_eq!(out.items, vec![10, 30]);

  let stage = MapAsyncUnorderedStage::new(2, |x: i32| {
    assert_ne!(x, 2, "mau panic");
    Ok(ready(Ok(x * 10)))
  })
  .unwrap()
  .with_supervision_decider(SupervisionDecider::resuming())
  .with_logger(logger)
  .build_stage_logic(0, 1)
  .0;
  let out: CollectState<i32> = run_flow(vec![1, 2, 3], stage);
  assert!(out.completed);
  assert_eq!(out.items.len(), 2);

  let logs = probe.wait_for(2);
  assert_eq!(logs.len(), 2);
  assert!(logs.iter().all(|l| l.level == LogLevel::Error && l.message.contains("resumed after exception")));

  // Restarting decider on both MapAsync and MapAsyncUnordered.
  let stage = MapAsyncStage::new(2, |x: i32| {
    assert_ne!(x, 2, "ma restart panic");
    Ok(ready(Ok(x * 10)))
  })
  .unwrap()
  .with_supervision_decider(SupervisionDecider::restarting())
  .build_stage_logic(0, 1)
  .0;
  let out: CollectState<i32> = run_flow(vec![1, 2, 3], stage);
  assert!(out.completed);
  assert_eq!(out.items, vec![10, 30]);

  let stage = MapAsyncUnorderedStage::new(2, |x: i32| {
    assert_ne!(x, 2, "mau restart panic");
    Ok(ready(Ok(x * 10)))
  })
  .unwrap()
  .with_supervision_decider(SupervisionDecider::restarting())
  .build_stage_logic(0, 1)
  .0;
  let out: CollectState<i32> = run_flow(vec![1, 2, 3], stage);
  assert!(out.completed);
  assert_eq!(out.items.len(), 2);
}
