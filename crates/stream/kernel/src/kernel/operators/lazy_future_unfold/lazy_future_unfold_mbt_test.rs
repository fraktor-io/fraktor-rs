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

//! Replays `lazy_future_unfold.qnt` through `LazySource`, `EagerFutureSink`,
//! `UnfoldResourceSourceAsync` and `AggregateWithBoundaryStage`, `LazySource` and `EagerFutureSink` on stream actors
//! and the others each in its own `GraphInterpreter`. The test resource, futures and probes only answer the stages; every spec
//! field is read from what the stages did to them.

use std::{
  boxed::Box,
  collections::BTreeMap,
  format,
  string::String,
  sync::{Arc, Mutex},
  vec,
  vec::Vec,
};

use core::{future::Future, pin::Pin};

use serde::Deserialize;

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;

use super::{
  tests::{cancel, probe_sink, probe_source, pull, push, settle, started, Gate, LazyStream, Signals},
  AggregateWithBoundaryStage, EagerFutureSink, FutureSource, UnfoldResourceSourceAsync,
};
use crate::kernel::{
  attributes::{Attributes, SupervisionStrategyAttribute},
  dsl::{Sink, Source},
  error::{NeverMaterializedError, StreamError},
  interpreter::GraphInterpreter,
  materializer::StreamMaterializer,
  operators::{basic_sources_sinks::SinkValue, FlowStage, SourceStage},
  stage::{CreateContext, MaterializationEnv},
  stage_actor::StreamSupervisor,
  supervision::SupervisionDecider,
  tests::QueueBoundary,
  traversal::Keep,
};

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct State {
  lazy_phase: u8,
  trigger_received: bool,
  factory_calls: usize,
  eager_materialized: bool,
  res_phase: u8,
  res_create_count: usize,
  close_calls_in_gen: usize,
  total_close_calls: usize,
  closed_while_reading: bool,
  closed_without_create: bool,
  close_elem_emitted: bool,
  boundary_flushes: usize,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Row {
  action: String,
  #[serde(flatten)]
  state: State,
}

type Traces = BTreeMap<String, Vec<Row>>;

/// A defect action, its step, and the fields on which production disagrees with it.
type Defect = (&'static str, usize, fn(&mut State));

type ReadResult = Result<Option<i32>, StreamError>;

/// What the test resource saw the stage do: it opens when the stage receives a created
/// resource and counts each close the stage starts.
#[derive(Default)]
struct ResourceLog {
  opens: usize,
  closes: usize,
  closes_since_open: usize,
  reading: bool,
  closed_while_reading: bool,
  closed_without_create: bool,
  creates: Vec<Gate<u32>>,
  reads: Vec<Gate<ReadResult>>,
  closing: Vec<Gate<()>>,
  reply: Option<ReadResult>,
}

type Boxed<T> = Pin<Box<dyn Future<Output = Result<T, StreamError>> + Send>>;

fn resource_source(log: &Arc<Mutex<ResourceLog>>) -> UnfoldResourceSourceAsync<u32, i32> {
  let (created, read, closed) = (log.clone(), log.clone(), log.clone());
  UnfoldResourceSourceAsync::new(
    move || {
      let (log, gate) = (created.clone(), Gate::new(None));
      log.lock().unwrap().creates.push(gate.clone());
      Box::pin(async move {
        let resource = gate.await;
        let mut log = log.lock().unwrap();
        log.opens += 1;
        log.closes_since_open = 0;
        Ok(resource)
      }) as Boxed<u32>
    },
    move |_: &u32| {
      let log = read.clone();
      let gate = {
        let mut log = log.lock().unwrap();
        let gate = Gate::new(log.reply.take());
        log.reads.push(gate.clone());
        log.reading = true;
        gate
      };
      Box::pin(async move {
        let result = gate.await;
        log.lock().unwrap().reading = false;
        result
      }) as Boxed<Option<i32>>
    },
    move |_: u32| {
      let (log, gate) = (closed.clone(), Gate::new(None));
      let mut log = log.lock().unwrap();
      log.closed_while_reading |= log.reading;
      log.closed_without_create |= log.opens == 0;
      log.closes += 1;
      log.closes_since_open += 1;
      log.closing.push(gate.clone());
      Box::pin(async move {
        gate.await;
        Ok(())
      }) as Boxed<()>
    },
  )
}

fn resource_graph(
  decider: SupervisionDecider,
  sink: &Arc<Mutex<Signals>>,
) -> (GraphInterpreter, Arc<Mutex<ResourceLog>>) {
  let log = Arc::default();
  let (env, attributes) =
    (MaterializationEnv::empty(), Attributes::from_attribute(SupervisionStrategyAttribute::new(decider)));
  let cx = CreateContext::new(&attributes, &env);
  let (logic, _) = resource_source(&log).create_logic_and_materialized_value(0, &cx).unwrap();
  (started(vec![logic, probe_sink(0, sink)]), log)
}

/// Batches elements up to and including a negative one.
fn aggregate_graph(sink: &Arc<Mutex<Signals>>) -> GraphInterpreter {
  let stage = AggregateWithBoundaryStage::new(
    || Ok(Vec::new()),
    |mut batch: Vec<i32>, element| {
      batch.push(element);
      Ok((batch, element < 0))
    },
    Ok,
  );
  let (env, none) = (MaterializationEnv::empty(), Attributes::none());
  let (logic, _) = stage.create_logic_and_materialized_value(0, 1, &CreateContext::new(&none, &env)).unwrap();
  started(vec![probe_source(&Arc::default()), logic, probe_sink(1, sink)])
}

/// An [`EagerFutureSink`] behind a source without elements, on the actor of its stream, which runs the
/// inner sink as well.
struct EagerStream {
  system: ActorSystem,
  gate: Gate<Result<Sink<i32, u8>, StreamError>>,
  value: SinkValue<u8>,
}

impl EagerStream {
  fn run() -> Self {
    let mut system = ActorSystem::new("EagerFutureSink", Arc::new(QueueBoundary::new()));
    let supervisor = StreamSupervisor::start(&system).expect("supervisor");
    system.run_until_idle();
    let gate = Gate::new(None);
    let future = gate.clone();
    let sink: Sink<i32, _> = Sink::from_stage(EagerFutureSink::new(move || Box::pin(future.clone())));
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
    let value = Source::maybe().to_mat(sink, Keep::right).run(&materializer).expect("a running stream");
    system.run_until_idle();
    Self { system, gate, value }
  }
}

struct Probe {
  lazy: LazyStream,
  factory_calls: Arc<Mutex<usize>>,
  inner_done: Gate<()>,
  eager: EagerStream,
  resource: GraphInterpreter,
  resource_sink: Arc<Mutex<Signals>>,
  log: Arc<Mutex<ResourceLog>>,
  aggregate: GraphInterpreter,
  aggregate_sink: Arc<Mutex<Signals>>,
}

impl Probe {
  fn new() -> Self {
    let (factory_calls, inner_done) = (Arc::new(Mutex::new(0)), Gate::new(None));
    let (calls, done) = (factory_calls.clone(), inner_done.clone());
    let lazy = LazyStream::run(move || {
      *calls.lock().unwrap() += 1;
      let done = done.clone();
      let inner = FutureSource::<i32>::new_optional(move || {
        let done = done.clone();
        async move {
          done.await;
          Ok(None)
        }
      });
      Ok(Source::from_stage("futureSource", inner).map_materialized_value(|_| 7_u8))
    });

    let resource_sink = Arc::default();
    let (resource, log) = resource_graph(SupervisionDecider::restarting(), &resource_sink);
    let aggregate_sink = Arc::default();
    let aggregate = aggregate_graph(&aggregate_sink);
    Self {
      lazy,
      factory_calls,
      inner_done,
      eager: EagerStream::run(),
      resource,
      resource_sink,
      log,
      aggregate,
      aggregate_sink,
    }
  }

  fn read(&mut self, reply: Option<ReadResult>) {
    self.log.lock().unwrap().reply = reply;
    assert!(pull(&mut self.resource, 1));
    settle(&mut self.resource);
  }

  fn resolve_close(&mut self) {
    let pending = self.log.lock().unwrap().closing.pop();
    if let Some(gate) = pending {
      gate.resolve(());
      settle(&mut self.resource);
    }
  }

  // A defect action drives the production call it corrupts; the replay must then disagree with
  // the defect's state.
  fn drive(&mut self, action: &str) {
    match action {
      | "init" | "idle" | "bugEagerCreateInLazySource" => {},
      | "triggerLazyCreate" | "bugFactoryCalledAfterNeverMat" => self.lazy.pull(),
      | "cancelBeforeLazyTrigger" => self.lazy.cancel(),
      | "completeLazyStage" => self.inner_done.resolve(()),
      | "eagerFutureSinkResolve" => {
        self.eager.gate.resolve(Ok(Sink::ignore().map_materialized_value(|_| 9)));
      },
      | "resourceCreate" => {
        self.resolve_close();
        // A pull left by a failed read is served as soon as the new resource opens.
        self.log.lock().unwrap().reply = Some(Ok(Some(1)));
        let created = self.log.lock().unwrap().creates.pop();
        created.expect("the stage is creating a resource").resolve(1);
      },
      | "resourceStartAsyncRead" => self.read(None),
      | "resourceFinishAsyncRead" => {
        let read = self.log.lock().unwrap().reads.pop();
        read.expect("a read is in flight").resolve(Ok(Some(1)));
      },
      | "resourceRestartClose" => self.read(Some(Err(StreamError::from_message("read failed")))),
      | "resourceClose" => {
        self.read(Some(Ok(None)));
        self.resolve_close();
      },
      | "bugDoubleCloseResource" | "bugCloseDuringPendingRead" | "bugCloseWithoutCreate" => {
        cancel(&mut self.resource, 1);
      },
      | "aggregateFlushBoundary" => {
        assert!(pull(&mut self.aggregate, 2));
        push(&mut self.aggregate, 1);
        push(&mut self.aggregate, -1);
      },
      | other => panic!("unknown action {other}"),
    }
    self.lazy.settle();
    self.eager.system.run_until_idle();
    for graph in [&mut self.resource, &mut self.aggregate] {
      settle(graph);
    }
  }

  fn observe(&self) -> State {
    let lazy_phase = match self.lazy.value.value() {
      | None => 0,
      | Some(Ok(7)) if self.lazy.signals().completed => 2,
      | Some(Ok(7)) => 1,
      | Some(Ok(other)) => panic!("unexpected lazy materialized value {other}"),
      | Some(Err(error)) => {
        assert!(error.downcast_ref::<NeverMaterializedError>().is_some(), "{error}");
        3
      },
    };
    let eager_materialized = match self.eager.value.value() {
      | None => false,
      | Some(value) => value.expect("the inner sink materialized") == 9,
    };
    let log = self.log.lock().unwrap();
    let completed = self.resource_sink.lock().unwrap().completed;
    let res_phase = if log.reading {
      2
    } else if log.opens > log.closes {
      1
    } else if log.closes == 0 {
      0
    } else if completed || self.resource.is_completed() {
      3
    } else {
      4
    };
    State {
      lazy_phase,
      trigger_received: self.lazy.signals().pulled,
      factory_calls: *self.factory_calls.lock().unwrap(),
      eager_materialized,
      res_phase,
      res_create_count: log.opens,
      close_calls_in_gen: log.closes_since_open,
      total_close_calls: log.closes,
      closed_while_reading: log.closed_while_reading,
      closed_without_create: log.closed_without_create,
      close_elem_emitted: completed,
      boundary_flushes: self.aggregate_sink.lock().unwrap().elements,
    }
  }
}

fn replay(probe: &mut Probe, rows: &[Row]) -> Option<(usize, State)> {
  for (index, row) in rows.iter().enumerate() {
    probe.drive(&row.action);
    let actual = probe.observe();
    if actual != row.state {
      return Some((index, actual));
    }
  }
  None
}

#[test]
fn replays_lazy_future_unfold() {
  let traces: Traces = serde_json::from_str(include_str!("../../../../tests/lazy_future_unfold_traces.json")).unwrap();
  assert_eq!(traces.len(), 2);
  for (name, rows) in traces {
    assert_eq!(replay(&mut Probe::new(), &rows), None, "{name}");
  }
}

#[test]
fn rejects_lazy_future_unfold_defects() {
  let traces: Traces =
    serde_json::from_str(include_str!("../../../../tests/lazy_future_unfold_defects_traces.json")).unwrap();
  assert_eq!(traces.len(), 5);
  let defects: [Defect; 5] = [
    ("bugEagerCreateInLazySource", 1, |s| (s.lazy_phase, s.factory_calls) = (0, 0)),
    ("bugFactoryCalledAfterNeverMat", 2, |s| (s.trigger_received, s.factory_calls) = (false, 0)),
    ("bugDoubleCloseResource", 3, |s| (s.close_calls_in_gen, s.total_close_calls) = (1, 1)),
    ("bugCloseDuringPendingRead", 3, |s| {
      (s.res_phase, s.close_calls_in_gen, s.total_close_calls) = (2, 0, 0);
      (s.closed_while_reading, s.close_elem_emitted) = (false, false);
    }),
    ("bugCloseWithoutCreate", 1, |s| {
      (s.res_phase, s.close_calls_in_gen, s.total_close_calls) = (0, 0, 0);
      (s.closed_without_create, s.close_elem_emitted) = (false, false);
    }),
  ];
  for (action, index, production) in defects {
    let rows = &traces[&format!("{action}Test")];
    let (first, actual) = replay(&mut Probe::new(), rows).expect("defect survived");
    assert_eq!((first, rows[first].action.as_str()), (index, action));
    let mut expected = rows[first].state.clone();
    production(&mut expected);
    assert_eq!(actual, expected, "{action}");
  }
}

#[test]
fn a_read_in_flight_at_stop_closes_the_resource_once_it_completes() {
  let mut probe = Probe::new();
  for action in ["resourceCreate", "resourceStartAsyncRead", "bugCloseDuringPendingRead"] {
    probe.drive(action);
  }
  assert_eq!(probe.observe().total_close_calls, 0);
  let read = probe.log.lock().unwrap().reads.pop().expect("the read is still in flight");
  read.resolve(Ok(Some(1)));
  let closed = probe.observe();
  assert_eq!((closed.total_close_calls, closed.closed_while_reading), (1, false));
}

#[test]
fn a_resumed_read_failure_reads_the_resource_again() {
  let (mut graph, log) = resource_graph(SupervisionDecider::resuming(), &Arc::default());
  let created = log.lock().unwrap().creates.pop();
  created.expect("creating").resolve(1);
  log.lock().unwrap().reply = Some(Err(StreamError::from_message("read failed")));
  assert!(pull(&mut graph, 1));
  let log = log.lock().unwrap();
  assert_eq!((log.reads.len(), log.reading, log.closes), (2, true, 0));
}

#[test]
fn a_resource_created_after_stop_is_closed() {
  let (mut graph, log) = resource_graph(SupervisionDecider::stopping(), &Arc::default());
  cancel(&mut graph, 1);
  let created = log.lock().unwrap().creates.pop();
  created.expect("creating").resolve(1);
  let log = log.lock().unwrap();
  assert_eq!((log.opens, log.closes), (1, 1));
}

#[test]
fn aggregate_with_boundary_emits_the_open_aggregate_when_upstream_completes() {
  let sink = Arc::default();
  let mut graph = aggregate_graph(&sink);
  assert!(pull(&mut graph, 2));
  push(&mut graph, 1);
  graph.with_stage_context(0, |cx| cx.complete_stage());
  settle(&mut graph);
  let signals = sink.lock().unwrap();
  assert_eq!((signals.elements, signals.completed), (1, true));
}
