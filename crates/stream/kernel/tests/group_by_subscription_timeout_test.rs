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

//! A substream of `groupBy` that nobody consumes must not stall the stream
//! (`GroupBy`, `StreamOfStreams.scala:449,502,511-520`).

extern crate fraktor_actor;

use std::{
  collections::VecDeque,
  num::NonZeroUsize,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_stream_kernel::{
  async_time::{ManualClock, SharedClock, StageTimerRegistry},
  kernel::{
    attributes::{Attributes, SubscriptionTimeoutAttribute, SubscriptionTimeoutMode},
    error::StreamError,
    interpreter::{Connection, GraphInterpreter},
    shape::{InletId, OutletId},
    stage::{InHandler, OutHandler, StageContext, StageLogic},
    substream::{GroupByStage, SubstreamEvent, SubstreamHandle},
  },
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const EVENTS: usize = 1_000;
const TIMEOUT: Duration = Duration::from_secs(5);

type Element = (char, i32);

/// Emits the elements on demand, then completes when told to.
struct Upstream {
  elements: VecDeque<Element>,
  complete: bool,
}

impl OutHandler for Upstream {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if let Some(element) = self.elements.pop_front() {
      cx.push(OUT, element).map_err(StreamError::from_protocol)?;
    }
    if self.elements.is_empty() && self.complete {
      cx.complete(OUT);
    }
    Ok(())
  }
}

#[derive(Default)]
struct Seen {
  handles: VecDeque<SubstreamHandle<Element>>,
  completed: bool,
}

/// Asks for the next substream as soon as it got one.
struct Downstream(Arc<Mutex<Seen>>);

impl InHandler for Downstream {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let handle = cx.grab(IN)?;
    self.0.lock().expect("seen").handles.push_back(handle);
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().expect("seen").completed = true;
    Ok(())
  }
}

struct Harness {
  interpreter: GraphInterpreter,
  registry: StageTimerRegistry,
  clock: Arc<ManualClock>,
  seen: Arc<Mutex<Seen>>,
}

impl Harness {
  fn new(elements: &[Element], complete: bool) -> Self {
    let clock = Arc::new(ManualClock::new(Duration::ZERO));
    let registry = StageTimerRegistry::new(SharedClock::new(clock.clone()));
    let attributes = Attributes::from_attribute(SubscriptionTimeoutAttribute::new(
      SubscriptionTimeoutMode::Cancel,
      u64::try_from(TIMEOUT.as_millis()).expect("millis"),
    ));
    let stage = GroupByStage::new(NonZeroUsize::new(4).expect("positive"), |element: &Element| Ok(element.0));
    let logic = stage.build_stage_logic(1, 0, 1, &registry, &attributes).expect("stage");
    let seen: Arc<Mutex<Seen>> = Arc::default();
    let mut source = StageLogic::new(vec![], vec![0]);
    source.set_out_handler(0, Box::new(Upstream { elements: elements.iter().copied().collect(), complete }));
    let mut sink = StageLogic::new(vec![1], vec![]);
    sink.set_in_handler(0, Box::new(Downstream(seen.clone())));
    sink.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
    let mut interpreter = GraphInterpreter::new(
      vec![source, logic, sink],
      vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
    );
    interpreter.init();
    let mut harness = Self { interpreter, registry, clock, seen };
    harness.settle();
    harness
  }

  fn settle(&mut self) {
    self.interpreter.execute(EVENTS);
    while !self.interpreter.async_inputs().is_empty() {
      self.interpreter.run_async_inputs(16, EVENTS);
    }
  }

  fn advance(&mut self, by: Duration) {
    self.clock.advance(by);
    self.registry.fire_due(&mut self.interpreter, EVENTS);
    self.settle();
  }

  fn next_handle(&mut self) -> Option<SubstreamHandle<Element>> {
    self.seen.lock().expect("seen").handles.pop_front()
  }

  fn completed(&self) -> bool {
    self.seen.lock().expect("seen").completed
  }

  fn pull(&mut self, handle: &SubstreamHandle<Element>) -> Option<Element> {
    handle.pull();
    self.settle();
    match handle.poll_event() {
      | Some(SubstreamEvent::Element(element)) => Some(element),
      | _ => None,
    }
  }
}

#[test]
fn a_dropped_handle_does_not_stall_the_other_substreams() {
  let mut harness = Harness::new(&[('a', 1), ('a', 2), ('b', 1)], false);
  drop(harness.next_handle().expect("substream a"));
  harness.advance(TIMEOUT);
  let b = harness.next_handle().expect("substream b after a timed out");
  assert_eq!(harness.pull(&b), Some(('b', 1)));
}

#[test]
fn a_handle_that_is_kept_unused_does_not_stall_the_other_substreams() {
  let mut harness = Harness::new(&[('a', 1), ('a', 2), ('b', 1)], false);
  let a = harness.next_handle().expect("substream a");
  harness.advance(TIMEOUT - Duration::from_nanos(1));
  assert!(harness.next_handle().is_none(), "substream a still has time");
  harness.advance(Duration::from_nanos(1));
  let b = harness.next_handle().expect("substream b after a timed out");
  assert_eq!(harness.pull(&b), Some(('b', 1)));
  assert!(a.is_closed(), "substream a timed out");
}

#[test]
fn a_handle_that_is_dropped_after_its_first_pull_does_not_stall_the_other_substreams() {
  let mut harness = Harness::new(&[('a', 1), ('a', 2), ('b', 1)], false);
  let a = harness.next_handle().expect("substream a");
  assert_eq!(harness.pull(&a), Some(('a', 1)));
  drop(a);
  harness.settle();
  let b = harness.next_handle().expect("substream b after a was dropped");
  assert_eq!(harness.pull(&b), Some(('b', 1)));
}

#[test]
fn an_unused_substream_does_not_keep_a_completed_stream_open() {
  let mut harness = Harness::new(&[('a', 1)], true);
  let _a = harness.next_handle().expect("substream a");
  assert!(!harness.completed(), "the first element of substream a waits");
  harness.advance(TIMEOUT);
  assert!(harness.completed(), "the stream completes once substream a timed out");
}

#[test]
fn the_first_pull_ends_the_subscription_timeout() {
  let mut harness = Harness::new(&[('a', 1), ('a', 2)], false);
  let a = harness.next_handle().expect("substream a");
  assert_eq!(harness.pull(&a), Some(('a', 1)));
  harness.advance(TIMEOUT * 2);
  assert!(!a.is_closed(), "a consumed substream has no timeout");
  assert_eq!(harness.pull(&a), Some(('a', 2)));
}
