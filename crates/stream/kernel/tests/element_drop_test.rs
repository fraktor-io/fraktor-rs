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

//! When an element of a graph is dropped (#101).
//!
//! Not a port of a Pekko case, because Pekko has no destructors. The moments follow from where Pekko
//! still offers the element: a failure and a completion keep it (`GraphInterpreter.scala:884-917`,
//! `GraphStage.scala:813-829`), and a cancellation of an open upstream discards it
//! (`GraphInterpreter.scala:920-935`).

extern crate fraktor_actor;

use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc,
};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const SOURCE: usize = 0;
const SINK: usize = 1;
const EVENTS: usize = 100;
/// More than a connection keeps memory for.
const LARGE: usize = 100;

/// An element that is not `Clone`, with `N` bytes more than it needs.
struct Element<const N: usize> {
  drops: Arc<AtomicUsize>,
  panics: bool,
  _bytes: [u8; N],
}

impl<const N: usize> Drop for Element<N> {
  fn drop(&mut self) {
    self.drops.fetch_add(1, Ordering::SeqCst);
    assert!(!self.panics, "the element does not want to go");
  }
}

struct Silent;

impl OutHandler for Silent {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

type OnPush = fn(&mut StageContext<'_>) -> Result<(), StreamError>;

struct Sink(OnPush);

impl InHandler for Sink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    (self.0)(cx)
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, _error: StreamError) -> Result<(), StreamError> {
    Ok(())
  }
}

/// `source ~> sink`, where the test is the source and the sink has demand for one element.
struct Line {
  graph: GraphInterpreter,
  drops: Arc<AtomicUsize>,
}

impl Line {
  fn new(on_push: OnPush) -> Self {
    let mut source = StageLogic::new(vec![], vec![0]);
    source.set_out_handler(0, Box::new(Silent));
    let mut sink = StageLogic::new(vec![0], vec![]);
    sink.set_in_handler(0, Box::new(Sink(on_push)));
    // The sink outlives its port, so that it can still grab.
    sink.set_pre_start(|cx| {
      cx.set_keep_going(true);
      cx.pull(IN).map_err(StreamError::from_protocol)
    });
    let connection = Connection::new(Some((SOURCE, 0)), Some((SINK, 0)));
    let mut graph = GraphInterpreter::new(vec![source, sink], vec![connection]);
    graph.init();
    graph.execute(EVENTS);
    Self { graph, drops: Arc::default() }
  }

  /// The sink has not seen the element yet.
  fn pending<const N: usize>() -> Self {
    let mut line = Self::new(|_| Ok(()));
    line.push::<N>(false);
    assert!(line.graph.connection(0).has_any_payload());
    assert!(!line.graph.connection(0).has_available_element());
    line
  }

  /// The sink has seen the element and has not grabbed it.
  fn delivered<const N: usize>() -> Self {
    let mut line = Self::pending::<N>();
    line.settle();
    assert!(line.graph.connection(0).has_available_element());
    line
  }

  fn push<const N: usize>(&mut self, panics: bool) {
    let element = Element { drops: self.drops.clone(), panics, _bytes: [0; N] };
    self.source(|cx| cx.push(OUT, element).expect("demand"));
  }

  fn settle(&mut self) {
    self.graph.execute(EVENTS);
  }

  fn source<R>(&mut self, act: impl FnOnce(&mut StageContext<'_>) -> R) -> R {
    self.graph.with_stage_context(SOURCE, act).expect("the source has not stopped")
  }

  fn sink<R>(&mut self, act: impl FnOnce(&mut StageContext<'_>) -> R) -> R {
    self.graph.with_stage_context(SINK, act).expect("the sink has not stopped")
  }

  fn drops(&self) -> usize {
    self.drops.load(Ordering::SeqCst)
  }
}

fn failure() -> StreamError {
  StreamError::from_message("failed")
}

fn a_pull_drops_the_ungrabbed<const N: usize>() {
  let mut line = Line::delivered::<N>();
  assert_eq!(line.drops(), 0);
  line.sink(|cx| cx.pull(IN).expect("an open port"));
  assert_eq!(line.drops(), 1);
  assert!(!line.graph.connection(0).has_any_payload());
}

#[test]
fn a_pull_drops_an_element_that_was_not_grabbed() {
  a_pull_drops_the_ungrabbed::<0>();
  a_pull_drops_the_ungrabbed::<LARGE>();
}

fn a_grab_moves_the_element_out<const N: usize>() {
  let mut line = Line::delivered::<N>();
  let element = line.sink(|cx| cx.grab::<Element<N>>(IN).expect("an element"));
  line.sink(|cx| cx.pull(IN).expect("an open port"));
  assert_eq!(line.drops(), 0);
  drop(element);
  line.graph.finish();
  assert_eq!(line.drops(), 1);

  let mut line = Line::delivered::<N>();
  let boxed = line.sink(|cx| cx.grab_any(IN).expect("an element"));
  line.graph.finish();
  assert_eq!(line.drops(), 0);
  drop(boxed.downcast::<Element<N>>().expect("the type of the element"));
  assert_eq!(line.drops(), 1);
}

#[test]
fn a_grabbed_element_belongs_to_the_stage() {
  a_grab_moves_the_element_out::<0>();
  a_grab_moves_the_element_out::<LARGE>();
}

fn a_wrong_grab_drops_the_element<const N: usize>() {
  let mut line = Line::delivered::<N>();
  let refused = line.sink(|cx| cx.grab::<u8>(IN)).expect_err("another type");
  assert_eq!(refused.to_string(), "stream element type mismatch on grab");
  assert_eq!(line.drops(), 1);
  let empty = line.sink(|cx| cx.grab::<Element<N>>(IN)).err().expect("no element");
  assert_eq!(empty.to_string(), "cannot grab empty port");
}

#[test]
fn a_grab_of_another_type_uses_the_element_up() {
  a_wrong_grab_drops_the_element::<0>();
  a_wrong_grab_drops_the_element::<LARGE>();
}

fn a_cancellation_drops_the_element<const N: usize>() {
  for mut line in [Line::pending::<N>(), Line::delivered::<N>()] {
    assert_eq!(line.drops(), 0);
    line.sink(|cx| cx.cancel(IN, None));
    assert_eq!(line.drops(), 1);
    assert!(!line.graph.connection(0).has_any_payload());
  }
}

#[test]
fn a_cancellation_of_an_open_upstream_drops_the_element() {
  a_cancellation_drops_the_element::<0>();
  a_cancellation_drops_the_element::<LARGE>();
}

fn a_late_cancellation_drops_only_a_pending_element<const N: usize>() {
  let mut pending = Line::pending::<N>();
  pending.source(|cx| cx.complete(OUT));
  pending.sink(|cx| cx.cancel(IN, None));
  assert_eq!(pending.drops(), 1);

  let mut delivered = Line::delivered::<N>();
  delivered.source(|cx| cx.complete(OUT));
  delivered.sink(|cx| cx.cancel(IN, None));
  assert_eq!(delivered.drops(), 0);
  delivered.sink(|cx| cx.grab::<Element<N>>(IN).map(drop).expect("the element is still there"));
  assert_eq!(delivered.drops(), 1);
}

#[test]
fn a_cancellation_after_the_end_keeps_a_delivered_element() {
  a_late_cancellation_drops_only_a_pending_element::<0>();
  a_late_cancellation_drops_only_a_pending_element::<LARGE>();
}

fn an_end_drops_nothing<const N: usize>(end: fn(&mut StageContext<'_>)) {
  for mut line in [Line::pending::<N>(), Line::delivered::<N>()] {
    line.source(end);
    assert_eq!(line.drops(), 0);
    line.settle();
    assert_eq!(line.drops(), 0);
    let element = line.sink(|cx| cx.grab::<Element<N>>(IN).expect("the element outlives the end"));
    assert_eq!(line.drops(), 0);
    drop(element);
    assert_eq!(line.drops(), 1);
  }
}

#[test]
fn a_completion_drops_nothing() {
  an_end_drops_nothing::<0>(|cx| cx.complete(OUT));
  an_end_drops_nothing::<LARGE>(|cx| cx.complete(OUT));
}

#[test]
fn a_failure_drops_nothing() {
  an_end_drops_nothing::<0>(|cx| cx.fail(OUT, failure()));
  an_end_drops_nothing::<LARGE>(|cx| cx.fail(OUT, failure()));
}

fn a_refused_push_drops_the_element<const N: usize>() {
  let mut ignored = Line::new(|_| Ok(()));
  ignored.sink(|cx| cx.cancel(IN, None));
  ignored.push::<N>(false);
  assert_eq!(ignored.drops(), 1, "the sink has cancelled");
  assert!(!ignored.graph.connection(0).has_any_payload());

  let mut twice = Line::pending::<N>();
  let second = Element::<N> { drops: twice.drops.clone(), panics: false, _bytes: [0; N] };
  assert!(twice.source(|cx| cx.push(OUT, second)).is_err(), "there was demand for one element");
  assert_eq!(twice.drops(), 1, "the first element stays");
  assert!(twice.graph.connection(0).has_any_payload());
}

#[test]
fn a_push_that_is_ignored_or_refused_drops_its_element_at_once() {
  a_refused_push_drops_the_element::<0>();
  a_refused_push_drops_the_element::<LARGE>();
}

fn the_end_of_the_graph_drops_the_element<const N: usize>() {
  for mut line in [Line::pending::<N>(), Line::delivered::<N>()] {
    line.graph.finish();
    assert_eq!(line.drops(), 1);
    assert!(!line.graph.connection(0).has_any_payload());
  }
  for line in [Line::pending::<N>(), Line::delivered::<N>()] {
    let Line { graph, drops } = line;
    drop(graph);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
  }
}

#[test]
fn a_graph_that_is_finished_or_dropped_drops_the_element() {
  the_end_of_the_graph_drops_the_element::<0>();
  the_end_of_the_graph_drops_the_element::<LARGE>();
}

fn stopped_stages_leave_a_grabbable_element<const N: usize>() {
  let mut line = Line::delivered::<N>();
  line.source(|cx| cx.complete(OUT));
  line.settle();
  line.sink(|cx| cx.set_keep_going(false));
  assert!(line.graph.is_completed(), "both stages have stopped");
  assert!(line.graph.connection(0).has_available_element());
  assert_eq!(line.drops(), 0);
  line.graph.finish();
  assert_eq!(line.drops(), 1);
}

/// `GraphInterpreter.scala:814-817`.
#[test]
fn an_element_that_can_be_grabbed_outlives_both_stages() {
  stopped_stages_leave_a_grabbable_element::<0>();
  stopped_stages_leave_a_grabbable_element::<LARGE>();
}

fn a_panic_in_a_handler_drops_once<const N: usize>() {
  let after_grab: OnPush = |cx| {
    let _element = cx.grab::<Element<N>>(IN)?;
    panic!("the user function");
  };
  let before_grab: OnPush = |_| panic!("the user function");
  for on_push in [after_grab, before_grab] {
    let mut line = Line::new(on_push);
    line.push::<N>(false);
    line.settle();
    assert_eq!(line.drops(), 1);
    assert!(!line.graph.connection(0).has_any_payload());
    assert!(line.graph.port_state(0).in_closed, "the stage failed");
    line.graph.finish();
    assert_eq!(line.drops(), 1);
  }
}

#[test]
fn a_panic_in_a_handler_drops_the_element_once() {
  a_panic_in_a_handler_drops_once::<0>();
  a_panic_in_a_handler_drops_once::<LARGE>();
}

fn a_panic_in_drop_fails_the_stage<const N: usize>() {
  let mut line = Line::new(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
  line.push::<N>(true);
  line.settle();
  assert_eq!(line.drops(), 1, "the connection was empty when the destructor ran");
  assert!(!line.graph.connection(0).has_any_payload());
  assert!(line.graph.port_state(0).in_closed, "the stage failed");
  line.graph.finish();
  assert_eq!(line.drops(), 1);
}

#[test]
fn a_panic_in_the_drop_of_an_element_fails_the_stage_and_drops_it_once() {
  a_panic_in_drop_fails_the_stage::<0>();
  a_panic_in_drop_fails_the_stage::<LARGE>();
}

fn a_panic_in_drop_keeps_nothing_in_a_finished_graph<const N: usize>() {
  for delivered in [false, true] {
    let mut line = Line::new(|_| Ok(()));
    line.push::<N>(true);
    if delivered {
      line.settle();
    }
    line.graph.finish();
    assert_eq!(line.drops(), 1);
    for stage in [SOURCE, SINK] {
      assert_eq!(line.graph.stage(stage).post_stop_count(), 1);
    }
    let connection = line.graph.connection(0);
    assert!(!connection.has_any_payload());
    assert_eq!((connection.out_owner(), connection.in_owner()), (None, None));
  }
}

/// `finish` clears every connection (`GraphInterpreter.scala:398-409`), also behind such an element (#3885).
#[test]
fn a_panic_in_the_drop_of_an_element_keeps_nothing_in_a_finished_graph() {
  a_panic_in_drop_keeps_nothing_in_a_finished_graph::<0>();
  a_panic_in_drop_keeps_nothing_in_a_finished_graph::<LARGE>();
}

#[test]
fn a_connection_carries_elements_of_different_types_in_turn() {
  let mut line = Line::new(|_| Ok(()));
  for round in 0..3_u64 {
    line.source(|cx| cx.push(OUT, round).expect("demand"));
    line.settle();
    assert_eq!(line.sink(|cx| cx.grab::<u64>(IN)).expect("a number"), round);
    line.sink(|cx| cx.pull(IN).expect("an open port"));
    line.settle();

    line.push::<0>(false);
    line.settle();
    drop(line.sink(|cx| cx.grab::<Element<0>>(IN)).expect("a small element"));
    line.sink(|cx| cx.pull(IN).expect("an open port"));
    line.settle();

    line.push::<LARGE>(false);
    line.settle();
    drop(line.sink(|cx| cx.grab::<Element<LARGE>>(IN)).expect("a large element"));
    line.sink(|cx| cx.pull(IN).expect("an open port"));
    line.settle();
    assert_eq!(line.drops(), 2 * (round as usize + 1));
  }
}
