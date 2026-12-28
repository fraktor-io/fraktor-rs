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

//! What a running graph allocates for each element (#101).
//!
//! Not a port of a Pekko case. Pekko overwrites one slot per connection
//! (`GraphInterpreter.scala:117-127`), so a fused graph allocates nothing for the slot itself.

extern crate fraktor_actor;

use std::{
  alloc::{GlobalAlloc, Layout, System},
  cell::Cell,
  marker::PhantomData,
};

use fraktor_stream_kernel::{
  async_time::FlowWithContext,
  kernel::{
    dsl::Flow,
    error::StreamError,
    graph_ops::{GraphDsl, GraphFragment, GraphStage, IslandGraph},
    interpreter::{Connection, GraphInterpreter},
    shape::{Inlet, InletId, Outlet, OutletId},
    stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
    traversal::NotUsed,
  },
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const EVENTS: usize = 100;
/// A multiple of the batch that crosses an island boundary.
const ELEMENTS: u64 = 960;

/// An element with its context, as `FlowWithContext` takes it.
type Number = (u64, ());

thread_local! {
  static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
}

struct CountingAllocator;

// SAFETY: every call is forwarded to the system allocator unchanged. The default `alloc_zeroed` and
// `realloc` call `alloc`, so they are counted too.
unsafe impl GlobalAlloc for CountingAllocator {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    ALLOCATIONS.set(ALLOCATIONS.get() + 1);
    // SAFETY: the caller's layout is passed on as given.
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, address: *mut u8, layout: Layout) {
    // SAFETY: the pointer came from the system allocator with the same layout.
    unsafe { System.dealloc(address, layout) }
  }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

/// Returns how often `work` allocates on this thread.
fn allocations(work: impl FnOnce()) -> usize {
  let before = ALLOCATIONS.get();
  work();
  ALLOCATIONS.get() - before
}

/// Which numbers the source pushes in a box, as `emit_multiple` does behind its first element.
type InBox = fn(u64) -> bool;

/// Pushes the numbers up to `end`, then completes.
#[derive(Clone)]
struct Numbers {
  next: u64,
  end: u64,
  in_box: InBox,
}

impl OutHandler for Numbers {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.next == self.end {
      cx.complete(OUT);
      return Ok(());
    }
    self.next += 1;
    let element: Number = (self.next, ());
    if (self.in_box)(self.next) { cx.push_any(OUT, Box::new(element)) } else { cx.push(OUT, element) }
      .map_err(StreamError::from_protocol)
  }
}

impl GraphStage for Numbers {
  type Mat = NotUsed;
  type Shape = Outlet<Number>;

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
    inlets: Vec<usize>,
    outlets: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(inlets, outlets);
    logic.set_out_handler(0, Box::new(self.clone()));
    Ok((logic, NotUsed))
  }
}

/// What the sink does with an element before it pulls the next one.
type Take = fn(&mut StageContext<'_>) -> Result<(), StreamError>;

struct Drain<T> {
  take: Take,
  _elements: PhantomData<fn(T)>,
}

impl<T> Drain<T> {
  const fn new(take: Take) -> Self {
    Self { take, _elements: PhantomData }
  }
}

impl<T: 'static> InHandler for Drain<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    (self.take)(cx)?;
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

impl<T: 'static> GraphStage for Drain<T> {
  type Mat = NotUsed;
  type Shape = Inlet<T>;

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
    inlets: Vec<usize>,
    outlets: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(inlets, outlets);
    logic.set_in_handler(0, Box::new(Self::new(self.take)));
    logic.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
    Ok((logic, NotUsed))
  }
}

fn grab_typed<T: Send + 'static>(cx: &mut StageContext<'_>) -> Result<(), StreamError> {
  cx.grab::<T>(IN).map(drop)
}

fn grab_erased(cx: &mut StageContext<'_>) -> Result<(), StreamError> {
  cx.grab_any(IN).map(drop).ok_or_else(|| StreamError::from_message("no element"))
}

/// `numbers ~> flow ~> drain`, with an island boundary behind the source if `crosses`.
fn graph<T: Send + 'static>(
  flow: &Flow<Number, T, NotUsed>,
  numbers: Numbers,
  take: Take,
  crosses: bool,
) -> IslandGraph {
  let mut dsl = GraphDsl::new();
  let source = GraphFragment::from_stage(numbers);
  let source = if crosses { source.async_boundary() } else { source };
  let (from, _) = source.add_to(&mut dsl).expect("the source");
  let (through, _) = flow.graph().add_to(&mut dsl).expect("the flow");
  let to = dsl.add(Drain::<T>::new(take));
  dsl.connect(from, through.inlet()).expect("wire");
  dsl.connect(through.outlet(), to).expect("wire");
  let closed = dsl.build_closed().expect("a closed graph");
  assert_eq!(closed.cross_island_edge_count(), usize::from(crosses));
  closed.materialize_islands(&MaterializationEnv::empty()).expect("islands").0
}

/// Returns what `ELEMENTS` more elements add to the allocations of a whole run.
fn added_by_elements<T: Send + 'static>(flow: &Flow<Number, T, NotUsed>, take: Take, crosses: bool) -> usize {
  added_by_some_in_boxes(flow, take, crosses, |_| false)
}

fn added_by_some_in_boxes<T: Send + 'static>(
  flow: &Flow<Number, T, NotUsed>,
  take: Take,
  crosses: bool,
  in_box: InBox,
) -> usize {
  let run = |end| {
    allocations(|| {
      let mut graph = graph(flow, Numbers { next: 0, end, in_box }, take, crosses);
      graph.init();
      while !graph.is_completed() {
        assert!(graph.execute(EVENTS, EVENTS) > 0, "the graph goes on until it completes");
      }
    })
  };
  let (short, long) = (run(ELEMENTS), run(2 * ELEMENTS));
  long - short
}

fn doubled() -> Flow<Number, u64, NotUsed> {
  Flow::from_function(|(value, ()): Number| value * 2)
}

/// `source ~> map ~> filter ~> sink`, where the filter passes every second element.
#[test]
fn a_linear_pipeline_allocates_nothing_for_an_element() {
  let mapped = Flow::from_function(|(value, ()): Number| (value + 1, ()));
  let kept = FlowWithContext::from_tuples(mapped).filter(|value| value % 2 == 0).as_flow();
  assert_eq!(added_by_elements(&kept, grab_typed::<Number>, false), 0);
}

#[test]
fn an_element_that_nobody_grabs_costs_no_allocation() {
  assert_eq!(added_by_elements(&doubled(), |_| Ok(()), false), 0);
}

/// A stage that takes the element in a box pays for that box, as it did when every push made one.
#[test]
fn an_element_that_is_grabbed_in_a_box_costs_one_allocation() {
  assert_eq!(added_by_elements(&doubled(), grab_erased, false), ELEMENTS as usize);
}

/// The downstream island requests 8 elements at a time, half of its buffer. Each time the two islands
/// allocate the run, its memory and one input for the elements, and one input for the request.
#[test]
fn an_element_that_crosses_an_island_costs_no_allocation() {
  let requests = ELEMENTS as usize / 8;
  let added = added_by_elements(&doubled(), grab_typed::<u64>, true);
  assert_eq!(added, 4 * requests);
}

/// The downstream island takes a whole batch before its sink pulls again, so both batches hold typed elements and boxes
/// at once. A batch allocates one block more for its boxes, and the input buffer uses its own again.
#[test]
fn a_box_among_typed_elements_costs_only_itself() {
  let requests = ELEMENTS as usize / 8;
  let mixes: [(InBox, usize); 4] = [
    (|number| number % 8 == 0, 1),
    (|number| number % 8 == 1, 1),
    (|number| number % 8 != 1, 7),
    (|number| number % 2 == 0, 4),
  ];
  for (in_box, boxes) in mixes {
    let added = added_by_some_in_boxes(&doubled(), grab_typed::<u64>, true, in_box);
    assert_eq!(added, (4 + 1 + boxes) * requests, "{boxes} of 8 elements are in a box");
  }
}

#[test]
fn a_large_element_keeps_its_own_box() {
  let large = Flow::from_function(|(value, ()): Number| [value; 9]);
  assert_eq!(added_by_elements(&large, grab_typed::<[u64; 9]>, false), ELEMENTS as usize);
}

struct Silent;

impl OutHandler for Silent {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl InHandler for Silent {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

/// `source ~> sink` with demand, and with an element that the sink has not seen yet if `pending`.
fn with_demand(pending: bool) -> GraphInterpreter {
  let mut source = StageLogic::new(vec![], vec![0]);
  source.set_out_handler(0, Box::new(Silent));
  let mut sink = StageLogic::new(vec![0], vec![]);
  sink.set_in_handler(0, Box::new(Silent));
  let mut graph = GraphInterpreter::new(vec![source, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  graph.init();
  graph.with_stage_context(1, |cx| cx.pull(IN).expect("an open port")).expect("the sink");
  graph.execute(EVENTS);
  if pending {
    graph.with_stage_context(0, |cx| cx.push(OUT, 1_u64).expect("demand")).expect("the source");
  }
  assert_eq!(graph.connection(0).has_any_payload(), pending);
  graph
}

fn of_cancel(mut graph: GraphInterpreter) -> usize {
  allocations(|| graph.with_stage_context(1, |cx| cx.cancel(IN, None)).expect("the sink"))
}

fn of_finish(mut graph: GraphInterpreter) -> usize {
  allocations(|| graph.finish())
}

#[test]
fn discarding_an_element_allocates_nothing() {
  assert_eq!(of_cancel(with_demand(true)), of_cancel(with_demand(false)));
  assert_eq!(of_finish(with_demand(true)), of_finish(with_demand(false)));
}
