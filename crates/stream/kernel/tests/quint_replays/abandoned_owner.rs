// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Materializations that fail while they hold three user values, and a source that nobody runs.

use fraktor_stream_domain::graph_ops::GraphWiringError;
use fraktor_stream_kernel::kernel::{
  dsl::{Flow, RunnableGraph, Source},
  error::StreamError,
  graph_ops::GraphDsl,
  operators::{value_presented::IterableSource, SinkStage},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  traversal::{MatValue, NotUsed, TraversalBuilder},
};

use super::{
  buffer_owner::{sink_of, End, Owner},
  marked_value::{Journal, Marked, Seats},
  resting_system::RestingSystem,
};

/// Hands `owner` the three values in the materialization that it abandons, which fails with the given failure.
pub(crate) fn abandoned(owner: Owner, values: [Marked; 3], journal: &Journal) -> End {
  if owner == Owner::IterableDropped {
    let source = IterableSource::new(values.into());
    return Box::new(move |_| {
      drop(source);
      true
    });
  }
  let (system, journal) = (RestingSystem::on_this_thread(), journal.clone());
  Box::new(move |failure| {
    let last = Last { seats: Seats::new(values), journal: journal.clone(), failure: failure.clone() };
    let materializer = &system.materializer;
    let outcome = match owner {
      | Owner::MatSlots => graph(last).expect("a closed graph").run(materializer).map(drop),
      | _ => {
        let traversal = traversal(owner, last).build_traversal().expect("a traversal");
        materializer.materialize_traversal(&traversal).map(drop)
      },
    };
    let heard = outcome.is_err_and(|error| error.to_string() == failure.to_string());
    if heard {
      journal.signalled();
    }
    heard
  })
}

/// What the last stage of a materialization does when it is created: it fails.
struct Last {
  seats: Seats,
  journal: Journal,
  failure: StreamError,
}

impl Last {
  fn fail<T>(&self) -> Result<T, StreamError> {
    assert!(self.seats.are_empty(), "the materialization holds every value");
    assert_eq!(self.journal.events(), [], "the materialization holds every value");
    Err(self.failure.clone())
  }
}

impl SinkStage for Last {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    _: usize,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    self.fail()
  }
}

/// Three operators and a sink in one builder, which keeps the materialized values in its slots until all of them are
/// there.
fn graph(last: Last) -> Result<RunnableGraph<NotUsed>, GraphWiringError> {
  let value = |number| {
    let seats = last.seats.clone();
    move |_: NotUsed| seats.take(number)
  };
  let source = Source::<Marked>::never().map_materialized_value(value(0));
  let flow = |number| Flow::from_function(|element: Marked| element).map_materialized_value(value(number));
  let (second, third) = (flow(1), flow(2));
  let mut builder = GraphDsl::new();
  let (outlet, first_value) = source.graph().add_to(&mut builder)?;
  let (second, second_value) = second.graph().add_to(&mut builder)?;
  let (third, third_value) = third.graph().add_to(&mut builder)?;
  let (inlet, no_value) = sink_of(last).graph().add_to(&mut builder)?;
  builder.connect(outlet, second.inlet())?;
  builder.connect(second.outlet(), third.inlet())?;
  builder.connect(third.outlet(), inlet)?;
  for value in [first_value, second_value, third_value] {
    builder.discard(value)?;
  }
  builder.build(no_value).map(RunnableGraph::from_graph)
}

/// A handler that holds a value of the user.
struct Handler {
  _value: Marked,
}

impl InHandler for Handler {
  fn on_push(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl OutHandler for Handler {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

/// A traversal that fails at its last stage with three values on its stack, or in the creation of a stage with three
/// inlets or outlets that has set its handlers.
fn traversal(owner: Owner, last: Last) -> TraversalBuilder {
  let (ins, outs) = match owner {
    | Owner::StageInHandlers => (3, 0),
    | Owner::StageOutHandlers => (0, 3),
    | _ => (0, 0),
  };
  let wires = ins + outs;
  let mut builder = TraversalBuilder::new(wires);
  if owner == Owner::MatValueStack {
    for (module, number) in (0..3).zip(0..) {
      let seats = last.seats.clone();
      builder.push_atomic(module, 0, 0, move |inlets, outlets, _| {
        Ok((StageLogic::new(inlets, outlets), MatValue::new(seats.take(number))))
      });
    }
  }
  builder.push_atomic(3, ins, outs, move |inlets, outlets, _| {
    let mut logic = StageLogic::new(inlets, outlets);
    for (port, number) in (0..ins).zip(0..) {
      logic.set_in_handler(port, Box::new(Handler { _value: last.seats.take(number) }));
    }
    for (port, number) in (0..outs).zip(0..) {
      logic.set_out_handler(port, Box::new(Handler { _value: last.seats.take(number) }));
    }
    last.fail()
  });
  // The other side of the ports, which the traversal never reaches.
  builder.push_atomic(4, outs, ins, |_, _, _| Err(StreamError::from_message("the traversal goes on")));
  (0..wires).for_each(|port| builder.wire_out(port, port).expect("a wire"));
  builder.complete().expect("a closed traversal");
  builder
}
