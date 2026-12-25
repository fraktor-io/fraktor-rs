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

//! What a materialized `Traversal` runs, and what a failed one leaves behind.

mod support {
  mod test_system;

  pub(super) use test_system::TestSystem;
}

use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_stream_kernel::{
  async_time::{ManualClock, SharedClock, StageTimerRegistry, TimerKey},
  kernel::{
    error::StreamError,
    materializer::StreamMaterializer,
    shape::{InletId, OutletId},
    stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
    traversal::{MatValue, TraversalBuilder},
  },
};
use support::TestSystem;

type Received = Arc<Mutex<Vec<(&'static str, i32)>>>;

struct Single(i32);

impl OutHandler for Single {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.push(OutletId::new(0), self.0).map_err(StreamError::from_protocol)?;
    cx.complete_stage();
    Ok(())
  }
}

struct Collect(&'static str, Received);

impl InHandler for Collect {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<i32>(InletId::new(0))?;
    self.1.lock().unwrap().push((self.0, element));
    Ok(())
  }
}

/// A source of `element` and a sink named `name` that are wired to each other, the sink first.
fn pair(name: &'static str, element: i32, received: &Received) -> TraversalBuilder {
  let received = received.clone();
  let mut builder = TraversalBuilder::new(1);
  builder.push_atomic(1, 1, 0, move |ins, outs, _| {
    let mut logic = StageLogic::new(ins, outs);
    logic.set_in_handler(0, Box::new(Collect(name, received.clone())));
    logic.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    Ok((logic, MatValue::not_used()))
  });
  builder.push_atomic(2, 0, 1, move |ins, outs, _| {
    let mut logic = StageLogic::new(ins, outs);
    logic.set_out_handler(0, Box::new(Single(element)));
    Ok((logic, MatValue::not_used()))
  });
  builder.wire_out(0, 0).unwrap();
  builder.add_keep_none();
  builder
}

#[test]
fn an_imported_traversal_keeps_its_own_wires() {
  let (mut system, supervisor) = TestSystem::start("ImportedTraversal");
  let received = Received::default();
  let mut graph = pair("first", 1, &received);
  graph.import_steps(pair("second", 2, &received));
  graph.add_keep_none();
  graph.complete().unwrap();

  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  materializer.materialize_traversal(&graph.build_traversal().unwrap()).unwrap();
  system.run_until_idle();

  let mut received = received.lock().unwrap().clone();
  received.sort_unstable();
  assert_eq!(received, [("first", 1), ("second", 2)]);
}

#[test]
fn a_factory_that_fails_or_panics_leaves_no_timer_of_the_stages_before_it() {
  type Last = fn(&CreateContext<'_>) -> Result<(StageLogic, MatValue), StreamError>;
  let endings: [(&str, Last); 2] =
    [("fails", |_| Err(StreamError::from_message("the factory fails"))), ("panics", |_| panic!("the factory panics"))];
  for (how, last) in endings {
    let (_system, supervisor) = TestSystem::start("FailingFactory");
    let clock = SharedClock::new(Arc::new(ManualClock::new(Duration::ZERO)));
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor).with_clock(clock);
    let timers: Arc<Mutex<Option<StageTimerRegistry>>> = Arc::default();
    let slot = timers.clone();
    let mut builder = TraversalBuilder::linear();
    builder.push_atomic(1, 0, 0, move |ins, outs, cx| {
      let registry = cx.env().timers().expect("the timers of the island").clone();
      registry.stage_timers(0).schedule_once(TimerKey::STAGE, Duration::from_secs(1));
      assert_eq!(registry.queued(), 1);
      *slot.lock().unwrap() = Some(registry);
      Ok((StageLogic::new(ins, outs), MatValue::not_used()))
    });
    builder.push_atomic(2, 0, 0, move |_, _, cx| last(cx));
    builder.add_keep_none();
    builder.complete().unwrap();
    let traversal = builder.build_traversal().unwrap();

    let result = catch_unwind(AssertUnwindSafe(|| materializer.materialize_traversal(&traversal).map(drop)));

    assert!(!matches!(result, Ok(Ok(()))), "a factory that {how} fails the materialization");
    let timers = timers.lock().unwrap();
    assert_eq!(timers.as_ref().expect("the first stage was created").queued(), 0, "a factory that {how}");
  }
}
