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

//! `Source.tick` (`GraphStages.scala:244-283`).

use alloc::{boxed::Box, vec, vec::Vec};
use core::time::Duration;

use fraktor_actor_kernel::kernel::actor::scheduler::Cancellable;
use fraktor_stream_domain::async_time::{TickSourceStart, TickSourceState};

use crate::kernel::{
  async_time::{StageTimers, TimerHandler, TimerKey},
  attributes::Attributes,
  error::StreamError,
  operators::SourceStage,
  shape::OutletId,
  stage::{callback::AsyncCallback, CreateContext, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
};

const OUT: OutletId = OutletId::new(0);

/// A source that emits `tick` again and again, and drops the ticks that meet no demand.
pub(crate) struct TickSource<T> {
  initial_delay: Duration,
  interval: Duration,
  tick: T,
}

impl<T> TickSource<T> {
  pub(crate) const fn new(initial_delay: Duration, interval: Duration, tick: T) -> Self {
    Self { initial_delay, interval, tick }
  }
}

struct Shared {
  state: TickSourceState,
  /// Completes the stage. It exists from the start of the stage (`cancelCallback`).
  complete: Option<AsyncCallback<()>>,
}

/// The stage as its holder sees it (`logic ... with Cancellable`).
struct TickCancellable(Arc<LockCell<Shared>>);

impl Cancellable for TickCancellable {
  fn cancel(&self) -> bool {
    let (answer, complete) = self.0.with(|shared| {
      let (state, answer) = shared.state.cancel();
      shared.state = state;
      (answer, shared.complete.clone())
    });
    if let Some(complete) = complete.filter(|_| answer.is_accepted()) {
      complete.invoke(());
    }
    answer.is_accepted()
  }

  fn is_cancelled(&self) -> bool {
    self.0.with(|shared| shared.state.is_cancelled())
  }
}

/// `eagerTerminateOutput`: a demand waits for the next tick.
struct AwaitTick;

impl OutHandler for AwaitTick {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct Ticker<T> {
  shared: Arc<LockCell<Shared>>,
  tick: T,
}

impl<T: Clone + Send + 'static> TimerHandler for Ticker<T> {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, _key: TimerKey) -> Result<(), StreamError> {
    let demanded = cx.is_available_out(OUT);
    if self.shared.with(|shared| shared.state.delivers_tick(demanded)) {
      cx.push(OUT, self.tick.clone()).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }
}

/// `preStart`. A source that its holder has cancelled completes, whatever its interval is.
fn start(
  cx: &mut StageContext<'_>,
  shared: &LockCell<Shared>,
  timers: &StageTimers,
  (initial_delay, interval): (Duration, Duration),
) -> Result<(), StreamError> {
  let complete = cx.async_callback(|cx, ()| {
    cx.complete_stage();
    Ok(())
  });
  let start = shared.with(|shared| {
    let (state, start) = shared.state.start();
    *shared = Shared { state, complete: Some(complete) };
    start
  });
  match start {
    | TickSourceStart::Run => {
      timers.schedule_with_fixed_delay(TimerKey::STAGE, initial_delay, interval).map_err(StreamError::from_error)
    },
    | TickSourceStart::Complete => {
      cx.complete_stage();
      Ok(())
    },
  }
}

impl<T: Clone + Send + Sync + 'static> SourceStage for TickSource<T> {
  type Mat = Arc<dyn Cancellable>;

  fn initial_attributes(&self) -> Attributes {
    Attributes::name("tickSource")
  }

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let (Some(registry), Some(stage_id)) = (cx.env().timers(), cx.stage_id()) else {
      return Err(StreamError::from_message("Source.tick needs the stage timers of a running stream"));
    };
    let mut logic = StageLogic::new(Vec::new(), vec![out_conn]);
    logic.set_attributes(cx.inherited());
    let shared = Arc::new(LockCell::new(Shared { state: TickSourceState::new(), complete: None }));
    let (starting, timers, delays) =
      (shared.clone(), registry.stage_timers(stage_id), (self.initial_delay, self.interval));
    logic.set_pre_start(move |cx| start(cx, &starting, &timers, delays));
    logic.set_out_handler(OUT.index(), Box::new(AwaitTick));
    registry.install(&mut logic, stage_id, Box::new(Ticker { shared: shared.clone(), tick: self.tick.clone() }));
    let cancellable: Box<dyn Cancellable> = Box::new(TickCancellable(shared));
    Ok((logic, Arc::from(cancellable)))
  }
}
