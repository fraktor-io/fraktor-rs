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

//! Idle timeout over both directions of a [`BidiFlow`](crate::kernel::graph_ops::BidiFlow)
//! (`Timers.IdleTimeoutBidi`, `Timers.scala:168-208`).

use alloc::{boxed::Box, vec::Vec};
use core::{marker::PhantomData, time::Duration};

use fraktor_stream_domain::async_time::{IdleDeadline, TimeoutCheckInterval};

use super::{StreamTimeoutError, StreamTimeoutKind};
use crate::kernel::{
  async_time::{protocol_failure, SharedClock, StageTimers, TimerHandler, TimerKey},
  attributes::Attributes,
  error::StreamError,
  graph_ops::GraphStage,
  shape::{BidiShape, FlowShape, Inlet, InletId, Outlet, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
  traversal::NotUsed,
};

/// The one deadline of both directions.
#[derive(Clone)]
struct JointDeadline {
  timeout_nanos: i64,
  deadline: Arc<LockCell<IdleDeadline>>,
  timers: StageTimers,
}

impl JointDeadline {
  fn new(timeout: Duration, timers: StageTimers) -> Self {
    let timeout_nanos = SharedClock::nanos_of(timeout);
    let deadline = Arc::new(LockCell::new(IdleDeadline::start(timers.now_nanos(), timeout_nanos)));
    Self { timeout_nanos, deadline, timers }
  }

  /// Counts from now on and looks at the deadline at every check interval.
  fn start(&self) -> Result<(), StreamError> {
    let started = IdleDeadline::start(self.timers.now_nanos(), self.timeout_nanos);
    self.deadline.with(|deadline| *deadline = started);
    let interval = Duration::from_nanos(TimeoutCheckInterval::of(self.timeout_nanos).unsigned_abs());
    self.timers.schedule_with_fixed_delay(TimerKey::STAGE, interval, interval).map_err(StreamError::from_error)
  }

  fn on_activity(&self) {
    let now = self.timers.now_nanos();
    self.deadline.with(|deadline| *deadline = deadline.on_activity(now, self.timeout_nanos));
  }

  fn is_expired(&self) -> bool {
    let now = self.timers.now_nanos();
    self.deadline.with(|deadline| deadline.is_expired(now))
  }
}

/// One direction, which completes and cancels on its own.
struct Channel {
  index: usize,
  joint: JointDeadline,
}

impl InHandler for Channel {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.joint.on_activity();
    let element = cx
      .grab_any(InletId::new(self.index))
      .ok_or_else(|| StreamError::from_message("bidirectional idle timeout: no element to grab"))?;
    cx.push_any(OutletId::new(self.index), element).map_err(protocol_failure)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.complete(OutletId::new(self.index));
    Ok(())
  }
}

impl OutHandler for Channel {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(InletId::new(self.index)).map_err(protocol_failure)
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    cx.cancel(InletId::new(self.index), cause);
    Ok(())
  }
}

struct DeadlineCheck {
  timeout: Duration,
  joint: JointDeadline,
}

impl TimerHandler for DeadlineCheck {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, _key: TimerKey) -> Result<(), StreamError> {
    if self.joint.is_expired() {
      cx.fail_stage(StreamError::no_stack_trace(StreamTimeoutError::new(StreamTimeoutKind::Idle, self.timeout)));
    }
    Ok(())
  }
}

/// Fails the stream when no element passes in either direction for `timeout`.
pub(crate) struct IdleTimeoutBidiStage<I, O> {
  timeout: Duration,
  _ports: PhantomData<fn(I) -> O>,
}

impl<I, O> IdleTimeoutBidiStage<I, O> {
  pub(crate) const fn new(timeout: Duration) -> Self {
    Self { timeout, _ports: PhantomData }
  }
}

impl<I: Send + 'static, O: Send + 'static> GraphStage for IdleTimeoutBidiStage<I, O> {
  type Mat = NotUsed;
  type Shape = BidiShape<I, I, O, O>;

  fn initial_attributes(&self) -> Attributes {
    Attributes::name("idleTimeoutBidi")
  }

  fn inlet_count(&self) -> usize {
    2
  }

  fn outlet_count(&self) -> usize {
    2
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    BidiShape::new(
      FlowShape::new(Inlet::new(stage, 0), Outlet::new(stage, 0)),
      FlowShape::new(Inlet::new(stage, 1), Outlet::new(stage, 1)),
    )
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let (Some(registry), Some(stage_id)) = (cx.env().timers(), cx.stage_id()) else {
      return Err(StreamError::from_message("idleTimeoutBidi needs the stage timers of a running stream"));
    };
    let joint = JointDeadline::new(self.timeout, registry.stage_timers(stage_id));
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_label("IdleTimeoutBidi");
    logic.set_attributes(cx.inherited());
    for index in 0..2 {
      logic.set_in_handler(index, Box::new(Channel { index, joint: joint.clone() }));
      logic.set_out_handler(index, Box::new(Channel { index, joint: joint.clone() }));
    }
    let started = joint.clone();
    logic.set_pre_start(move |_cx| started.start());
    registry.install(&mut logic, stage_id, Box::new(DeadlineCheck { timeout: self.timeout, joint }));
    Ok((logic, NotUsed))
  }
}
