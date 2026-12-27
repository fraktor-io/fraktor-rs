// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Reliable delivery for one association (SystemMessageDelivery.scala:83-330).

#[cfg(test)]
#[path = "system_message_delivery_stage_test.rs"]
mod tests;

use alloc::{boxed::Box, vec::Vec};
use core::time::Duration;

use fraktor_actor_kernel::kernel::sync::{Arc, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;
use fraktor_remote_kernel_domain::{artery_control_stage::delivery_expired, system_message::ReplyKind};
use fraktor_stream_kernel::{
  async_time::{SharedClock, StageTimers, TimerHandler, TimerKey},
  kernel::{
    error::StreamError,
    operators::{FlowStage, TypedFlowStage},
    shape::{InletId, OutletId},
    stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
    traversal::NotUsed,
  },
};

use super::handles::{ControlMessageObserver, ControlMessageSubject};
use crate::kernel::{
  sync::LockCell,
  system_message::{
    delivery::{SystemMessageDelivery, TakeOutcome},
    SystemMessageEnvelope, SystemMessageReply,
  },
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

type Quarantine<M> = dyn Fn(Vec<M>) + Send + Sync;

/// Sequences reliable messages and resends the unacknowledged prefix on the materializer clock.
pub struct SystemMessageDeliveryStage<M> {
  peer: u64,
  capacity: u64,
  interval: Duration,
  give_up: Duration,
  subject: ControlMessageSubject<SystemMessageReply>,
  quarantine: Arc<Quarantine<M>>,
}

impl<M> SystemMessageDeliveryStage<M> {
  /// Binds one peer incarnation to its reply subject, delivery window, resend interval and timeout.
  /// On overflow or a stop with pending messages, `quarantine` receives the payloads for dead
  /// letters.
  #[must_use]
  pub fn new(
    peer: u64,
    capacity: u64,
    interval: Duration,
    give_up: Duration,
    subject: ControlMessageSubject<SystemMessageReply>,
    quarantine: impl Fn(Vec<M>) + Send + Sync + 'static,
  ) -> Self {
    Self {
      peer,
      capacity,
      interval,
      give_up,
      subject,
      quarantine: Arc::from(Box::new(quarantine) as Box<Quarantine<M>>),
    }
  }
}

struct State<M> {
  delivery: SystemMessageDelivery<Arc<M>>,
  attached: bool,
  last_ack: i64,
}

// The payload destructor is foreign code, so each step frees what it lets go of after its section.
impl<M> State<M> {
  /// Applies `reply` and returns whether the window is empty and whether the stage stopped.
  fn apply_reply(cell: &LockCell<Self>, reply: SystemMessageReply, now: i64) -> (bool, bool) {
    let mut released = Vec::new();
    cell.with(|s| {
      let d = &mut s.delivery;
      if d.defer_reply(reply) {
        if reply.kind() == ReplyKind::Ack || reply.seq_no().is_at_most(d.window().highest()) {
          s.last_ack = now;
        }
        d.apply_reply_into(&mut released);
      }
      (d.window().is_empty(), d.phase().is_stopped())
    })
  }

  /// Notes the end of the upstream and returns whether the stage stopped.
  fn finish(cell: &LockCell<Self>) -> bool {
    let mut released = Vec::new();
    cell.with(|s| {
      s.delivery.upstream_finished_into(&mut released);
      s.delivery.phase().is_stopped()
    })
  }

  /// Stops the delivery and returns the payloads for the dead letters.
  fn stop(cell: &LockCell<Self>) -> Vec<Arc<M>> {
    let mut released = Vec::new();
    cell.with(|s| {
      s.delivery.stop_into(&mut released);
      s.delivery.take_dead_letters()
    })
  }
}

struct Handler<M> {
  state: Arc<LockCell<State<M>>>,
  timers: StageTimers,
  interval: Duration,
  give_up: Duration,
  quarantine: Arc<Quarantine<M>>,
}

impl<M: Send + Sync + Clone + 'static> Handler<M> {
  fn check_deadline(&self) -> Result<(), StreamError> {
    let now = self.timers.now_nanos();
    let expired = self.state.with(|s| {
      delivery_expired(
        !s.delivery.window().is_empty(),
        now.wrapping_sub(s.last_ack),
        SharedClock::nanos_of(self.give_up),
      )
    });
    if expired {
      return Err(StreamError::from_message("gave up waiting for system message acknowledgement"));
    }
    Ok(())
  }

  fn emit(cx: &mut StageContext<'_>, envelope: SystemMessageEnvelope<Arc<M>>) -> Result<(), StreamError> {
    let copied = SystemMessageEnvelope::new(envelope.seq_no(), envelope.payload().as_ref().clone());
    cx.push(OUT, copied).map_err(StreamError::from_protocol)
  }

  fn try_resend(&self, cx: &mut StageContext<'_>) -> Result<bool, StreamError> {
    if cx.is_available_out(OUT) {
      if let Some(envelope) = self.state.with(|s| s.delivery.resend()) {
        Self::emit(cx, envelope)?;
        return Ok(true);
      }
    }
    Ok(false)
  }

  fn reply(&self, cx: &mut StageContext<'_>, reply: Option<SystemMessageReply>) {
    let Some(reply) = reply else {
      cx.complete_stage();
      return;
    };
    let now = self.timers.now_nanos();
    let (empty, stopped) = State::apply_reply(&self.state, reply, now);
    if empty {
      self.timers.cancel(TimerKey::STAGE);
    }
    if stopped {
      cx.complete_stage();
    }
  }

  fn discard(&self, pending: Vec<Arc<M>>) {
    if !pending.is_empty() {
      (self.quarantine)(pending.into_iter().map(|m| m.as_ref().clone()).collect());
    }
  }

  fn bind(logic: &mut StageLogic, subject: ControlMessageSubject<SystemMessageReply>, make: impl Fn() -> Self) {
    let handler = make();
    let ready = logic.async_callback(move |cx, registered: bool| {
      if !registered {
        cx.complete_stage();
        return Ok(());
      }
      handler.state.with(|s| s.attached = true);
      if cx.is_available_out(OUT) {
        cx.pull(IN).map_err(StreamError::from_protocol)?;
      }
      Ok(())
    });
    let replies = make();
    let callback = logic.async_callback(move |cx, reply| {
      replies.reply(cx, reply);
      Ok(())
    });
    let observer: ControlMessageObserver<SystemMessageReply> =
      Arc::from(Box::new(move |reply: Option<&SystemMessageReply>| callback.invoke(reply.copied()))
        as Box<dyn Fn(Option<&SystemMessageReply>) + Send + Sync>);
    let start = subject.clone();
    let registration = observer.clone();
    logic.set_pre_start(move |_| {
      start.attach_and_signal(registration, ready);
      Ok(())
    });
    let stop = make();
    logic.set_post_stop(move || {
      stop.timers.release();
      subject.detach(observer);
      stop.discard(State::stop(&stop.state));
    });
  }
}

impl<M: Send + Sync + Clone + 'static> InHandler for Handler<M> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let payload = Arc::new(cx.grab::<M>(IN)?);
    if !self.state.with(|s| s.delivery.window().is_full()) {
      self.check_deadline()?;
    }
    let now = self.timers.now_nanos();
    let available = cx.is_available_out(OUT);
    let outcome = self.state.with(|s| {
      let d = &mut s.delivery;
      if d.window().is_empty() {
        s.last_ack = now;
      }
      d.push_system(payload, available)
    });
    match outcome {
      | TakeOutcome::OverflowQuarantined => {
        self.discard(self.state.with(|s| s.delivery.take_dead_letters()));
        cx.pull(IN).map_err(StreamError::from_protocol)
      },
      | TakeOutcome::Sent(envelope) => {
        self.timers.schedule_once(TimerKey::STAGE, self.interval);
        Self::emit(cx, envelope)
      },
      | TakeOutcome::Buffered(_) => {
        self.timers.schedule_once(TimerKey::STAGE, self.interval);
        self.try_resend(cx)?;
        Ok(())
      },
      | TakeOutcome::Expired | TakeOutcome::ClearHandled { .. } => {
        Err(StreamError::from_message("system delivery window closed"))
      },
    }
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if State::finish(&self.state) {
      cx.complete_stage();
    }
    Ok(())
  }
}

impl<M: Send + Sync + Clone + 'static> OutHandler for Handler<M> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.state.with(|s| s.attached) && !self.try_resend(cx)? && !cx.is_closed_in(IN) && !cx.has_been_pulled(IN) {
      cx.pull(IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }
}

impl<M: Send + Sync + Clone + 'static> TimerHandler for Handler<M> {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, _key: TimerKey) -> Result<(), StreamError> {
    self.check_deadline()?;
    if self.state.with(|s| s.delivery.resend_tick()) {
      self.try_resend(cx)?;
    }
    if self.state.with(|s| !s.delivery.window().is_empty()) {
      self.timers.schedule_once(TimerKey::STAGE, self.interval);
    }
    Ok(())
  }
}

impl<M: Send + Sync + Clone + 'static> FlowStage for SystemMessageDeliveryStage<M> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    input: usize,
    output: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new([input].into(), [output].into());
    logic.set_attributes(cx.inherited());

    let (Some(registry), Some(id)) = (cx.env().timers(), cx.stage_id()) else {
      return Err(StreamError::from_message("system delivery requires a timed interpreter"));
    };
    let timers = registry.stage_timers(id);
    let state = State {
      delivery: SystemMessageDelivery::new(Some(self.peer), self.capacity, 0, u32::MAX),
      attached: false,
      last_ack: timers.now_nanos(),
    };
    let state = Arc::new(LockCell::new(SpinLockFactory.new_lock(), state));
    let make = || Handler {
      state: state.clone(),
      timers: timers.clone(),
      interval: self.interval,
      give_up: self.give_up,
      quarantine: self.quarantine.clone(),
    };
    logic.set_label("SystemMessageDelivery");
    logic.set_in_handler(0, Box::new(make()));
    logic.set_out_handler(0, Box::new(make()));
    Handler::bind(&mut logic, self.subject.clone(), make);
    registry.attach(id, Box::new(make()));
    Ok((logic, NotUsed))
  }
}

impl<M: Send + Sync + Clone + 'static> TypedFlowStage for SystemMessageDeliveryStage<M> {
  type In = M;
  type Out = SystemMessageEnvelope<M>;
}
