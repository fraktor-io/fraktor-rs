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

use alloc::{boxed::Box, format, vec::Vec};
use core::time::Duration;

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_kernel::kernel::sync::{Arc, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;
use fraktor_remote_domain::{
  artery_control_stage::{delivery_expired, route_unsequenced, UnsequencedRoute},
  system_message::{DeliveryWindow, ReplyKind},
};
use fraktor_stream_kernel::kernel::{
  async_time::{SharedClock, StageTimers, TimerHandler, TimerKey},
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

use super::{
  handles::{ControlMessageObserver, ControlMessageSubject},
  DeliveryContext, DeliveryInput,
};
use crate::kernel::{
  handshake::OutboundItem,
  sync::LockCell,
  system_message::{
    delivery::{DeliveryItem, SystemMessageDelivery, TakeOutcome},
    SystemMessageEnvelope, SystemMessageReply,
  },
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

type Out<M> = OutboundItem<DeliveryItem<M>>;

/// Sequences reliable messages and resends the unacknowledged prefix on the materializer clock. Handshake
/// requests and other messages without a number pass through.
pub struct SystemMessageDeliveryStage<M> {
  capacity: u64,
  interval: Duration,
  give_up: Duration,
  subject: ControlMessageSubject<SystemMessageReply>,
  context: Arc<dyn DeliveryContext<M>>,
}

impl<M> SystemMessageDeliveryStage<M> {
  /// Binds the association behind `context` to its reply subject, delivery window, resend interval and
  /// timeout.
  #[must_use]
  pub const fn new(
    capacity: u64,
    interval: Duration,
    give_up: Duration,
    subject: ControlMessageSubject<SystemMessageReply>,
    context: Arc<dyn DeliveryContext<M>>,
  ) -> Self {
    Self { capacity, interval, give_up, subject, context }
  }
}

struct State<M> {
  delivery: SystemMessageDelivery<Arc<M>>,
  attached: bool,
  last_ack: i64,
}

// The payload destructor is foreign code, so each step frees what it lets go of after its section.
impl<M> State<M> {
  /// Notes the `current` incarnation before a message is numbered. Like the three functions below, it
  /// returns the payloads for the dead letters and frees the entries it lets go of after the section.
  fn observe_incarnation(cell: &LockCell<Self>, current: u32) -> Vec<Arc<M>> {
    let mut released = DropOneByOne::default();
    cell.with(|s| {
      s.delivery.observe_incarnation_into(current, &mut released);
      s.delivery.take_dead_letters()
    })
  }

  /// Handles a clear notice for the incarnation `notice`.
  fn clear(cell: &LockCell<Self>, notice: u32, current: u32) -> Vec<Arc<M>> {
    let mut released = DropOneByOne::default();
    cell.with(|s| {
      s.delivery.clear_into(notice, current, &mut released);
      s.delivery.take_dead_letters()
    })
  }

  /// Takes the next entry to resend.
  fn resend(cell: &LockCell<Self>, current: u32) -> (Option<DeliveryItem<Arc<M>>>, Vec<Arc<M>>) {
    let mut released = DropOneByOne::default();
    cell.with(|s| (s.delivery.resend_into(current, &mut released), s.delivery.take_dead_letters()))
  }

  /// Stops the delivery.
  fn stop(cell: &LockCell<Self>) -> Vec<Arc<M>> {
    let mut released = DropOneByOne::default();
    cell.with(|s| {
      s.delivery.stop_into(&mut released);
      s.delivery.take_dead_letters()
    })
  }

  /// Applies `reply` and returns whether the window is empty and whether the stage stopped.
  fn apply_reply(cell: &LockCell<Self>, reply: SystemMessageReply, now: i64) -> (bool, bool) {
    let mut released = DropOneByOne::default();
    cell.with(|s| {
      let d = &mut s.delivery;
      if reply.kind() == ReplyKind::Ack || reply.seq_no().is_at_most(d.window().highest()) {
        s.last_ack = now;
      }
      d.apply_admitted_into(reply, &mut released);
      (d.window().is_empty(), d.phase().is_stopped())
    })
  }

  /// Notes the end of the upstream and returns whether the stage stopped.
  fn finish(cell: &LockCell<Self>) -> bool {
    let mut released = DropOneByOne::default();
    cell.with(|s| {
      s.delivery.upstream_finished_into(&mut released);
      s.delivery.phase().is_stopped()
    })
  }
}

struct Handler<M> {
  state: Arc<LockCell<State<M>>>,
  timers: StageTimers,
  interval: Duration,
  give_up: Duration,
  context: Arc<dyn DeliveryContext<M>>,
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

  // The retained payload stays with the stage, so the outlet gets a copy.
  fn emit(cx: &mut StageContext<'_>, item: DeliveryItem<Arc<M>>) -> Result<(), StreamError> {
    let copied = match item {
      | DeliveryItem::Sequenced(envelope) => {
        DeliveryItem::Sequenced(SystemMessageEnvelope::new(envelope.seq_no(), envelope.payload().as_ref().clone()))
      },
      | DeliveryItem::Unsequenced(message) => DeliveryItem::Unsequenced(message.as_ref().clone()),
    };
    cx.push::<Out<M>>(OUT, OutboundItem::User(copied)).map_err(StreamError::from_protocol)
  }

  fn try_resend(&self, cx: &mut StageContext<'_>) -> Result<bool, StreamError> {
    if cx.is_available_out(OUT) {
      let current = self.context.association().incarnation();
      let (item, pending) = State::resend(&self.state, current);
      self.bury(pending);
      if let Some(item) = item {
        Self::emit(cx, item)?;
        return Ok(true);
      }
    }
    Ok(false)
  }

  /// Hands messages without a chance of an acknowledgement to the dead letters.
  fn bury(&self, pending: Vec<Arc<M>>) {
    for message in pending {
      self.context.dead_letter(message.as_ref().clone());
    }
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
    let context = make().context;
    let observer: ControlMessageObserver<SystemMessageReply> =
      Arc::from(Box::new(move |reply: Option<&SystemMessageReply>| {
        // The peer is compared when the reply arrives (SystemMessageDelivery.scala:112-116,162-168).
        let current = |r: &SystemMessageReply| {
          context.association().peer_uid().is_some_and(|peer| DeliveryWindow::is_reply_uid_valid(peer, r.uid()))
        };
        if reply.is_none_or(current) {
          callback.invoke(reply.copied());
        }
      }) as Box<dyn Fn(Option<&SystemMessageReply>) + Send + Sync>);
    let start = subject.clone();
    let registration = observer.clone();
    logic.set_pre_start(move |_| {
      start.attach_and_signal(registration, ready);
      Ok(())
    });
    let stop = make();
    logic.set_post_stop(move || {
      stop.timers.release();
      let pending = State::stop(&stop.state);
      let count = pending.len();
      stop.bury(pending);
      if count > 0 {
        stop.context.quarantine(&format!("SystemMessageDelivery stopped with [{count}] pending system messages."));
      }
      subject.detach(observer);
    });
  }
}

impl<M: Send + Sync + Clone + 'static> Handler<M> {
  /// Numbers and sends a message that needs an acknowledgement (SystemMessageDelivery.scala:246-273).
  fn push_system(&self, cx: &mut StageContext<'_>, message: M) -> Result<(), StreamError> {
    let payload = Arc::new(message);
    if !self.state.with(|s| s.delivery.window().is_full()) {
      let current = self.context.association().incarnation();
      let pending = State::observe_incarnation(&self.state, current);
      self.bury(pending);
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
        let capacity = self.state.with(|s| s.delivery.window().capacity());
        self.context.quarantine(&format!("System message delivery buffer overflow, size [{capacity}]"));
        self.bury(self.state.with(|s| s.delivery.take_dead_letters()));
        cx.pull(IN).map_err(StreamError::from_protocol)
      },
      | TakeOutcome::Sent(envelope) => {
        self.timers.schedule_once(TimerKey::STAGE, self.interval).map_err(StreamError::from_error)?;
        Self::emit(cx, DeliveryItem::Sequenced(envelope))
      },
      | TakeOutcome::Buffered(_) => {
        self.timers.schedule_once(TimerKey::STAGE, self.interval).map_err(StreamError::from_error)?;
        self.try_resend(cx).map(drop)
      },
      | TakeOutcome::Expired | TakeOutcome::ClearHandled { .. } => {
        Err(StreamError::from_message("system delivery window closed"))
      },
    }
  }

  /// Passes a message that needs no acknowledgement (SystemMessageDelivery.scala:284-291).
  fn push_other(&self, cx: &mut StageContext<'_>, message: M) -> Result<(), StreamError> {
    let resending = self.state.with(|s| s.delivery.is_resending());
    if route_unsequenced(false, cx.is_available_out(OUT), resending) == UnsequencedRoute::Push {
      let item = OutboundItem::User(DeliveryItem::Unsequenced(message));
      return cx.push::<Out<M>>(OUT, item).map_err(StreamError::from_protocol);
    }
    let message = Arc::new(message);
    self.state.with(|s| s.delivery.queue_unsequenced(message));
    self.try_resend(cx).map(drop)
  }

  /// Consumes a clear notice. The pending messages go to the dead letters, and nobody is quarantined
  /// (SystemMessageDelivery.scala:278-283,302-316).
  fn clear(&self, cx: &mut StageContext<'_>, notice: u32) -> Result<(), StreamError> {
    let current = self.context.association().incarnation();
    let pending = State::clear(&self.state, notice, current);
    self.bury(pending);
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

impl<M: Send + Sync + Clone + 'static> InHandler for Handler<M> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    match cx.grab::<OutboundItem<DeliveryInput<M>>>(IN)? {
      | OutboundItem::HandshakeReq(request) => {
        let resending = self.state.with(|s| s.delivery.is_resending());
        if route_unsequenced(true, cx.is_available_out(OUT), resending) == UnsequencedRoute::Push {
          cx.push::<Out<M>>(OUT, OutboundItem::HandshakeReq(request)).map_err(StreamError::from_protocol)?;
        }
        Ok(())
      },
      | OutboundItem::User(DeliveryInput::System(message)) => self.push_system(cx, message),
      | OutboundItem::User(DeliveryInput::Clear(notice)) => self.clear(cx, notice),
      | OutboundItem::User(DeliveryInput::Other(message)) => self.push_other(cx, message),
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
      self.timers.schedule_once(TimerKey::STAGE, self.interval).map_err(StreamError::from_error)?;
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
      delivery: SystemMessageDelivery::new(None, self.capacity, 0, u32::MAX),
      attached: false,
      last_ack: timers.now_nanos(),
    };
    let state = Arc::new(LockCell::new(SpinLockFactory.new_lock(), state));
    let make = || Handler {
      state: state.clone(),
      timers: timers.clone(),
      interval: self.interval,
      give_up: self.give_up,
      context: self.context.clone(),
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
  type In = OutboundItem<DeliveryInput<M>>;
  type Out = Out<M>;
}
