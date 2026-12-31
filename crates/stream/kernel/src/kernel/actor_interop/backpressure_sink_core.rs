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

//! The state of `Sink.actorRefWithBackpressure` (`ActorRefBackpressureSinkStage.scala:38-111`).

use alloc::boxed::Box;
use core::any::Any;

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, message::Message};
use fraktor_stream_domain::actor_interop::{BackpressureSinkBuffer, SinkAckStep, TerminalSignal};

use crate::kernel::{buffer::ElementBuffer, error::StreamError, shape::InletId, stage::StageContext};

const IN: InletId = InletId::new(0);

type AdapterFn<T> = Box<dyn Fn(&ActorRef, T) -> Message + Send + Sync>;
type InitFn = Box<dyn Fn(&ActorRef) -> Message + Send + Sync>;
type AckMatchFn = Box<dyn Fn(&Message) -> bool + Send + Sync>;
type FailureMessageFn = Box<dyn Fn(StreamError) -> Message + Send + Sync>;

/// The input buffer, ack credit, and terminal messages of one backpressured actor-ref sink.
pub(crate) struct BackpressureSinkCore<T> {
  target: ActorRef,
  message_adapter: AdapterFn<T>,
  on_init_message: InitFn,
  is_ack: AckMatchFn,
  on_complete_message: Message,
  on_failure_message: FailureMessageFn,
  limits: Option<BackpressureSinkBuffer>,
  buffer: ElementBuffer<T>,
  ack_received: bool,
  complete_received: bool,
  signal: TerminalSignal,
  self_ref: Option<ActorRef>,
}

impl<T: Any + Send + Sync> BackpressureSinkCore<T> {
  pub(crate) fn new(
    target: ActorRef,
    message_adapter: AdapterFn<T>,
    on_init_message: InitFn,
    is_ack: AckMatchFn,
    on_complete_message: Message,
    on_failure_message: FailureMessageFn,
  ) -> Self {
    Self {
      target,
      message_adapter,
      on_init_message,
      is_ack,
      on_complete_message,
      on_failure_message,
      limits: None,
      buffer: ElementBuffer::new(),
      ack_received: false,
      complete_received: false,
      signal: TerminalSignal::new(),
      self_ref: None,
    }
  }

  pub(crate) const fn target(&self) -> &ActorRef {
    &self.target
  }

  pub(crate) fn set_limits(&mut self, limits: BackpressureSinkBuffer) {
    self.limits = Some(limits);
  }

  fn sender(&self) -> ActorRef {
    self.self_ref.clone().unwrap_or_else(|| self.target.no_sender())
  }

  // ActorRefBackpressureSinkStage.scala:70-75 — after watching, send the init message from the stage actor.
  pub(crate) fn start(&mut self, self_ref: ActorRef) {
    let init = (self.on_init_message)(&self_ref);
    self.target.tell(init, self_ref.clone());
    self.self_ref = Some(self_ref);
  }

  fn len(&self) -> u32 {
    u32::try_from(self.buffer.len()).unwrap_or(u32::MAX)
  }

  fn dequeue_and_send(&mut self) {
    if let Some(element) = self.buffer.pop_front() {
      let sender = self.sender();
      self.target.tell((self.message_adapter)(&sender, element), sender);
    }
  }

  // ActorRefBackpressureSinkStage.scala:81-85 — signal first, then complete.
  fn finish(&mut self, cx: &mut StageContext<'_>) {
    self.signal.signal();
    self.target.tell(self.on_complete_message.clone(), self.sender());
    cx.complete_stage();
  }

  // ActorRefBackpressureSinkStage.scala:53-68
  pub(crate) fn on_message(&mut self, cx: &mut StageContext<'_>, message: &Message) -> Result<(), StreamError> {
    if !(self.is_ack)(message) {
      return Ok(());
    }
    let Some(limits) = self.limits else {
      return Ok(());
    };
    match limits.on_ack(self.len(), self.complete_received) {
      | SinkAckStep::AwaitElement => self.ack_received = true,
      | SinkAckStep::Finish => {
        self.ack_received = true;
        self.finish(cx);
      },
      | SinkAckStep::SendHead { repull } => {
        if repull && !cx.has_been_pulled(IN) && !cx.is_closed_in(IN) {
          cx.pull(IN).map_err(StreamError::from_protocol)?;
        }
        self.dequeue_and_send();
      },
    }
    Ok(())
  }

  // ActorRefBackpressureSinkStage.scala:87-94
  pub(crate) fn on_push(&mut self, cx: &mut StageContext<'_>, element: T) -> Result<(), StreamError> {
    self.buffer.push_back(element);
    let Some(limits) = self.limits else {
      return Ok(());
    };
    let step = limits.on_push(self.len(), self.ack_received);
    if step.send_head {
      self.dequeue_and_send();
      self.ack_received = false;
    }
    if step.pull {
      cx.pull(IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  // ActorRefBackpressureSinkStage.scala:96-99
  pub(crate) fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) {
    if BackpressureSinkBuffer::finishes_on_upstream_finish(self.len()) {
      self.finish(cx);
    } else {
      self.complete_received = true;
    }
  }

  // ActorRefBackpressureSinkStage.scala:101-105
  pub(crate) fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) {
    self.target.tell((self.on_failure_message)(error.clone()), self.sender());
    self.signal.signal();
    cx.fail_stage(error);
  }

  // ActorRefBackpressureSinkStage.scala:107-111
  pub(crate) fn post_stop(&mut self, abrupt: StreamError) {
    if self.signal.abrupt_on_post_stop() {
      self.signal.signal();
      self.target.tell((self.on_failure_message)(abrupt), self.sender());
    }
  }
}
