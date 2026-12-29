// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Producer controller that still waits for one of its two sides or for its durable queue.

use alloc::{format, string::String};

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, routing::TimeoutError};
use fraktor_actor_typed_domain::DurableQueueAttempt;

use super::{
  durable_producer_queue::{Command, State},
  ConsumerController, DeliveryStateError, MessageWithConfirmation, Producer, ProducerCommand, ProducerController,
  ProducerControllerSettings, RequestNext,
};
use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, PartialReceive},
  context::ActorContext,
  logging::LoggerOps,
  timer::TimerScheduler,
};

/// References that a producer controller has before both sides are connected.
#[derive(Clone)]
pub(super) struct ProducerConnection<T: 'static> {
  pub(super) id: String,
  pub(super) self_ref: ActorRef<ProducerController<T>>,
  pub(super) send_to: ActorRef<T>,
  pub(super) ask_to: ActorRef<MessageWithConfirmation<T>>,
  pub(super) timers: TimerScheduler<ProducerController<T>>,
  pub(super) durable_queue: Option<ActorRef<Command<T>>>,
  pub(super) settings: ProducerControllerSettings,
}

impl<T: Clone + Send + Sync + 'static> ProducerConnection<T> {
  /// Asks the durable queue for its state, or starts from an empty one without a queue.
  pub(super) fn start(self, ctx: &mut dyn ActorContext<ProducerController<T>>) -> Behavior<ProducerController<T>> {
    self.ask_load_state(ctx, DurableQueueAttempt::FIRST);
    let loaded = self.durable_queue.is_none().then(State::empty);
    self.behavior(None, None, loaded)
  }

  /// Waits for the producer, the consumer controller and the state of the durable queue in any
  /// order. Every other message is given back as unhandled, also one for the references of an
  /// incarnation before a restart.
  fn behavior(
    self,
    producer: Option<ActorRef<RequestNext<T>>>,
    consumer: Option<ActorRef<ConsumerController<T>>>,
    loaded: Option<State<T>>,
  ) -> Behavior<ProducerController<T>> {
    Behaviors::try_receive_partial(move |ctx, command: ProducerController<T>| {
      let (mut producer, mut consumer, mut loaded) = (producer.clone(), consumer.clone(), loaded.clone());
      match command.0 {
        | ProducerCommand::Start(new) => producer = Some(new),
        | ProducerCommand::Register(new) => consumer = Some(new),
        | ProducerCommand::LoadStateReply(state) => loaded = Some(state),
        | ProducerCommand::LoadStateFailed(attempt) => {
          self.load_state_again(ctx, attempt)?;
          return Ok(PartialReceive::Handled(Behaviors::same()));
        },
        | ProducerCommand::DurableQueueTerminated => return Err(DeliveryStateError::DurableQueueTerminated.into()),
        | other => return Ok(PartialReceive::Unhandled(ProducerController(other))),
      }
      Ok(PartialReceive::Handled(match (producer, consumer, loaded) {
        | (Some(producer), Some(consumer), Some(loaded)) => {
          Producer::connect(ctx, self.clone(), producer, consumer, loaded)
        },
        | (producer, consumer, loaded) => self.clone().behavior(producer, consumer, loaded),
      }))
    })
  }

  /// Asks again after a failed attempt, until the attempts are used up
  /// (`ProducerControllerImpl.scala:300-313`).
  fn load_state_again(
    &self,
    ctx: &mut dyn ActorContext<ProducerController<T>>,
    failed: DurableQueueAttempt,
  ) -> Result<(), ActorError> {
    let (DurableQueueAttempt(attempt), limit) = (failed, self.settings.durable_queue_retry_attempts);
    let Some(next) = failed.retry(limit) else {
      let gave_up = format!("LoadState failed after [{attempt}] attempts, giving up.");
      ctx.log().error(&gave_up);
      return Err(TimeoutError::new(gave_up).into());
    };
    ctx.log().warn2("LoadState failed, attempt [{}] of [{}], retrying.", attempt, limit);
    self.ask_load_state(ctx, next);
    Ok(())
  }

  fn ask_load_state(&self, ctx: &mut dyn ActorContext<ProducerController<T>>, attempt: DurableQueueAttempt) {
    let Some(durable_queue) = &self.durable_queue else {
      return;
    };
    ctx.ask(
      durable_queue,
      self.settings.durable_queue_request_timeout,
      |reply_to| Command::LoadState { reply_to },
      move |loaded| {
        ProducerController(match loaded {
          | Ok(state) => ProducerCommand::LoadStateReply(state),
          | Err(_) => ProducerCommand::LoadStateFailed(attempt),
        })
      },
    );
  }
}
