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

//! A work pulling producer controller that waits for its producer or its durable queue.

use alloc::{
  collections::{BTreeMap, VecDeque},
  format,
  string::String,
};
use core::mem;

use fraktor_actor_kernel::kernel::{
  actor::supervision::ActorError, collections::drop_one_by_one::DropOneByOne, routing::TimeoutError,
};
use fraktor_actor_typed_domain::DurableQueueAttempt;

use super::{
  Command, HandOver, Job, MessageWithConfirmation, Origin, RequestNext, Settings, Work, WorkPullingProducerController,
};
use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  delivery::{
    self,
    durable_producer_queue::{self, State},
    enforce_local, DeliveryArgumentError, DeliveryStateError, MessageOrChunk,
  },
  logging::LoggerOps,
};

/// `waitingForStart` (`WorkPullingProducerControllerImpl.scala:159-234`).
pub(super) struct Waiting<T: 'static> {
  pub(super) producer_id: String,
  pub(super) self_ref: ActorRef<WorkPullingProducerController<T>>,
  pub(super) durable_queue: Option<ActorRef<durable_producer_queue::Command<T>>>,
  pub(super) settings: Settings,
  /// Everything else that arrives, among it the workers that the receptionist finds.
  pub(super) stash: DropOneByOne<VecDeque<Command<T>>>,
  pub(super) producer: Option<ActorRef<RequestNext<T>>>,
  pub(super) loaded: Option<State<T>>,
}

impl<T: Clone + Send + Sync + 'static> Waiting<T> {
  /// Asks the durable queue for its state, or starts from an empty one without a queue.
  pub(super) fn start(
    mut self,
    ctx: &mut dyn ActorContext<WorkPullingProducerController<T>>,
  ) -> Behavior<WorkPullingProducerController<T>> {
    self.ask_load_state(ctx, DurableQueueAttempt::FIRST);
    self.loaded = self.durable_queue.is_none().then(State::empty);
    Behaviors::try_receive_mut(self, Self::on_command)
  }

  fn on_command(
    &mut self,
    ctx: &mut dyn ActorContext<WorkPullingProducerController<T>>,
    command: WorkPullingProducerController<T>,
  ) -> Result<Behavior<WorkPullingProducerController<T>>, ActorError> {
    match command.0 {
      | Command::Start(producer) => {
        enforce_local(&producer)?;
        self.producer = Some(producer);
      },
      | Command::LoadStateReply(state) => self.loaded = Some(state),
      | Command::LoadStateFailed(attempt) => self.load_state_again(ctx, attempt)?,
      | Command::DurableQueueTerminated => return Err(DeliveryStateError::DurableQueueTerminated.into()),
      | other => {
        let size = self.stash.len();
        if size >= self.settings.buffer_size {
          return Err(DeliveryArgumentError::BufferFull { size }.into());
        }
        self.stash.push_back(other);
      },
    }
    match (&self.producer, self.loaded.take()) {
      | (Some(producer), Some(loaded)) => self.become_active(ctx, producer.clone(), loaded),
      | (_, loaded) => {
        self.loaded = loaded;
        Ok(Behaviors::same())
      },
    }
  }

  /// The unconfirmed messages of the queue go to the mailbox before the stash is empty. Their order
  /// does not matter (`WorkPullingProducerControllerImpl.scala:168-182`).
  fn become_active(
    &mut self,
    ctx: &mut dyn ActorContext<WorkPullingProducerController<T>>,
    producer: ActorRef<RequestNext<T>>,
    loaded: State<T>,
  ) -> Result<Behavior<WorkPullingProducerController<T>>, ActorError> {
    for sent in DropOneByOne(loaded.unconfirmed) {
      // A queue that only this controller fills has no chunks.
      if let MessageOrChunk::Message(message) = sent.message {
        let hand_over = HandOver { qualifier: sent.confirmation_qualifier, seq_nr: sent.seq_nr };
        let job = Job { message, reply_to: None, origin: Origin::DurableQueue(hand_over) };
        self.self_ref.tell(WorkPullingProducerController(Command::Job(job)));
      }
    }
    let send_next_to = ctx.message_adapter(|message| {
      let job = Job { message, reply_to: None, origin: Origin::Producer };
      WorkPullingProducerController(Command::Job(job))
    });
    let ask_next_to = ctx.message_adapter(|MessageWithConfirmation { message, reply_to }| {
      let job = Job { message, reply_to: Some(reply_to), origin: Origin::Producer };
      WorkPullingProducerController(Command::Job(job))
    });
    let worker_request_next = ctx.message_adapter(|next: delivery::RequestNext<T>| {
      WorkPullingProducerController(Command::WorkerRequestNext(next))
    });
    let mut work = Work {
      producer_id: mem::take(&mut self.producer_id),
      self_ref: self.self_ref.clone(),
      durable_queue: self.durable_queue.clone(),
      settings: self.settings,
      worker_request_next,
      request_next: RequestNext { send_next_to, ask_next_to },
      stash: mem::take(&mut self.stash),
      current_seq_nr: loaded.current_seq_nr,
      workers: BTreeMap::new(),
      storing: DropOneByOne::default(),
      producer,
      requested: false,
    };
    work.unstash_all(ctx)?;
    Ok(Behaviors::try_receive_mut(work, Work::on_command))
  }

  /// Asks again after a failed attempt, until the attempts are used up
  /// (`WorkPullingProducerControllerImpl.scala:211-224`).
  fn load_state_again(
    &self,
    ctx: &mut dyn ActorContext<WorkPullingProducerController<T>>,
    failed: DurableQueueAttempt,
  ) -> Result<(), ActorError> {
    let limit = self.settings.producer_controller_settings.durable_queue_retry_attempts;
    let DurableQueueAttempt(attempt) = failed;
    let Some(next) = failed.retry(limit) else {
      let gave_up = format!("LoadState failed after [{attempt}] attempts, giving up.");
      ctx.log().error(&gave_up);
      return Err(TimeoutError::new(gave_up).into());
    };
    ctx.log().warn2("LoadState failed, attempt [{}] of [{}], retrying.", attempt, limit);
    self.ask_load_state(ctx, next);
    Ok(())
  }

  fn ask_load_state(&self, ctx: &mut dyn ActorContext<WorkPullingProducerController<T>>, attempt: DurableQueueAttempt) {
    let Some(durable_queue) = &self.durable_queue else {
      return;
    };
    ctx.ask(
      durable_queue,
      self.settings.producer_controller_settings.durable_queue_request_timeout,
      |reply_to| durable_producer_queue::Command::LoadState { reply_to },
      move |loaded| {
        WorkPullingProducerController(match loaded {
          | Ok(state) => Command::LoadStateReply(state),
          | Err(_) => Command::LoadStateFailed(attempt),
        })
      },
    );
  }
}
