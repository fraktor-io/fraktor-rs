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

//! The behavior that runs an aggregate's behavior between recovery and writes.

use alloc::{boxed::Box, string::ToString, sync::Arc};
use core::any::Any;

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message};
use fraktor_actor_typed::{
  behavior::{Behavior, Behaviors, ExtensibleBehavior, Signal},
  context::ActorContext,
};
use fraktor_persistence_domain::effector::CommandDecision;
use spin::Mutex;

use crate::{
  internal::{EffectorCell, Input, StoreAnswer, StoreReply},
  EffectorError, EventSourcedEffector,
};

type OnRecovered<S, E, M> =
  dyn Fn(&mut dyn ActorContext<M>, S, EventSourcedEffector<S, E, M>) -> Result<Behavior<M>, ActorError> + Send + Sync;

/// Stays installed for the whole life of the aggregate and keeps the aggregate's own behavior in
/// the cell, so that the store's replies never reach user code.
pub(crate) struct EffectorHost<S, E, M: 'static> {
  cell: Arc<EffectorCell<E, M>>,
  effector: EventSourcedEffector<S, E, M>,
  on_recovered: Arc<OnRecovered<S, E, M>>,
}

impl<S, E, M> EffectorHost<S, E, M>
where
  S: Send + 'static,
  E: Send + 'static,
  M: Send + 'static,
{
  pub(crate) fn new(
    cell: Arc<EffectorCell<E, M>>,
    effector: EventSourcedEffector<S, E, M>,
    on_recovered: Arc<OnRecovered<S, E, M>>,
  ) -> Self {
    Self { cell, effector, on_recovered }
  }

  fn admit(&self, ctx: &mut dyn ActorContext<M>, input: Input<M>) -> Result<Behavior<M>, ActorError> {
    if self.cell.awaits_poison_pill() {
      match input {
        | Input::Command(command) => ctx.on_unhandled(command),
        | Input::Erased(_) => ctx.on_unhandled_empty(),
        | Input::Signal(_) => {},
      }
      return Ok(Behaviors::same());
    }
    let (decision, input) = self.cell.admit(input);
    match (decision, input, self.cell.current()) {
      | (CommandDecision::Handle, Some(input), Some(current)) => {
        let next = Self::interpret(ctx, current, input)?;
        self.advance(ctx, next)
      },
      | (CommandDecision::Overflow, Some(input), _) => {
        ctx.log().warn("Stash buffer is full, dropping message");
        Self::drop_input(ctx, input, "Stash buffer is full");
        Ok(Behaviors::same())
      },
      | (_, Some(input), _) => {
        Self::discard(ctx, input);
        Ok(Behaviors::same())
      },
      | (_, None, _) => Ok(Behaviors::same()),
    }
  }

  /// Lets `current` handle `input`, and returns the behavior that follows it, never `same`.
  fn interpret(
    ctx: &mut dyn ActorContext<M>,
    current: Behavior<M>,
    input: Input<M>,
  ) -> Result<Behavior<M>, ActorError> {
    let next = match input {
      | Input::Command(command) => return ctx.try_delegate(current, command),
      | Input::Erased(message) => current.interpret_any_message(ctx, message)?,
      | Input::Signal(signal) => {
        let next = current.interpret_signal(ctx, &signal)?;
        if matches!(signal, Signal::PoisonPill) && next.is_unhandled() {
          return Ok(Behaviors::stopped());
        }
        next
      },
    };
    next.canonicalize(&current, ctx)
  }

  /// Installs `next`, and lets it handle the waiting inputs until one of them starts a write.
  fn advance(&self, ctx: &mut dyn ActorContext<M>, next: Behavior<M>) -> Result<Behavior<M>, ActorError> {
    let mut next = next.start(ctx)?;
    while next.is_alive() {
      self.cell.set_current(next.clone());
      let Some(input) = self.cell.next_ready() else {
        return Ok(Behaviors::same());
      };
      next = Self::interpret(ctx, next, input)?.start(ctx)?;
    }
    self.report_oldest_waiting(ctx);
    Ok(next)
  }

  fn on_reply(&self, ctx: &mut dyn ActorContext<M>, reply: StoreReply<S, E>) -> Result<Behavior<M>, ActorError> {
    match reply {
      | StoreReply::Recovered(state) if self.cell.complete_recovery() => {
        let first = (self.on_recovered)(ctx, state, self.effector.clone())?;
        self.advance(ctx, first.validate_as_initial())
      },
      | StoreReply::Persisted(events) => match (self.cell.complete_persist(), self.cell.current()) {
        | (Some(continuation), Some(current)) => {
          let next = continuation(ctx, events)?.canonicalize(&current, ctx)?;
          self.advance(ctx, next)
        },
        | _ => Ok(Behaviors::same()),
      },
      | StoreReply::Failed(error) => self.fail(ctx, error),
      | StoreReply::Recovered(_) => Ok(Behaviors::same()),
    }
  }

  /// Fails the aggregate with `error`. A queued termination of the store must not reach the
  /// behavior that a restart starts.
  fn fail(&self, ctx: &mut dyn ActorContext<M>, error: EffectorError) -> Result<Behavior<M>, ActorError> {
    self.cell.fail();
    ctx.unwatch(self.effector.store());
    Err(error.into())
  }

  /// Pekko unstashes one command after each handled one. The behavior that stopped cannot take it,
  /// so it becomes a dead letter (`StashManagement.scala:77-90`, `StashBufferImpl.scala:232-248`),
  /// and the other commands are cleared (`EventSourcedBehaviorImpl.scala:237-242`).
  fn report_oldest_waiting(&self, ctx: &mut dyn ActorContext<M>) {
    let waiting = self.cell.take_waiting();
    if let Some(oldest) = waiting.into_iter().find(|input| !matches!(input, Input::Signal(_))) {
      Self::discard(ctx, oldest);
    }
  }

  fn discard(ctx: &mut dyn ActorContext<M>, input: Input<M>) {
    match input {
      | Input::Command(command) => ctx.send_to_dead_letters(command),
      | input => Self::drop_input(ctx, input, "The aggregate stopped"),
    }
  }

  /// Publishes `input` as dropped. The lock makes a payload that is only `Send` fit for the event
  /// stream.
  fn drop_input(ctx: &mut dyn ActorContext<M>, input: Input<M>, reason: &str) {
    let message = match input {
      | Input::Command(command) => Message::with_unwrapped_type::<_, M>(Mutex::new(command)),
      | Input::Erased(message) => Message::new(Mutex::new(message)),
      | Input::Signal(_) => return,
    };
    ctx.publish_dropped(message, reason);
  }

  /// Hands `signal` to the aggregate's behavior now, whatever the phase is.
  ///
  /// The store stops here, because a supervisor can leave the children of a restarted actor alive.
  fn end(&self, ctx: &mut dyn ActorContext<M>, signal: &Signal) -> Result<Behavior<M>, ActorError> {
    ctx.unwatch(self.effector.store());
    ctx.stop(self.effector.store());
    drop(self.cell.take_waiting());
    match self.cell.current() {
      | Some(current) => current.interpret_signal(ctx, signal).map(|_| Behaviors::same()),
      | None => Ok(Behaviors::same()),
    }
  }
}

impl<S, E, M> ExtensibleBehavior<M> for EffectorHost<S, E, M>
where
  S: Send + 'static,
  E: Send + 'static,
  M: Send + 'static,
{
  fn receive(&self, ctx: &mut dyn ActorContext<M>, message: M) -> Result<Behavior<M>, ActorError> {
    self.admit(ctx, Input::Command(message))
  }

  fn receive_any(
    &self,
    ctx: &mut dyn ActorContext<M>,
    message: Box<dyn Any + Send>,
  ) -> Result<Behavior<M>, ActorError> {
    let message = match message.downcast::<StoreAnswer<S, E>>() {
      | Ok(answer) => {
        let (store, reply) = *answer;
        // A restarted aggregate may still receive the answer of its previous store.
        return if store == *self.effector.store() { self.on_reply(ctx, reply) } else { Ok(Behaviors::same()) };
      },
      | Err(message) => message,
    };
    match message.downcast::<M>() {
      | Ok(command) => self.admit(ctx, Input::Command(*command)),
      | Err(message) => self.admit(ctx, Input::Erased(message)),
    }
  }

  fn receive_signal(&self, ctx: &mut dyn ActorContext<M>, signal: &Signal) -> Result<Behavior<M>, ActorError> {
    if let Some(terminated) = signal.terminated() {
      if terminated.actor_ref() == self.effector.store() {
        let reason = match signal {
          | Signal::ChildFailed(failed) => failed.cause().message().unwrap_or("failed").to_string(),
          | _ => "stopped".to_string(),
        };
        return self.fail(ctx, EffectorError::StoreTerminated(reason));
      }
    }
    match (signal, self.cell.current()) {
      | (Signal::PreRestart | Signal::PostStop, _) => self.end(ctx, signal),
      | (Signal::Supervisor(owned), Some(current)) => {
        let next = current.interpret_supervisor_signal(ctx, *owned)?.canonicalize(&current, ctx)?;
        self.advance(ctx, next)
      },
      | _ => self.admit(ctx, Input::Signal(signal.clone())),
    }
  }
}
