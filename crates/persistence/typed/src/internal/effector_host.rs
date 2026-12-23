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
use core::{any::Any, mem};

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message};
use fraktor_actor_port::execution_host;
use fraktor_actor_typed::{
  behavior::{Behavior, Behaviors, ExtensibleBehavior, Signal},
  context::{ActorContext, EffectorScope},
};
use fraktor_persistence_domain::effector::CommandDecision;
use spin::Mutex;

use crate::{
  internal::{
    failure_text, ContinuationBehavior, DroppedCommand, EffectorCell, Input, SignalGuard, StoreAnswer, StoreReply,
    StoredContinuation,
  },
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

  /// Handles `input` now, or lets it wait.
  ///
  /// Once a stop was requested, commands are refused only during the recovery and a write
  /// (`ReplayingEvents.scala:226-236`, `Running.scala:757-765`). Afterwards commands can still wait when one
  /// of them failed and a supervisor around this host resumed. The next command goes on with them
  /// (`Running.scala:268-277, 1020-1023`).
  fn admit(&self, ctx: &mut dyn ActorContext<M>, input: Input<M>) -> Result<Behavior<M>, ActorError> {
    if self.cell.refuses_commands() {
      match input {
        | Input::Command(command) => ctx.on_unhandled(command),
        | Input::Erased(_) => ctx.on_unhandled_empty(),
        | Input::Signal(_) | Input::Stop(_) => {},
      }
      return Ok(Behaviors::same());
    }
    let (decision, input) = self.cell.admit(input);
    match (decision, input, self.cell.current()) {
      | (CommandDecision::Handle, Some(input), Some(current)) => {
        let next = Self::interpret(ctx, &current, input)?;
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

  /// Lets `current` handle `input`, and returns the started behavior that follows it, never `same`.
  fn interpret(
    ctx: &mut dyn ActorContext<M>,
    current: &Behavior<M>,
    input: Input<M>,
  ) -> Result<Behavior<M>, ActorError> {
    EffectorScope::with_current(ctx, current, |ctx| Self::interpret_inside(ctx, current, input)?.start(ctx))
  }

  fn interpret_inside(
    ctx: &mut dyn ActorContext<M>,
    current: &Behavior<M>,
    input: Input<M>,
  ) -> Result<Behavior<M>, ActorError> {
    let next = match input {
      | Input::Command(command) => return ctx.try_delegate(current.clone(), command),
      | Input::Erased(message) => current.interpret_any_message(ctx, message)?,
      | Input::Signal(signal) => {
        let (next, changed) = SignalGuard::interpret(current, ctx, &signal)?;
        if changed {
          return Err(EffectorError::ChangedBySignal.into());
        }
        next
      },
      | Input::Stop(stopped) => return Ok(stopped),
    };
    next.canonicalize(current, ctx)
  }

  /// Runs `body`, which can call user code. The aggregate fails when its state would miss stored
  /// events afterwards.
  ///
  /// It also fails when the recovery made no first behavior, because nothing could handle a command then.
  ///
  /// Two cases would lose stored events. A supervisor inside the aggregate would restart it with the state of
  /// the last recovery, so none restarts while `body` runs (#2533). And when the callback of a write
  /// fails, the behavior in place does not know the events, so a supervisor around this host must not
  /// resume it.
  ///
  /// A stash that unstashes while `body` runs leaves its messages to [`Self::advance`].
  fn run(
    &self,
    ctx: &mut dyn ActorContext<M>,
    body: impl FnOnce(&mut dyn ActorContext<M>) -> Result<Behavior<M>, ActorError>,
  ) -> Result<Behavior<M>, ActorError> {
    let outer = ctx.effector_scope().map(|scope| mem::replace(scope, EffectorScope::running()));
    let outcome = Self::catch(ctx, body);
    // `catch` returns also after a panic, so the scope cannot go on for the supervisors and stashes
    // around this host.
    let scope = ctx.effector_scope().zip(outer).map(|(scope, outer)| mem::replace(scope, outer));
    let mut scope = scope.unwrap_or_default();
    self.cell.add_unstashes(scope.take_unstashes());
    if scope.has_refused_restart() {
      let cause = match outcome {
        | Err(error) => failure_text(ctx, &error),
        | Ok(_) => "another supervisor handled the failure".to_string(),
      };
      return self.fail(ctx, EffectorError::RestartInside(cause).into());
    }
    match outcome {
      | Err(error) if self.cell.has_unapplied() || self.cell.current().is_none() => self.fail(ctx, error),
      | outcome => outcome,
    }
  }

  /// Runs `body`, and returns its panic as an error.
  fn catch(
    ctx: &mut dyn ActorContext<M>,
    body: impl FnOnce(&mut dyn ActorContext<M>) -> Result<Behavior<M>, ActorError>,
  ) -> Result<Behavior<M>, ActorError> {
    let mut body = Some(body);
    let mut outcome = Ok(Behaviors::same());
    let caught = execution_host().catch(&mut || {
      if let Some(body) = body.take() {
        outcome = body(ctx);
      }
    });
    caught.map_err(ActorError::from_panic_payload).and(outcome)
  }

  /// Installs `next`, which has started, and lets it handle its unstashes and then the waiting inputs,
  /// until one of them starts a write.
  ///
  /// So a message leaves a stash when the one before has been handled or its events are stored, and
  /// before the commands that arrived during a write (`StashManagement.scala:77-90`,
  /// `Running.scala:303-344, 831-833`).
  fn advance(&self, ctx: &mut dyn ActorContext<M>, mut next: Behavior<M>) -> Result<Behavior<M>, ActorError> {
    loop {
      let requests = ctx.effector_scope().map(EffectorScope::take_unstashes);
      self.cell.add_unstashes(requests.unwrap_or_default());
      if !next.is_alive() {
        break;
      }
      let current = next;
      self.cell.set_current(current.clone());
      next = if let Some(unstash) = self.cell.next_unstash() {
        EffectorScope::with_current(ctx, &current, |ctx| {
          unstash.handle_next(ctx, &current)?.canonicalize(&current, ctx)?.start(ctx)
        })?
      } else {
        match self.cell.next_ready() {
          | Some(Input::Signal(signal)) => self.react(ctx, current, signal)?,
          | Some(input) => Self::interpret(ctx, &current, input)?,
          | None => return Ok(Behaviors::same()),
        }
      };
    }
    if next.failed_cause().is_none() {
      self.report_oldest_waiting(ctx);
    }
    Ok(next)
  }

  /// Lets `current` handle `signal`, and returns the behavior that follows.
  ///
  /// `stopped` waits for the write and the waiting commands, as a `PoisonPill` does
  /// (`Running.scala:757-762, 883-886`). A failure does not wait: Pekko lets the handler's exception
  /// out at once (`Running.scala:887-889`, `BehaviorSetup.scala:170-187`).
  fn react(
    &self,
    ctx: &mut dyn ActorContext<M>,
    current: Behavior<M>,
    signal: Signal,
  ) -> Result<Behavior<M>, ActorError> {
    let next = Self::interpret(ctx, &current, Input::Signal(signal))?;
    if next.is_alive() || next.failed_cause().is_some() || !self.cell.has_unfinished() {
      return Ok(next);
    }
    self.cell.stop_after_waiting(Input::Stop(next));
    Ok(current)
  }

  fn on_reply(&self, ctx: &mut dyn ActorContext<M>, reply: StoreReply<S, E>) -> Result<Behavior<M>, ActorError> {
    match reply {
      | StoreReply::Recovered(state) if self.cell.complete_recovery() => {
        // No behavior runs yet, and `same` cannot be the first one.
        let first = EffectorScope::with_current(ctx, &Behaviors::same(), |ctx| {
          let first = (self.on_recovered)(ctx, state, self.effector.clone())?.validate_as_initial();
          first.start(ctx).map(Behavior::validate_as_initial)
        })?;
        self.advance(ctx, first)
      },
      | StoreReply::Persisted(events) => match (self.cell.complete_persist(), self.cell.current()) {
        | (Some(continuation), Some(current)) => {
          let continuation: StoredContinuation<M> = Box::new(move |ctx| continuation(ctx, events));
          let next = EffectorScope::with_current(ctx, &current, |ctx| {
            ContinuationBehavior::run(ctx, &current, continuation)?.start(ctx)
          })?;
          self.advance(ctx, next)
        },
        | _ => Ok(Behaviors::same()),
      },
      | StoreReply::Failed(error) => self.fail(ctx, error.into()),
      | StoreReply::Recovered(_) => Ok(Behaviors::same()),
    }
  }

  /// Fails the aggregate with `error`. A queued termination of the store must not reach the
  /// behavior that a restart starts.
  fn fail(&self, ctx: &mut dyn ActorContext<M>, error: ActorError) -> Result<Behavior<M>, ActorError> {
    self.cell.fail();
    ctx.unwatch(self.effector.store());
    Err(error)
  }

  /// Pekko unstashes one command after each handled one. The behavior that stopped cannot take it,
  /// so it becomes a dead letter (`StashManagement.scala:77-90`, `StashBufferImpl.scala:232-248`),
  /// and the other commands are cleared (`EventSourcedBehaviorImpl.scala:237-242`). A command that the
  /// aggregate unstashes comes before one that arrived during a write.
  fn report_oldest_waiting(&self, ctx: &mut dyn ActorContext<M>) {
    let waiting = self.cell.take_waiting();
    let unstash = self.cell.take_unstashes().into_iter().find_map(|mut due| due.begin_turn().then_some(due));
    if let Some(unstash) = unstash {
      unstash.discard_next(ctx);
    } else if let Some(oldest) = waiting.into_iter().find(Input::is_command) {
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
      | Input::Command(command) => Message::from_envelope(DroppedCommand::new(command)),
      | Input::Erased(message) => Message::new(Mutex::new(message)),
      | Input::Signal(_) | Input::Stop(_) => return,
    };
    ctx.publish_dropped(message, reason);
  }

  /// The behavior handles a signal at once, also during a write (`Running.scala:882-890`). Before the
  /// recovery ends there is no behavior, so a signal waits.
  ///
  /// A `PoisonPill` stops the aggregate after everything that it still has to handle, and its handler
  /// does not see it (`Running.scala:287-294, 882-886`).
  ///
  /// Commands can still wait after a write, when one of them failed and a supervisor around this host
  /// resumed. Neither a `PoisonPill` nor another signal goes on with them, only the next command does
  /// (`Running.scala:287-294`). A signal handler that unstashes, which Pekko's cannot, starts them too.
  fn on_signal(&self, ctx: &mut dyn ActorContext<M>, signal: &Signal) -> Result<Behavior<M>, ActorError> {
    match (signal, self.cell.current()) {
      | (Signal::PreRestart | Signal::PostStop, _) => self.end(ctx, signal),
      | (Signal::PoisonPill, _) if self.cell.has_failed() => Ok(Behaviors::stopped()),
      | (Signal::PoisonPill, Some(_)) if self.cell.has_unfinished() => {
        if !self.cell.awaits_stop() {
          self.cell.stop_after_waiting(Input::Stop(Behaviors::stopped()));
        }
        Ok(Behaviors::same())
      },
      | (Signal::PoisonPill, _) => self.admit(ctx, Input::Stop(Behaviors::stopped())),
      | (Signal::Supervisor(owned), Some(current)) => {
        let next = EffectorScope::with_current(ctx, &current, |ctx| {
          current.interpret_supervisor_signal(ctx, *owned)?.canonicalize(&current, ctx)?.start(ctx)
        })?;
        self.advance(ctx, next)
      },
      | (signal, Some(current)) => {
        let next = self.react(ctx, current, signal.clone())?;
        let requests = ctx.effector_scope().map(EffectorScope::take_unstashes).unwrap_or_default();
        if next.is_alive() && requests.is_empty() {
          self.cell.set_current(next);
          return Ok(Behaviors::same());
        }
        self.cell.add_unstashes(requests);
        self.advance(ctx, next)
      },
      | (signal, None) => {
        self.cell.wait(signal.clone());
        Ok(Behaviors::same())
      },
    }
  }

  /// Hands `signal` to the aggregate's behavior now, whatever the phase is.
  ///
  /// The store stops here, because a supervisor can leave the children of a restarted actor alive. So
  /// the handler of `signal` gets [`EffectorError::NotReady`] when it persists events.
  fn end(&self, ctx: &mut dyn ActorContext<M>, signal: &Signal) -> Result<Behavior<M>, ActorError> {
    ctx.unwatch(self.effector.store());
    ctx.stop(self.effector.store());
    self.cell.fail();
    match self.cell.current() {
      | Some(current) => EffectorScope::with_current(ctx, &current, |ctx| current.interpret_signal(ctx, signal))
        .map(|_| Behaviors::same()),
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
    let mut message = Some(message);
    // An aggregate of `Box<dyn Any + Send>` gets the answer of its store as a command.
    let erased = (&mut message as &mut dyn Any).downcast_mut::<Option<Box<dyn Any + Send>>>();
    if let Some(answer) = erased.and_then(|message| message.take_if(|message| message.is::<StoreAnswer<S, E>>())) {
      return self.receive_any(ctx, answer);
    }
    match message {
      | Some(command) => self.run(ctx, |ctx| self.admit(ctx, Input::Command(command))),
      | None => Ok(Behaviors::same()),
    }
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
        return if store == *self.effector.store() {
          self.run(ctx, |ctx| self.on_reply(ctx, reply))
        } else {
          Ok(Behaviors::same())
        };
      },
      | Err(message) => message,
    };
    let input = match message.downcast::<M>() {
      | Ok(command) => Input::Command(*command),
      | Err(message) => Input::Erased(message),
    };
    self.run(ctx, |ctx| self.admit(ctx, input))
  }

  fn receive_signal(&self, ctx: &mut dyn ActorContext<M>, signal: &Signal) -> Result<Behavior<M>, ActorError> {
    if let Some(terminated) = signal.terminated() {
      if terminated.actor_ref() == self.effector.store() {
        let reason = match signal {
          | Signal::ChildFailed(failed) => failed.cause().message().unwrap_or("failed").to_string(),
          | _ => "stopped".to_string(),
        };
        return self.fail(ctx, EffectorError::StoreTerminated(reason).into());
      }
    }
    self.run(ctx, |ctx| self.on_signal(ctx, signal))
  }
}
