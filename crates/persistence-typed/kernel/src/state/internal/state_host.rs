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

//! The behavior of a state-sourced aggregate in all of its phases
//! (`RequestingRecoveryPermit.scala`, `Recovering.scala`, `Running.scala`).

use alloc::{boxed::Box, format, sync::Arc};
use core::{any::Any, mem};

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message, UserValue};
use fraktor_actor_port::execution_host;
use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors, DeathPactError, ExtensibleBehavior, Signal},
  context::{ActorContext, EffectorScope},
};
use fraktor_persistence_kernel::permitter::RecoveryPermitGranted;
use fraktor_persistence_typed_domain::{
  state_effector::{StateEffectorEvent, StateEffectorPhase},
  StateRevision,
};

use super::{
  signal_delivery::deliver_signal,
  state_reply::StateReply,
  store_failure::StoreFailure,
  store_interactions::{end_recovery, load, start_recovery_timer},
  StateCell,
};
use crate::{
  internal::{
    drop_input, handle_typed_stash_overflow, AdmitOutcome, ContinuationBehavior, IncarnationReply, Input, SignalGuard,
  },
  state::{DurableStateSignal, DurableStateStoreError, StateEffectorSignal, StateQuery, StateSourcedEffector},
  EffectorError, RecoveryTimedOutError,
};

type Outcome<M> = Result<Behavior<M>, ActorError>;
type OnRecovered<S, M> = dyn Fn(&mut dyn ActorContext<M>, &S, StateSourcedEffector<S, M>) -> Outcome<M> + Send + Sync;

/// Runs one incarnation of a state-sourced aggregate in the aggregate's own actor.
pub(crate) struct StateHost<S, M: 'static> {
  cell: Arc<StateCell<S, M>>,
  effector: StateSourcedEffector<S, M>,
  on_recovered: Arc<OnRecovered<S, M>>,
}

impl<S, M> StateHost<S, M>
where
  S: Send + 'static,
  M: Send + 'static,
{
  pub(crate) fn new(
    cell: Arc<StateCell<S, M>>,
    effector: StateSourcedEffector<S, M>,
    on_recovered: Arc<OnRecovered<S, M>>,
  ) -> Self {
    Self { cell, effector, on_recovered }
  }

  /// Handles an answer of the store or the timer. One that the phase does not wait for is unhandled
  /// (`Recovering.scala:97-101`, `Running.scala:297-308`).
  fn on_reply(&self, ctx: &mut dyn ActorContext<M>, reply: &StateReply) -> Outcome<M> {
    match reply {
      | StateReply::Loaded(Ok((value, revision))) => self.on_loaded(ctx, value.as_ref(), *revision),
      | StateReply::Loaded(Err(cause)) => self.fail_recovery(ctx, StateEffectorEvent::GetFailed, cause.clone()),
      | StateReply::RecoveryTimeout => {
        let timeout = self.cell.recovery_timeout();
        let cause = RecoveryTimedOutError::new(format!("Recovery timed out, didn't get state within {timeout:?}"));
        self.fail_recovery(ctx, StateEffectorEvent::RecoveryTimedOut, ActorError::no_stack_trace(cause))
      },
      | StateReply::Written(Ok(())) => self.on_written(ctx),
      | StateReply::Written(Err(failure)) => self.on_write_failed(failure),
    }
  }

  /// Starts to load the state (`RequestingRecoveryPermit.scala:84-89`, `Recovering.scala:56-87`).
  fn on_permit_granted(&self, ctx: &mut dyn ActorContext<M>) -> Outcome<M> {
    let step = self.cell.step(StateEffectorEvent::PermitGranted);
    end_recovery(&self.cell, step);
    if !step.accepted {
      return Ok(Behaviors::unhandled());
    }
    match start_recovery_timer(ctx, &self.cell).and_then(|()| load(ctx, &self.cell)) {
      | Ok(()) => Ok(Behaviors::same()),
      | Err(cause) => self.fail_recovery(ctx, StateEffectorEvent::GetFailed, cause),
    }
  }

  /// Ends the recovery (`Recovering.scala:155-205`).
  ///
  /// A failure of the snapshot adapter or of the handler of `RecoveryCompleted` leaves as it is, and
  /// is no failure of the store.
  fn on_loaded(&self, ctx: &mut dyn ActorContext<M>, value: Option<&Message>, revision: u64) -> Outcome<M> {
    if self.cell.phase() != StateEffectorPhase::Recovering {
      return Ok(Behaviors::unhandled());
    }
    let config = self.cell.config();
    let state = match value {
      | Some(value) => config.snapshot_adapter.adapt_from_journal(value)?,
      | None => (config.initial_state)(),
    };
    self.cell.show(UserValue::new(state));
    let revision = StateRevision::new(revision);
    end_recovery(&self.cell, self.cell.step(StateEffectorEvent::GetSucceeded { revision }));
    let completed = StateEffectorSignal::DurableState(DurableStateSignal::RecoveryCompleted);
    deliver_signal(ctx, &self.cell, &completed, false)?;
    if self.stops_when_idle() {
      return Ok(Behaviors::stopped());
    }
    match self.first_behavior(ctx) {
      | Ok(first) => self.advance(ctx, first),
      | Err(error) => {
        end_recovery(&self.cell, self.cell.step(StateEffectorEvent::Ended));
        Err(error)
      },
    }
  }

  fn first_behavior(&self, ctx: &mut dyn ActorContext<M>) -> Outcome<M> {
    let made = EffectorScope::with_current(ctx, &Behaviors::same(), |ctx| {
      self.cell.lend(|state| (self.on_recovered)(ctx, state, self.effector.clone()))
    });
    let initial = made.ok_or(EffectorError::NotReady)??.validate_as_initial();
    EffectorScope::with_current(ctx, &Behaviors::same(), |ctx| initial.start(ctx).map(Behavior::validate_as_initial))
  }

  /// Fails the actor after a recovery without a state (`Recovering.scala:124-149`).
  fn fail_recovery(&self, ctx: &mut dyn ActorContext<M>, event: StateEffectorEvent, cause: ActorError) -> Outcome<M> {
    let step = self.cell.step(event);
    if !step.fail_actor {
      return Ok(Behaviors::unhandled());
    }
    let failed = StateEffectorSignal::DurableState(DurableStateSignal::RecoveryFailed(cause.clone()));
    deliver_signal(ctx, &self.cell, &failed, true)?;
    end_recovery(&self.cell, step);
    let error = DurableStateStoreError::recovery(self.cell.persistence_id(), cause.clone());
    Err(ActorError::from(error).with_cause(cause))
  }

  /// Shows the written state, runs the callback and then the waiting commands
  /// (`Running.scala:319-349`).
  fn on_written(&self, ctx: &mut dyn ActorContext<M>) -> Outcome<M> {
    if !self.cell.step(StateEffectorEvent::WriteSucceeded).accepted {
      return Ok(Behaviors::unhandled());
    }
    let (Some(write), Some(current)) = (self.cell.take_write(), self.cell.current()) else {
      return Err(EffectorError::NotReady.into());
    };
    self.cell.show(write.state);
    let next = EffectorScope::with_current(ctx, &current, |ctx| {
      ContinuationBehavior::run(ctx, &current, write.on_written)?.start(ctx)
    })?;
    self.advance(ctx, next)
  }

  /// Fails the actor. The visible state stays the one before the write (`Running.scala:331-354`).
  fn on_write_failed(&self, failure: &StoreFailure) -> Outcome<M> {
    let StoreFailure { cause, is_revision_conflict } = failure;
    let event =
      if *is_revision_conflict { StateEffectorEvent::RevisionConflict } else { StateEffectorEvent::WriteFailed };
    if !self.cell.step(event).fail_actor {
      return Ok(Behaviors::unhandled());
    }
    drop(self.cell.take_write());
    let (persistence_id, revision) = (self.cell.persistence_id(), self.cell.last_revision());
    let error = DurableStateStoreError::persist(persistence_id, revision, *is_revision_conflict, cause.clone());
    Err(ActorError::from(error).with_cause(cause.clone()))
  }

  fn stops_when_idle(&self) -> bool {
    self.cell.is_idle() && self.cell.step(StateEffectorEvent::StashDrained).stop_actor
  }

  fn admit(&self, ctx: &mut dyn ActorContext<M>, input: Input<M>) -> Outcome<M> {
    self.on_admitted(ctx, self.cell.admit(input))
  }

  fn on_admitted(&self, ctx: &mut dyn ActorContext<M>, admitted: AdmitOutcome<M>) -> Outcome<M> {
    match admitted {
      | AdmitOutcome::Handle(input, current) => {
        return self.run(ctx, |ctx| {
          if self.answers(&input)? {
            return Ok(Behaviors::same());
          }
          let next = Self::interpret(ctx, &current, input)?;
          self.advance(ctx, next)
        });
      },
      | AdmitOutcome::Stashed => {},
      | AdmitOutcome::Overflow(input) => {
        let settings = &self.cell.config().settings;
        handle_typed_stash_overflow(ctx, settings.stash_overflow_strategy, settings.stash_capacity, input)?;
      },
      | AdmitOutcome::Unhandled(Input::Command(command)) => ctx.on_unhandled(command),
      | AdmitOutcome::Unhandled(_) => ctx.on_unhandled_empty(),
      | AdmitOutcome::Discard(input) => Self::discard(ctx, input),
    }
    Ok(Behaviors::same())
  }

  /// Answers `input` when it is a question of a test kit (`Running.scala:184-198`).
  fn answers(&self, input: &Input<M>) -> Result<bool, EffectorError> {
    let Input::Erased(message) = input else {
      return Ok(false);
    };
    let Some(query) = message.downcast_ref::<Message>().and_then(Message::downcast_ref::<StateQuery<S>>) else {
      return Ok(false);
    };
    self.cell.lend(|state| query.answer(self.cell.persistence_id(), state)).ok_or(EffectorError::NotReady)?;
    Ok(true)
  }

  fn interpret(ctx: &mut dyn ActorContext<M>, current: &Behavior<M>, input: Input<M>) -> Outcome<M> {
    EffectorScope::with_current(ctx, current, |ctx| {
      let next = match input {
        | Input::Command(command) => ctx.try_delegate(current.clone(), command)?,
        | Input::Erased(message) => current.interpret_any_message(ctx, message)?.canonicalize(current, ctx)?,
        | Input::Stop(stopped) => stopped,
      };
      next.start(ctx)
    })
  }

  /// Runs `body` with the unstashes of the aggregate going to the cell, and turns a panic into an
  /// error.
  fn run(
    &self,
    ctx: &mut dyn ActorContext<M>,
    body: impl FnOnce(&mut dyn ActorContext<M>) -> Outcome<M>,
  ) -> Outcome<M> {
    let outer = ctx.effector_scope().map(|scope| mem::replace(scope, EffectorScope::running_allowing_restart()));
    let mut body = Some(body);
    let mut outcome = Ok(Behaviors::same());
    let caught = execution_host().catch(&mut || {
      if let Some(body) = body.take() {
        outcome = body(ctx);
      }
    });
    let scope = ctx.effector_scope().zip(outer).map(|(scope, outer)| mem::replace(scope, outer));
    self.cell.add_unstashes(scope.unwrap_or_default().take_unstashes());
    caught.map_err(ActorError::from_panic_payload).and(outcome)
  }

  /// Installs `next` and handles what waits, until a write begins or nothing is left
  /// (`StashManagement.scala:77-105`).
  ///
  /// Only a command takes the next input out of the stash after it. An answered question leaves the
  /// rest there until the next command, and leaves a poisoned aggregate alive
  /// (`Running.scala:174-181,184-198,379-382`). A stop that waits in the stash has no counterpart in
  /// Pekko, and goes on past a question.
  fn advance(&self, ctx: &mut dyn ActorContext<M>, mut next: Behavior<M>) -> Outcome<M> {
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
      } else if let Some(input) = self.cell.next_ready() {
        if !self.answers(&input)? {
          Self::interpret(ctx, &current, input)?
        } else if self.cell.awaits_stop() {
          current
        } else {
          return Ok(Behaviors::same());
        }
      } else {
        return Ok(if self.stops_when_idle() { Behaviors::stopped() } else { Behaviors::same() });
      };
    }
    if next.failed_cause().is_none() {
      self.report_oldest_waiting(ctx);
    }
    Ok(next)
  }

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
      | input => drop_input(ctx, input, "The aggregate stopped"),
    }
  }

  fn on_signal(&self, ctx: &mut dyn ActorContext<M>, signal: &Signal) -> Outcome<M> {
    let current = self.cell.current();
    match (signal, current) {
      | (Signal::PreRestart | Signal::PostStop, current) => self.end(ctx, current, signal),
      | (Signal::PoisonPill, current) => {
        let idle = current.is_some() && self.cell.is_idle();
        let stops = self.cell.step(StateEffectorEvent::PoisonPill { idle }).stop_actor;
        Ok(if stops { Behaviors::stopped() } else { Behaviors::same() })
      },
      | (Signal::Supervisor(owned), Some(current)) => {
        let next = EffectorScope::with_current(ctx, &current, |ctx| {
          current.interpret_supervisor_signal(ctx, *owned)?.canonicalize(&current, ctx)?.start(ctx)
        })?;
        self.advance(ctx, next)
      },
      | (signal, Some(current)) => self.on_running_signal(ctx, current, signal),
      | (signal, None) => {
        let handled = deliver_signal(ctx, &self.cell, &StateEffectorSignal::Actor(signal.clone()), true)?;
        Ok(if handled { Behaviors::same() } else { Behaviors::unhandled() })
      },
    }
  }

  fn on_running_signal(&self, ctx: &mut dyn ActorContext<M>, current: Behavior<M>, signal: &Signal) -> Outcome<M> {
    let next = self.react(ctx, current, signal)?;
    let requests = ctx.effector_scope().map(EffectorScope::take_unstashes).unwrap_or_default();
    if next.is_unhandled() {
      return Ok(Behaviors::unhandled());
    }
    if next.is_alive() && requests.is_empty() {
      self.cell.set_current(next);
      return Ok(Behaviors::same());
    }
    self.cell.add_unstashes(requests);
    self.advance(ctx, next)
  }

  /// Lets the behavior of the aggregate handle `signal`, and then the configured handler
  /// (`Running.scala:125-131,288-294`).
  fn react(&self, ctx: &mut dyn ActorContext<M>, current: Behavior<M>, signal: &Signal) -> Outcome<M> {
    let to_config = StateEffectorSignal::Actor(signal.clone());
    let interpreted = EffectorScope::with_current(ctx, &current, |ctx| SignalGuard::interpret(&current, ctx, signal));
    let (next, changed) = match interpreted {
      | Err(error) if error.is::<DeathPactError>() => {
        return if deliver_signal(ctx, &self.cell, &to_config, false)? { Ok(current) } else { Err(error) };
      },
      | interpreted => interpreted?,
    };
    if changed {
      return Err(EffectorError::ChangedBySignal.into());
    }
    if next.is_unhandled() {
      let handled = deliver_signal(ctx, &self.cell, &to_config, false)?;
      return Ok(if handled { current } else { next });
    }
    let next = EffectorScope::with_current(ctx, &current, |ctx| next.canonicalize(&current, ctx)?.start(ctx))?;
    Ok(self.defer_stop(current, next))
  }

  /// Keeps `current` when `next` stops while a write is open or commands wait, and stops after them.
  fn defer_stop(&self, current: Behavior<M>, next: Behavior<M>) -> Behavior<M> {
    let is_busy = self.cell.phase() == StateEffectorPhase::Persisting || !self.cell.is_idle();
    if next.is_alive() || next.failed_cause().is_some() || !is_busy {
      return next;
    }
    self.cell.stop_after_waiting(next);
    current
  }

  /// Ends the incarnation. The stash outlives a restart (`DurableStateBehaviorImpl.scala:103,165-171`).
  fn end(&self, ctx: &mut dyn ActorContext<M>, current: Option<Behavior<M>>, signal: &Signal) -> Outcome<M> {
    end_recovery(&self.cell, self.cell.step(StateEffectorEvent::Ended));
    drop(self.cell.take_write());
    drop(self.cell.take_unstashes());
    if matches!(signal, Signal::PostStop) {
      self.cell.clear_stashes();
    }
    let catch_and_log = current.is_none();
    let own = current.map_or(Ok(()), |current| {
      EffectorScope::with_current(ctx, &current, |ctx| current.interpret_signal(ctx, signal)).map(drop)
    });
    let configured = deliver_signal(ctx, &self.cell, &StateEffectorSignal::Actor(signal.clone()), catch_and_log);
    own.and(configured).map(|_| Behaviors::same())
  }
}

impl<S, M> ExtensibleBehavior<M> for StateHost<S, M>
where
  S: Send + 'static,
  M: Send + 'static,
{
  fn receive(&self, ctx: &mut dyn ActorContext<M>, message: M) -> Outcome<M> {
    self.admit(ctx, Input::Command(message))
  }

  fn receive_any(&self, ctx: &mut dyn ActorContext<M>, message: Box<dyn Any + Send>) -> Outcome<M> {
    let Some(classic) = EffectorScope::as_classic_message(&*message).cloned() else {
      let input = match message.downcast::<M>() {
        | Ok(command) => Input::Command(*command),
        | Err(message) => Input::Erased(message),
      };
      return self.admit(ctx, input);
    };
    if classic.is::<RecoveryPermitGranted>() {
      return self.run(ctx, |ctx| self.on_permit_granted(ctx));
    }
    if StateQuery::<S>::is_in(&classic) {
      let question = Input::Erased(Box::new(classic));
      return self.on_admitted(ctx, self.cell.admit_question(question));
    }
    if let Some(IncarnationReply { actor_instance_id, payload }) = classic.downcast_ref::<IncarnationReply>() {
      return match payload.downcast_ref::<StateReply>() {
        | Some(reply) if *actor_instance_id == self.cell.instance_id() => {
          self.run(ctx, |ctx| self.on_reply(ctx, reply))
        },
        // The answer to a question of an incarnation that has ended.
        | _ => Ok(Behaviors::same()),
      };
    }
    EffectorScope::into_type_mismatch_error(message).map_or_else(|_| Ok(Behaviors::unhandled()), Err)
  }

  fn receive_signal(&self, ctx: &mut dyn ActorContext<M>, signal: &Signal) -> Outcome<M> {
    self.run(ctx, |ctx| self.on_signal(ctx, signal))
  }
}
