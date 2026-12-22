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

//! The next state a finite state machine moves to after an event.

use alloc::boxed::Box;

use crate::kernel::actor::fsm::FsmStopReason;
use crate::kernel::actor::fsm::FsmTimeout;
use crate::kernel::actor::fsm::FsmView;
use crate::kernel::actor::ActorContext;
use crate::kernel::message::Message;

/// A state function, as a `whenUnhandled` replacement carried by a state.
use alloc::vec::Vec;
use core::any::Any;
pub(crate) type UnhandledFunction<S, D> =
  Box<dyn FnMut(&mut ActorContext<'_>, &FsmView<S>, &Message, &D) -> Option<FsmState<S, D>> + Send>;

/// The `whenUnhandled` change a state asks its machine to make when the
/// machine applies it.
/// The pieces [`FsmState::into_parts`] hands back: the target state,
/// the replacement data, the replies, the per-transition timeout
/// override, the stop reason, and the `whenUnhandled` change.
pub(crate) type FsmStateParts<S, D> =
  (Option<S>, Option<D>, Vec<Message>, Option<FsmTimeout>, Option<FsmStopReason>, Option<UnhandledChange<S, D>>);

pub(crate) enum UnhandledChange<S, D> {
  /// Replace the unhandled function.
  Set(UnhandledFunction<S, D>),
  /// Restore the default unhandled behaviour.
  Clear,
}

/// What a state function of an [`Fsm`](crate::kernel::actor::fsm::Fsm) answers for
/// one event: the state to move to, whether the move is reported to the
/// transition handlers, and the data to keep.
///
/// Mirrors `org.apache.pekko.actor.FSM.State` as `goto`, `stay`, and `using`
/// build it. Pekko's `goto` and `stay` are methods of the machine that copy the
/// current data; the port builds the value without the machine and lets the
/// machine keep its current data unless `using` replaced it.
pub struct FsmState<S, D> {
  target: Option<S>,
  data: Option<D>,
  replies: Vec<Message>,
  timeout: Option<FsmTimeout>,
  stop_reason: Option<FsmStopReason>,
  unhandled: Option<UnhandledChange<S, D>>,
}

impl<S, D> FsmState<S, D> {
  /// Moves to `state`, which the transition handlers hear about even when it
  /// is the current state.
  ///
  /// Mirrors `FSM.goto(nextStateName)`, whose state notifies the handlers.
  pub fn goto(state: S) -> Self {
    Self { target: Some(state), data: None, replies: Vec::new(), timeout: None, stop_reason: None, unhandled: None }
  }

  /// Keeps the current state without telling the transition handlers.
  ///
  /// Mirrors `FSM.stay()`, which is `goto(stateName)` with the notification
  /// switched off.
  pub fn stay() -> Self {
    Self { target: None, data: None, replies: Vec::new(), timeout: None, stop_reason: None, unhandled: None }
  }

  /// Stops the machine with `Normal` as the reason, keeping the current
  /// state and data.
  ///
  /// Mirrors `FSM.stop()`, which is `stop(Normal)`. The move does not go
  /// through the transition handlers or the listeners: the replies recorded
  /// with [`replying`](Self::replying) are sent, the machine records the
  /// reason, ends its timers, and asks its actor to stop.
  pub fn stop() -> Self {
    Self::stop_with_reason(FsmStopReason::Normal)
  }

  /// Stops the machine with `reason`, keeping the current state and data.
  ///
  /// Mirrors `FSM.stop(reason)`, which is `stop(reason, stateData)`.
  pub fn stop_with_reason(reason: FsmStopReason) -> Self {
    Self::stay().with_stop_reason(reason)
  }

  /// Stops the machine with `reason` and replaces the data it keeps.
  ///
  /// Mirrors `FSM.stop(reason, stateData)`, which is
  /// `stay().using(stateData).withStopReason(reason)`.
  pub fn stop_with_reason_and_data(reason: FsmStopReason, data: D) -> Self {
    Self::stop_with_reason(reason).using(data)
  }

  /// Records why the machine stops when it applies this state.
  ///
  /// Mirrors `FSM.State.withStopReason`, which is `private[pekko]` in the
  /// original and stays non-public here for the same reason: the three
  /// `stop` constructors are the ways a state asks for a stop.
  pub(crate) fn with_stop_reason(mut self, reason: FsmStopReason) -> Self {
    self.stop_reason = Some(reason);
    self
  }

  /// Replaces the data the machine keeps in the next state.
  ///
  /// Mirrors `FSM.State.using(nextStateData)`.
  pub fn using(mut self, data: D) -> Self {
    self.data = Some(data);
    self
  }

  /// Selects the state timeout of this entry, overriding the timeout the
  /// state was registered with.
  ///
  /// Mirrors `FSM.State.forMax(timeout)`: a finite duration arms the state
  /// timer for that long, and [`FsmTimeout::Infinite`] disables the state's
  /// own timeout for this entry. A finite duration over the scheduler's
  /// limit (`FSM_TIMER_MAX_DELAY` under the default tick) panics when
  /// the move arms it, as Pekko's
  /// scheduler rejects such a delay; a duration of exactly
  /// `i64::MAX` nanoseconds arms nothing and does not panic, as
  /// Pekko's `SomeMaxFiniteDuration` is the value `forMax` carries
  /// for an effectively disabled timeout.
  pub fn for_max(mut self, timeout: FsmTimeout) -> Self {
    self.timeout = Some(timeout);
    self
  }

  /// Replaces the machine's `whenUnhandled` function when the machine
  /// applies this state.
  ///
  /// Mirrors calling `whenUnhandled` inside a state function of the
  /// original: the replacement takes effect from the next event.
  pub fn with_unhandled<F>(mut self, function: F) -> Self
  where
    F: FnMut(&mut ActorContext<'_>, &FsmView<S>, &Message, &D) -> Option<FsmState<S, D>> + Send + 'static,
  {
    self.unhandled = Some(UnhandledChange::Set(Box::new(function)));
    self
  }

  /// Restores the machine's default unhandled behaviour when the machine
  /// applies this state.
  ///
  /// Mirrors `whenUnhandled(NullFunction)` of the original: the default,
  /// which logs a warning and stays, takes over from the next event.
  pub fn clear_unhandled(mut self) -> Self {
    self.unhandled = Some(UnhandledChange::Clear);
    self
  }

  /// Records a reply to send to the sender of the event being handled,
  /// before the transition handlers run and before the listeners are
  /// told.
  ///
  /// Mirrors `FSM.State.replying(msg)`. Pekko's `makeTransition` sends
  /// the replies first; calling `replying` more than once sends every
  /// recorded reply, in the order they were recorded. When the move
  /// names a state that does not exist, no reply is sent, as Pekko
  /// sends none when the transition does not happen.
  pub fn replying<M: Any + Send + Sync>(mut self, message: M) -> Self {
    self.replies.push(Message::new(message));
    self
  }

  /// Returns the state this value moves to, if it names one.
  pub(crate) fn target_ref(&self) -> Option<&S> {
    self.target.as_ref()
  }

  pub(crate) fn into_parts(self) -> FsmStateParts<S, D> {
    (self.target, self.data, self.replies, self.timeout, self.stop_reason, self.unhandled)
  }
}
