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

//! The move to the next state, the notices that report it, and the stop
//! that ends the machine.

#![cfg_attr(not(test), deny(clippy::expect_used))]

use alloc::boxed::Box;

use fraktor_actor_domain::fsm::FsmTerminationDecision;
use fraktor_actor_domain::fsm::FsmTransitionDecision;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::fsm::Fsm;
use crate::kernel::actor::fsm::FsmState;
use crate::kernel::actor::fsm::FsmStopReason;
use crate::kernel::actor::fsm::FsmTimeout;
use crate::kernel::actor::fsm::FsmView;
use crate::kernel::actor::fsm::Transition;
use crate::kernel::actor::fsm::TransitionHandler;
use crate::kernel::actor::logging::LogLevel;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::ActorContext;

/// A termination handler: hears why the machine stopped, with the state
/// and data it stopped in.
pub(super) type TerminationHandler<S, D> = Box<dyn FnMut(&mut ActorContext<'_>, &FsmStopReason, &S, &D) + Send>;

/// How the machine came into its current state: what Pekko's `currentState`
/// says besides the name, the data, the stop reason, and the replies
/// (`FSM.scala:180-229`). `initialize` enters the state once more the same way.
///
/// The default is the entry that `startWith` makes.
#[derive(Clone, Copy, Default)]
pub(super) struct StateEntry {
  /// Whether nobody hears of the entry when it keeps the state name, as after
  /// `stay` (`SilentState`).
  pub(super) silent: bool,
  /// The timeout that takes the place of the registered one.
  pub(super) timeout: Option<FsmTimeout>,
}

impl StateEntry {
  /// Returns how `next` is entered.
  fn of<S, D>(next: &FsmState<S, D>) -> Self {
    Self { silent: next.target.is_none(), timeout: next.timeout }
  }
}

impl<S, D> Fsm<S, D>
where
  S: Clone + PartialEq + Send + Sync + 'static,
  D: Send + 'static,
{
  /// Sets the handler called when the machine stops, replacing the one set
  /// before.
  ///
  /// Mirrors `FSM.onTermination(terminationHandler)` as `AbstractFSM`'s
  /// `onTermination(FSMStopBuilder)` exposes it to Java: the handler
  /// receives the fields of the original's `StopEvent`, the reason, the
  /// state name, and the state data. A handler that matches only some
  /// reasons does nothing for the others, as the original's partial
  /// function is not defined for them.
  ///
  /// The handler runs at the end of the machine's `terminate`, once per
  /// recorded stop reason, after the timers are cancelled and the stopping
  /// state is in place: so the state and data are the ones the stop named,
  /// the new data of `stop_with_reason_and_data` included. A stop from a
  /// state function sends the recorded replies before the handler runs and
  /// stops the actor after it. A stop from outside the machine reaches it
  /// with [`FsmStopReason::Shutdown`] from `post_stop`, as does a restart.
  /// A `goto` into a state with no state function calls it with the
  /// failure `Next state ... does not exist`, and the actor keeps running.
  /// No transition handler and no listener hears a stop.
  pub fn on_termination<F>(&mut self, handler: F)
  where
    F: FnMut(&mut ActorContext<'_>, &FsmStopReason, &S, &D) + Send + 'static,
  {
    self.termination_handler = Some(Box::new(handler));
  }

  /// Ends the machine's timers as Pekko's `terminate` does: it works
  /// only while no stop reason is recorded. It logs a failure reason,
  /// a missing state or an explicit `Failure` stop, before cancelling
  /// timers. It records the reason, cancels every named timer and the
  /// state timer, and keeps the state and data the stopping state `next`
  /// carries. Last it calls the termination handler
  /// with the reason and the state and data it keeps.
  pub(super) fn terminate(&mut self, context: &mut ActorContext<'_>, next: FsmState<S, D>, reason: FsmStopReason) {
    let decision = FsmTerminationDecision::decide(
      self.stop_reason.is_some(),
      self.current.is_some(),
      next.target.is_some(),
      next.data.is_some(),
    );
    if !decision.proceed {
      return;
    }
    // Pekko's `logTermination` publishes `log.error(msg.toString)` for a
    // failure cause and nothing for `Normal` or `Shutdown`.
    if let FsmStopReason::Failure(cause) = &reason {
      context.log(LogLevel::Error, || cause.display_text());
    }
    self.stop_reason = Some(reason);
    self.timers.get_mut().cancel_all();
    self.state_timer.cancel();
    // Pekko's `terminate` ends with `currentState = nextState`, so the
    // reason and, when the stopping state names one, the new state name
    // and data are what the machine keeps. A `stay`-based stop names
    // neither and keeps the pair that already stands.
    self.entry = StateEntry::of(&next);
    let next_name = match next.target {
      | Some(target) => target,
      | None => match self.current.as_ref() {
        | Some((name, _)) => name.clone(),
        | None => return,
      },
    };
    let next_data = match next.data {
      | Some(data) => Some(data),
      | None => self.current.take().map(|(_, data)| data),
    };
    if let Some(next_data) = next_data {
      self.current = Some((next_name, next_data));
      #[cfg(feature = "test-support")]
      if let Some(handle) = &self.handle {
        if let Some((state, data)) = self.current.as_ref() {
          handle.write_snapshot(state, data);
        }
      }
    }
    // Pekko's `terminate` ends by handing
    // `StopEvent(reason, stateName, stateData)` of the state it just put in
    // place to `terminateEvent`.
    if decision.invoke_handler {
      if let (Some(handler), Some(reason), Some((state, data))) =
        (self.termination_handler.as_mut(), self.stop_reason.as_ref(), self.current.as_ref())
      {
        handler(context, reason, state, data);
      }
    }
  }

  /// Enters `next` as Pekko's `makeTransition` does (`FSM.scala:886-914`): it
  /// makes the move and arms the state timer for the state it entered.
  ///
  /// # Errors
  ///
  /// Returns the error of [`make_transition`](Self::make_transition), and the
  /// scheduler's refusal of the state timer. The move stands after a refusal.
  pub(super) fn enter(
    &mut self,
    context: &mut ActorContext<'_>,
    next: FsmState<S, D>,
    sender: ActorRef,
  ) -> Result<(), ActorError> {
    if self.make_transition(context, next, sender)? {
      self.arm_selected_timeout(context)?;
    }
    Ok(())
  }

  /// Moves to `next`, telling the handlers when Pekko's `makeTransition` would.
  ///
  /// A move into a state with no state function keeps the current state and
  /// data, tells no handler, notifies no listener, and sends no reply.
  /// Pekko's `makeTransition` records the failure
  /// `Next state %s does not exist` through `terminate`, which logs it
  /// and ends the timers while the actor continues running.
  ///
  /// When the move happens, the replies recorded with `replying` are
  /// sent to the event's sender first, then the handlers run, then the
  /// listeners are told, which is Pekko's order. Returns whether the move
  /// happened, which a caller that arms the state timer only for a move
  /// that took place needs to know.
  ///
  /// # Errors
  ///
  /// Returns the error of a transition handler. It ends the move where an
  /// exception ends `makeTransition` (`FSM.scala:894-900`): the replies are
  /// out, no later handler and no listener hears of the move, and the machine
  /// keeps its state and data.
  pub(super) fn make_transition(
    &mut self,
    context: &mut ActorContext<'_>,
    next: FsmState<S, D>,
    sender: ActorRef,
  ) -> Result<bool, ActorError> {
    let Some((current_state, current_data)) = self.current.as_ref() else {
      return Ok(false);
    };
    let current_state = current_state.clone();
    let entry = StateEntry::of(&next);
    let FsmState { target, data, replies, stop_reason, .. } = next;
    let next_state = target.unwrap_or_else(|| current_state.clone());
    let decision =
      FsmTransitionDecision::decide(true, !entry.silent, self.has_state(&next_state), current_state != next_state);
    if !decision.moved {
      let reason = self.missing_state_reason(&next_state);
      self.terminate(context, FsmState::stay(), reason);
      return Ok(false);
    }
    let self_ref = context.self_ref();
    for reply in replies {
      sender.send_message(reply, self_ref.clone());
    }
    if decision.reported {
      for handler in self.transition_handlers.iter_mut() {
        match handler {
          | TransitionHandler::Plain(handler) => {
            handler(context, &current_state, &next_state, current_data, data.as_ref().unwrap_or(current_data));
          },
          | TransitionHandler::WithView(handler) => {
            let view = FsmView::new(self.listeners.len(), current_state.clone(), &self.timers);
            handler(context, &view, &current_state, &next_state)?;
          },
        }
      }
      self.notify_listeners(context, &current_state, &next_state);
    }
    match data {
      | Some(next_data) => {
        self.current = Some((next_state, next_data));
      },
      | None => {
        if let Some((_, current_data)) = self.current.take() {
          self.current = Some((next_state, current_data));
        }
      },
    }
    self.entry = entry;
    // A transition that takes place clears the stop reason, as
    // Pekko's `makeTransition` replaces `currentState` with a state
    // that carries no reason. Only the current state itself, which
    // `initialize` passes, brings its reason along.
    if decision.clears_stop_reason {
      self.stop_reason = stop_reason;
    }
    #[cfg(feature = "test-support")]
    if let (Some(handle), Some((state, data))) = (&self.handle, &self.current) {
      handle.write_snapshot(state, data);
    }
    Ok(true)
  }

  fn notify_listeners(&mut self, context: &mut ActorContext<'_>, from: &S, to: &S) {
    if self.listeners.is_empty() {
      return;
    }
    let self_ref = context.self_ref();
    let notice = Transition { fsm: self_ref, from: from.clone(), to: to.clone() };
    for listener in &self.listeners {
      context.tell(listener, notice.clone());
    }
  }
}
