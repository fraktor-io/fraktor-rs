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
use alloc::string::String;
use alloc::vec::Vec;

use fraktor_actor_kernel_domain::fsm::FsmTerminationDecision;
use fraktor_actor_kernel_domain::fsm::FsmTransitionDecision;

use super::fsm_value::Fsm;
use super::fsm_value::TransitionHandler;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::fsm::FsmStopReason;
use crate::kernel::actor::fsm::FsmView;
use crate::kernel::actor::fsm::Transition;
use crate::kernel::actor::ActorContext;
use crate::kernel::message::Message;

/// A termination handler: hears why the machine stopped, with the state
/// and data it stopped in.
pub(super) type TerminationHandler<S, D> = Box<dyn FnMut(&mut ActorContext<'_>, &FsmStopReason, &S, &D) + Send>;

pub(super) enum Termination {
  Stop(FsmStopReason),
  FailedTransition(FsmStopReason),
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
  /// timers. It records the reason,
  /// cancels every named timer (the live table, the executor's rows,
  /// and the test handle's records) and the state timer's executor
  /// row, and keeps the state and data the stopping state carries. The
  /// state timer's slot itself is left as it stands, as Pekko cancels
  /// `timeoutFuture` without setting it back to `None`, and the state
  /// generation does not advance. Last it calls the termination handler
  /// with the reason and the state and data it keeps.
  pub(super) fn terminate(
    &mut self,
    context: &mut ActorContext<'_>,
    target: Option<S>,
    data: Option<D>,
    termination: Termination,
  ) {
    let decision = FsmTerminationDecision::decide(
      self.stop_reason.is_some(),
      self.current.is_some(),
      target.is_some(),
      data.is_some(),
    );
    if !decision.proceed {
      return;
    }
    let reason = match termination {
      | Termination::Stop(reason) => {
        // Pekko's `logTermination` publishes `log.error(msg.toString)` for a
        // failure cause and nothing for `Normal` or `Shutdown`.
        if let FsmStopReason::Failure(cause) = &reason {
          context.publish_error(&cause.display_text());
        }
        reason
      },
      | Termination::FailedTransition(reason) => {
        // A failed move with a current state can only be a missing target.
        let message = match (&self.current, &reason) {
          | (Some(_), FsmStopReason::Failure(cause)) => cause.downcast_ref::<String>(),
          | _ => None,
        };
        if let Some(message) = message {
          context.publish_error(message);
        }
        reason
      },
    };
    self.stop_reason = Some(reason);
    let names: Vec<String> = self.timer_state.with(|state| state.timers.drain(..).map(|(name, _)| name).collect());
    for name in &names {
      context.cancel_fsm_named_timer(name, self.instance_id);
      #[cfg(feature = "test-support")]
      if let Some(handle) = &self.handle {
        handle.remove_timer_record(name);
      }
    }
    context.cancel_fsm_state_timer();
    // Pekko's `terminate` ends with `currentState = nextState`, so the
    // reason and, when the stopping state names one, the new state name
    // and data are what the machine keeps. A `stay`-based stop names
    // neither and keeps the pair that already stands.
    let next_name = match target {
      | Some(target) => target,
      | None => match self.current.as_ref() {
        | Some((name, _)) => name.clone(),
        | None => return,
      },
    };
    let next_data = match data {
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

  /// Moves to `next`, telling the handlers when Pekko's `makeTransition` would.
  ///
  /// A `goto` into a state with no state function keeps the current state and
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
  pub(super) fn make_transition(
    &mut self,
    context: &mut ActorContext<'_>,
    target: Option<S>,
    data: Option<D>,
    replies: Vec<Message>,
    sender: ActorRef,
  ) -> bool {
    let Some((current_state, current_data)) = self.current.as_ref() else {
      return false;
    };
    let current_state = current_state.clone();
    let is_goto = target.is_some();
    let next_state = target.unwrap_or_else(|| current_state.clone());
    let decision =
      FsmTransitionDecision::decide(true, is_goto, self.has_state(&next_state), current_state != next_state);
    if !decision.moved {
      return false;
    }
    let self_ref = context.self_ref();
    for reply in replies {
      sender.send_message(reply, self_ref.clone());
    }
    if decision.reported {
      for handler in &mut self.transition_handlers {
        match handler {
          | TransitionHandler::Plain(handler) => {
            handler(context, &current_state, &next_state, current_data, data.as_ref().unwrap_or(current_data));
          },
          | TransitionHandler::WithView(handler) => {
            let view = FsmView::with_timers(
              self.listeners.len(),
              current_state.clone(),
              self.timer_state.clone(),
              Some(context.fsm_clock_source()),
              context.scheduler_tick_duration(),
            );
            handler(context, &view, &current_state, &next_state);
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
    // A transition that takes place clears the stop reason, as
    // Pekko's `makeTransition` replaces `currentState` with a state
    // that carries no reason.
    if decision.clears_stop_reason {
      self.stop_reason = None;
    }
    #[cfg(feature = "test-support")]
    if let (Some(handle), Some((state, data))) = (&self.handle, &self.current) {
      handle.write_snapshot(state, data);
    }
    true
  }

  /// Runs the initial `state -> state` transition captured at `initialize()`,
  /// invoking only the first `handler_count` transition handlers and leaving
  /// `self.current` intact when a later `start_with` overwrote it.
  pub(super) fn run_initial_handlers(
    &mut self,
    context: &mut ActorContext<'_>,
    state: &S,
    saved_data: Option<&D>,
    handler_count: usize,
  ) {
    let Some(data) = saved_data.or_else(|| self.current.as_ref().map(|(_, data)| data)) else {
      return;
    };
    let count = handler_count.min(self.transition_handlers.len());
    for handler in &mut self.transition_handlers[..count] {
      match handler {
        | TransitionHandler::Plain(handler) => {
          handler(context, state, state, data, data);
        },
        | TransitionHandler::WithView(handler) => {
          let view = FsmView::with_timers(
            self.listeners.len(),
            state.clone(),
            self.timer_state.clone(),
            Some(context.fsm_clock_source()),
            context.scheduler_tick_duration(),
          );
          handler(context, &view, state, state);
        },
      }
    }
    self.notify_listeners(context, state, state);
    self.stop_reason = None;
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
