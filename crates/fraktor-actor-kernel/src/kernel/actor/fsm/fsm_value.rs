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

//! A finite state machine that runs as an actor.

use alloc::{boxed::Box, string::String, vec::Vec};
use core::time::Duration;

use portable_atomic::{AtomicU64, Ordering};

#[cfg(feature = "test-support")]
use crate::kernel::actor::actor_system::configuration::check_max_delay;
use crate::kernel::actor::fsm::construction::InitialTransition;
use crate::kernel::actor::fsm::make_transition::{Termination, TerminationHandler};
use crate::kernel::actor::fsm::state::UnhandledChange;
#[cfg(feature = "test-support")]
use crate::kernel::actor::fsm::view::FsmTimerOp;
use crate::kernel::actor::fsm::view::FsmTimerState;
use crate::kernel::actor::fsm::CurrentState;
use crate::kernel::actor::fsm::FsmState;
use crate::kernel::actor::fsm::FsmStopReason;
use crate::kernel::actor::fsm::FsmTimeout;
use crate::kernel::actor::fsm::FsmTimerMark;
use crate::kernel::actor::fsm::FsmView;
use crate::kernel::actor::fsm::StateTimeout;
use crate::kernel::actor::fsm::SubscribeTransitionCallBack;
use crate::kernel::actor::fsm::UnsubscribeTransitionCallBack;
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::fsm::{
  FsmControl, FsmDataSlot, FsmHandle, FsmStateTimerRecord, FsmSyncProbe, FsmTimerKind, SyncSetState, SyncSetStateReply,
};
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::{actor_ref::ActorRef, supervision::ActorError};
use crate::kernel::message::Message;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;

#[cfg(all(test, feature = "test-support"))]
#[path = "fsm_value_test.rs"]
mod tests;

use crate::kernel::actor::fsm::timer_flush::TimerFlushGuard;
use crate::kernel::actor::BeforeInstallToken;

use crate::kernel::actor::fsm::logging::LogRecorder;
#[cfg(feature = "test-support")]
use crate::kernel::actor::fsm::view;
use crate::kernel::actor::fsm::FsmTimerMode;
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::fsm::FsmDataCloner;
#[cfg(feature = "test-support")]
use crate::kernel::sync;
/// The state timeout Pekko treats as "effectively disable": `forMax`
/// of `Long.MaxValue` nanoseconds is `SomeMaxFiniteDuration`, which
/// `makeTransition` arms nothing for, instead of scheduling it.
use alloc::format;
use core::any;
#[cfg(feature = "test-support")]
use core::any::Any;
use core::fmt;
const SOME_MAX_FINITE_DURATION: Duration = Duration::from_nanos(i64::MAX as u64);

/// The counter machine instance identities come from.
static NEXT_INSTANCE: AtomicU64 = AtomicU64::new(1);

/// A state function: answers an event in one state, or returns `None` when it
/// does not handle the event.
type StateFunction<S, D> =
  Box<dyn FnMut(&mut ActorContext<'_>, &FsmView<S>, &Message, &D) -> Option<FsmState<S, D>> + Send>;

/// A transition handler: hears every reported move from one state to another,
/// with the data before and after the move.
type PlainTransitionHandler<S, D> = Box<dyn FnMut(&mut ActorContext<'_>, &S, &S, &D, &D) + Send>;

/// A transition handler that also receives the machine's view, so it can
/// start and cancel named timers while a move is reported.
type ViewTransitionHandler<S> = Box<dyn FnMut(&mut ActorContext<'_>, &FsmView<S>, &S, &S) + Send>;

/// One registered transition handler, kept in the order it was added.
///
/// The plain form hears the move with the data before and after it;
/// the view form also receives the machine's view. The two forms
/// share this one list, so handlers of either form run in the order
/// they were added, as the original's single `onTransition` chain
/// does.
pub(super) enum TransitionHandler<S, D> {
  Plain(PlainTransitionHandler<S, D>),
  WithView(ViewTransitionHandler<S>),
}

/// The internal message the machine receives when a listener it watches
/// stops, through `watch_with`. It is not part of the public protocol:
/// a listener's stop is the machine's own bookkeeping, kept apart from
/// the `Terminated` a user's own watch would receive.
#[derive(Clone, Debug, PartialEq)]
struct ListenerTerminated(ActorRef);

/// An actor whose behaviour is a state name `S`, the data `D` it carries, and a
/// state function per state.
///
/// Mirrors `org.apache.pekko.actor.FSM` as `AbstractFSM` exposes it to Java.
/// A Pekko machine is a subclass whose constructor calls `startWith`, `when`,
/// `onTransition`, and `initialize`; the port builds the same machine as a
/// value inside the [`Props`](crate::kernel::actor::Props) factory, which is the
/// constructor body of the original. State functions and transition handlers
/// are closures that receive the actor's context, which stands for the
/// `getSelf()`, `sender()`, `stash()`, and `unstashAll()` a Pekko subclass reads
/// from itself.
///
/// The port covers starting, handling events, moving between states with
/// `goto`, `stay`, and `using`, transition notices to handlers and to
/// subscribed listeners, `when_unhandled`, and replies recorded with
/// `replying`, and the handler [`on_termination`](Self::on_termination)
/// calls when the machine stops. Named timers and the
/// state timeout are driven by the executor's deadline index: the
/// machine keeps the live timer table, the generations, and the
/// judgement of firing marks in `receive`, and the executor sends a
/// mark when a deadline comes. Under the `test-support` feature a
/// machine a test holds by a handle also mirrors its timers into the
/// handle, and the test's control messages drive the same table.
pub struct Fsm<S, D> {
  pub(super) current: Option<(S, D)>,
  state_functions: Vec<(S, StateFunction<S, D>)>,
  pub(super) state_timeouts: Vec<(S, Option<Duration>)>,
  pub(super) transition_handlers: Vec<TransitionHandler<S, D>>,
  pub(super) termination_handler: Option<TerminationHandler<S, D>>,
  unhandled_function: Option<StateFunction<S, D>>,
  pub(super) listeners: Vec<ActorRef>,
  watched_listeners: Vec<ActorRef>,
  pub(super) initialized: bool,
  pub(super) initial_transition_done: bool,
  pub(super) initial_transition: Option<InitialTransition<S, D>>,
  pub(super) initial_termination: Option<Option<TerminationHandler<S, D>>>,
  pub(super) initial_failure_mark: Option<usize>,
  pub(super) tick_duration: Option<Duration>,
  pub(super) started: bool,
  pub(super) timer_state: Arc<LockCell<FsmTimerState>>,
  pub(super) instance_id: u64,
  pub(super) state_generation: u64,
  pub(super) stop_reason: Option<FsmStopReason>,
  state_display: Option<fn(&S) -> String>,
  pub(super) data_display: Option<fn(&D) -> String>,
  pub(super) logging_fsm: bool,
  pub(super) debug_event: bool,
  pub(super) rolling_log: Option<LogRecorder<S, D>>,
  #[cfg(feature = "test-support")]
  pub(super) handle: Option<FsmHandle<S, D>>,
  #[cfg(feature = "test-support")]
  state_timer: Option<u64>,
}

impl<S, D> Fsm<S, D>
where
  S: Clone + PartialEq + Send + Sync + 'static,
  D: Send + 'static,
{
  /// Creates a machine with no state, no state functions, and no handlers.
  pub fn new() -> Self {
    Self {
      current: None,
      state_functions: Vec::new(),
      state_timeouts: Vec::new(),
      transition_handlers: Vec::new(),
      termination_handler: None,
      unhandled_function: None,
      listeners: Vec::new(),
      watched_listeners: Vec::new(),
      initialized: false,
      initial_transition_done: false,
      initial_transition: None,
      initial_termination: None,
      initial_failure_mark: None,
      started: false,
      tick_duration: None,
      timer_state: Arc::new(LockCell::new(SpinLockFactory.new_lock(), "Fsm::timer_state", FsmTimerState::new())),
      instance_id: NEXT_INSTANCE.fetch_add(1, Ordering::Relaxed),
      state_generation: 0,
      stop_reason: None,
      state_display: None,
      data_display: None,
      logging_fsm: false,
      debug_event: false,
      rolling_log: None,
      #[cfg(feature = "test-support")]
      handle: None,
      #[cfg(feature = "test-support")]
      state_timer: None,
    }
  }

  /// Sets the state and data the machine starts in.
  ///
  /// Mirrors `FSM.startWith(stateName, stateData)`.
  pub fn start_with(&mut self, state: S, data: D) {
    let previous = self.current.replace((state, data));
    if let Some(init) = self.initial_transition.as_mut() {
      if init.data.is_none() {
        init.data = previous.map(|(_, data)| data);
      }
    }
    #[cfg(feature = "test-support")]
    if let (Some(handle), Some((state, data))) = (&self.handle, &self.current) {
      handle.write_snapshot(state, data);
    }
  }

  /// Attaches the handle a test reads this machine through and sends it
  /// control messages with.
  ///
  /// The handle starts over for this instance: its snapshot becomes the
  /// state the machine starts in, so a test reads the starting state from
  /// the moment the machine exists, before any message and whether or
  /// not [`initialize`](Self::initialize) is called, and its timer
  /// records are emptied, as a restarted machine holds no timers. The
  /// factory a test wraps calls this once per (re)creation with the same
  /// handle, so the handle's sequence numbers and generation counter run
  /// on across a restart.
  ///
  /// Only a machine built for a test carries a handle; a machine built
  /// the usual way never pays for one. Reading the snapshot copies the
  /// data, which is why the copy is set up here, the one place that
  /// requires `D: Clone`: Pekko's `stateData` hands out a reference,
  /// which the port's ownership model does not allow for the actor
  /// itself, so the snapshot is the reference's replacement. Readers
  /// copy the shared copy outside the handle's lock, hence `D: Sync`.
  #[cfg(feature = "test-support")]
  pub fn attach_handle(&mut self, handle: FsmHandle<S, D>)
  where
    D: Clone + Sync,
  {
    let cloner: FsmDataCloner<D> = sync::Arc::new(|data: &D| {
      let copy: Box<dyn Any + Send + Sync> = Box::new(data.clone());
      sync::Arc::from(copy)
    });
    handle.install(self.current.as_ref().map(|(state, data)| (state, data)), cloner);
    let state_names: Vec<S> = self.state_functions.iter().map(|(name, _)| name.clone()).collect();
    handle.set_state_names(state_names);
    self.handle = Some(handle);
  }

  /// Adds a state function for `state`.
  ///
  /// Mirrors `FSM.when(stateName)(stateFunction)`. A state that already has a
  /// function tries the earlier one first and falls back to the new one, as
  /// Pekko composes them with `orElse`. A function that answers `None` leaves
  /// the event to the next function, then to
  /// [`when_unhandled`](Self::when_unhandled), and finally to the default,
  /// which keeps the current state.
  ///
  /// The function also receives an [`FsmView`], the read-only face of
  /// the machine, as a Pekko subclass reads `listeners` and `stateName`
  /// from itself.
  pub fn when<F>(&mut self, state: S, function: F)
  where
    F: FnMut(&mut ActorContext<'_>, &FsmView<S>, &Message, &D) -> Option<FsmState<S, D>> + Send + 'static,
  {
    self.state_functions.push((state, Box::new(function)));
  }

  /// Adds a state function for `state`, with the state's own timeout.
  ///
  /// Mirrors `FSM.when(stateName, stateTimeout = ...)(stateFunction)`.
  /// A state that already has a function tries the earlier one first and
  /// falls back to the new one, as Pekko composes them with `orElse`,
  /// and the timeouts compose as `timeout.or(existing)`: a registration
  /// with a timeout replaces the state's timeout, and one without
  /// keeps it.
  ///
  /// Registering a timeout does not check it: a timeout over the
  /// scheduler's limit
  /// ([`FSM_TIMER_MAX_DELAY`](crate::kernel::actor::fsm::FSM_TIMER_MAX_DELAY)
  /// under the default tick) panics when a transition enters the state
  /// and arms it, as Pekko's scheduler rejects it at that point. A
  /// registered timeout of exactly `i64::MAX` nanoseconds also tries to
  /// arm and panics when the state is entered, unlike a `for_max`
  /// timeout of that length, which arms nothing.
  pub fn when_with_state_timeout<F>(&mut self, state: S, timeout: Option<Duration>, function: F)
  where
    F: FnMut(&mut ActorContext<'_>, &FsmView<S>, &Message, &D) -> Option<FsmState<S, D>> + Send + 'static,
  {
    match self.state_timeouts.iter_mut().find(|(name, _)| name == &state) {
      | Some((_, slot)) => {
        if timeout.is_some() {
          *slot = timeout;
        }
      },
      | None => self.state_timeouts.push((state.clone(), timeout)),
    }
    self.state_functions.push((state, Box::new(function)));
  }

  /// Adds a handler that hears every reported transition together with
  /// the machine's view, so it can start and cancel named timers.
  ///
  /// Mirrors the part of `FSM.onTransition` that reads the machine
  /// itself: the handler receives an [`FsmView`] whose timer table is
  /// live, and the operations it makes are reflected into the
  /// executor's deadline index when the handler returns. The view's
  /// state name is the state the machine leaves, as the original runs
  /// its transition handlers before it updates the current state.
  pub fn on_transition_with_view<F>(&mut self, handler: F)
  where
    F: FnMut(&mut ActorContext<'_>, &FsmView<S>, &S, &S) + Send + 'static,
  {
    self.transition_handlers.push(TransitionHandler::WithView(Box::new(handler)));
  }

  /// Registers `Display` as the way state names are printed in the
  /// `"key not found: ..."` failure for an event in an unregistered
  /// state, the `"Next state ... does not exist"` error for an unregistered
  /// transition target, and the warning for an unhandled event.
  ///
  /// Mirrors the `toString` of the original's state names. Without this
  /// registration these messages use the state's type name. The
  /// registration is a separate call, rather than a bound on
  /// [`Fsm`]'s state type, so machines whose states are not `Display`
  /// keep building as they did.
  pub fn with_state_display(&mut self)
  where
    S: fmt::Display,
  {
    self.state_display = Some(|state: &S| format!("{state}"));
  }

  /// Adds the fallback state function, called when every state function
  /// of the current state answered `None`.
  ///
  /// Mirrors `FSM.whenUnhandled`. Without one, an unhandled event in a
  /// registered state keeps the current state and data, which is what
  /// Pekko's default `whenUnhandled` does after it logs a warning.
  ///
  /// This function is reached only for a registered state. When the
  /// current state was never registered with a state function, Pekko
  /// never consults `whenUnhandled`: the event fails with
  /// `"key not found: ..."`, which goes to the supervisor. The port
  /// does the same and calls neither this function nor the warning.
  pub fn when_unhandled<F>(&mut self, function: F)
  where
    F: FnMut(&mut ActorContext<'_>, &FsmView<S>, &Message, &D) -> Option<FsmState<S, D>> + Send + 'static,
  {
    self.unhandled_function = Some(Box::new(function));
  }

  /// Adds a handler that hears every reported transition.
  ///
  /// Mirrors `FSM.onTransition(transitionHandler)`. Handlers run in the order
  /// they were added, with the state the machine leaves and the state it
  /// enters. This handler does not receive the data; use
  /// [`on_transition_with_data`](Self::on_transition_with_data) for that.
  /// Both forms share one list, so handlers of the two forms run in the
  /// order they were added.
  pub fn on_transition<F>(&mut self, handler: F)
  where
    F: FnMut(&mut ActorContext<'_>, &S, &S) + Send + 'static,
  {
    let mut handler = handler;
    self.transition_handlers.push(TransitionHandler::Plain(Box::new(move |context, from, to, _previous, _next| {
      handler(context, from, to);
    })));
  }

  /// Adds a handler that hears every reported transition together with
  /// the data before and after the move.
  ///
  /// Mirrors reading `stateData` and `nextStateData` inside
  /// `onTransition`. The next data exists only for the duration of the
  /// handler call: the machine keeps no other reference to it once the
  /// transition is done, which is the shape case 8 of
  /// `FSMTransitionSpec` checks.
  pub fn on_transition_with_data<F>(&mut self, handler: F)
  where
    F: FnMut(&mut ActorContext<'_>, &S, &S, &D, &D) + Send + 'static,
  {
    self.transition_handlers.push(TransitionHandler::Plain(Box::new(handler)));
  }

  /// Returns whether a named timer runs under `name`.
  ///
  /// Mirrors `FSM.isTimerActive`, which a Pekko subclass reads from any
  /// of its methods, `preRestart` and `postStop` included. It reads the
  /// same live table as [`FsmView::is_timer_active`], so it answers
  /// `false` once `terminate` has ended the timers, once a single timer's
  /// message has been received, and after the timer is cancelled.
  pub fn is_timer_active(&self, name: &str) -> bool {
    self.timer_state.with(|state| state.timers.iter().any(|(used, _)| used == name))
  }

  pub(super) fn has_state(&self, state: &S) -> bool {
    self.state_functions.iter().any(|(name, _)| name == state)
  }

  fn view(&self, context: &ActorContext<'_>) -> Option<FsmView<S>> {
    let (state, _) = self.current.as_ref()?;
    Some(FsmView::with_timers(
      self.listeners.len(),
      state.clone(),
      self.timer_state.clone(),
      Some(context.fsm_clock_source()),
      context.scheduler_tick_duration(),
    ))
  }

  /// Formats a state for missing-state errors and unhandled-event warnings.
  pub(super) fn state_text(&self, state: &S) -> String {
    match self.state_display {
      | Some(display) => display(state),
      | None => any::type_name::<S>().into(),
    }
  }

  /// Builds the reason a move into a state with no state function
  /// records, as Pekko's `makeTransition` records
  /// `Failure("Next state %s does not exist")` through `terminate`.
  pub(super) fn missing_state_reason(&self, state: &S) -> FsmStopReason {
    FsmStopReason::failure(format!("Next state {} does not exist", self.state_text(state)))
  }

  /// Applies one answered state: flushes the timer operations, runs
  /// the move, and arms the state timer the move selects. Returns the
  /// `whenUnhandled` change the state carries; the caller applies it
  /// with [`apply_unhandled_change`](Self::apply_unhandled_change), so
  /// a caller that offers the event once more can hold the change
  /// back until the second offer has run, as a change takes effect
  /// from the next event.
  ///
  /// The timer selection is Pekko's `makeTransition` rule: a
  /// `for_max` finite duration arms for that long, `for_max` infinite
  /// arms nothing, and without an override the timeout the entered
  /// state was registered with arms, if it has one.
  ///
  /// A state that carries a stop reason takes Pekko's `applyState` path
  /// instead: the flush that follows the handler runs once, the replies
  /// are sent to the event's sender in the order they were recorded, and
  /// `terminate` records the reason and ends the timers. `makeTransition`
  /// does not run, so no transition handler, listener, state timer, or
  /// over-limit check is reached, and the actor is then asked to stop.
  fn apply_next(
    &mut self,
    context: &mut ActorContext<'_>,
    next: FsmState<S, D>,
    sender: ActorRef,
  ) -> Option<UnhandledChange<S, D>> {
    let (target, data, replies, timeout, stop_reason, unhandled) = next.into_parts();
    self.flush_timer_ops(context);
    if let Some(reason) = stop_reason {
      let self_ref = context.self_ref();
      for reply in replies {
        sender.send_message(reply, self_ref.clone());
      }
      self.terminate(context, target, data, Termination::Stop(reason));
      let self_ref = context.self_ref();
      context.stop(&self_ref);
      return unhandled;
    }
    let moved = self.make_transition(context, target.clone(), data, replies, sender);
    self.flush_timer_ops(context);
    if !moved {
      // A move into a state that does not exist runs the original's
      // `terminate(stay().withStopReason(Failure(...)))` on that path.
      let reason = match target.as_ref() {
        | Some(target) => self.missing_state_reason(target),
        | None => FsmStopReason::Normal,
      };
      self.terminate(context, None, None, Termination::FailedTransition(reason));
      return unhandled;
    }
    let selected = match timeout {
      | Some(FsmTimeout::Infinite) => None,
      | Some(FsmTimeout::After(duration)) if duration == SOME_MAX_FINITE_DURATION => None,
      | Some(FsmTimeout::After(duration)) => Some(duration),
      | None => self.current.as_ref().and_then(|(state, _)| {
        self.state_timeouts.iter().find(|(name, _)| name == state).and_then(|(_, timeout)| *timeout)
      }),
    };
    if let Some(duration) = selected {
      self.arm_state_timer_with_context(context, duration);
    }
    unhandled
  }

  /// Applies a `whenUnhandled` change an answered state carried.
  fn apply_unhandled_change(&mut self, change: Option<UnhandledChange<S, D>>) {
    if let Some(change) = change {
      match change {
        | UnhandledChange::Set(function) => self.unhandled_function = Some(function),
        | UnhandledChange::Clear => self.unhandled_function = None,
      }
    }
  }

  /// Returns whether `event` is a text message whose text names
  /// `state`: the original's `case Event(x: State, _) => goto(x)`
  /// shape, where the event is the state it enters, carried as text
  /// by the port.
  fn event_names_state(&self, event: &Message, state: &S) -> bool {
    let text = match event.downcast_ref::<&'static str>() {
      | Some(text) => String::from(*text),
      | None => match event.downcast_ref::<String>() {
        | Some(text) => text.clone(),
        | None => return false,
      },
    };
    text == self.state_text(state)
  }

  /// Runs one event through the state functions and the move it
  /// answers, and returns whether a function handled it.
  ///
  /// When the move enters a different state and the event names the
  /// state it enters, the event is offered once more to the entered
  /// state's functions in the same turn: the original arms a state's
  /// timers from the handler of the event that names the state (and,
  /// for one case, from the transition into it), and the port's state
  /// functions are written the same way. The second answer's move,
  /// data, replies, and timeout are not applied; only its timer
  /// operations and its `whenUnhandled` change are, because the first
  /// answer already decided the move.
  pub(super) fn offer_event(&mut self, context: &mut ActorContext<'_>, event: &Message, reoffer: bool) -> bool {
    // The guard flushes the timer operations the handlers queued if one
    // of them panics, before the executor reads the failure: a cancel
    // takes effect and a start is scheduled at its call time, as
    // Pekko's `startTimer` and `cancelTimer` reach the scheduler at
    // once. The normal path flushes itself, so the guard is disarmed.
    let mut guard = TimerFlushGuard { fsm: &mut *self, context: &mut *context, active: true };
    let Some(handling_state) = guard.fsm.current.as_ref().map(|(state, _)| state.clone()) else {
      guard.active = false;
      return false;
    };
    let sender = guard.context.sender();
    let Some(next) = guard.fsm.apply_event(guard.context, event) else {
      guard.fsm.apply_unhandled(guard.context, event);
      guard.active = false;
      return false;
    };
    let target = next.target_ref().cloned();
    let mut final_change = guard.fsm.apply_next(guard.context, next, sender);
    if reoffer {
      if let Some(entered) = target {
        let now_in_entered = entered != handling_state
          && guard.fsm.event_names_state(event, &entered)
          && guard.fsm.current.as_ref().is_some_and(|(state, _)| state == &entered);
        if now_in_entered {
          // The first answer's `whenUnhandled` change is still held
          // back here: a change takes effect from the next event, so
          // the second offer of this event reads the fallback that
          // stood when the event arrived. The timer operations the
          // second offer makes are flushed whether it answers or
          // not, and a change the second answer carries replaces the
          // first answer's as the one that takes effect.
          if let Some(second) = guard.fsm.apply_event(guard.context, event) {
            let (_, _, _, _, _, unhandled) = second.into_parts();
            if unhandled.is_some() {
              final_change = unhandled;
            }
          }
          guard.fsm.flush_timer_ops(guard.context);
        }
      }
    }
    guard.fsm.apply_unhandled_change(final_change);
    guard.active = false;
    true
  }

  /// Runs the default for an event no function handled: the warning,
  /// then a `stay` through the transition path, which re-arms the
  /// current state's own timeout.
  fn apply_unhandled(&mut self, context: &mut ActorContext<'_>, event: &Message) {
    let Some((state, _)) = self.current.as_ref() else {
      return;
    };
    let state = state.clone();
    let text = format!("unhandled event {} in state {}", event.display_text(), self.state_text(&state));
    context.publish_warning(&text);
    let sender = context.sender();
    let change = self.apply_next(context, FsmState::stay(), sender);
    self.apply_unhandled_change(change);
  }

  fn apply_event(&mut self, context: &mut ActorContext<'_>, event: &Message) -> Option<FsmState<S, D>> {
    let view = self.view(context)?;
    let (state, data) = self.current.as_ref()?;
    let state = state.clone();
    assert!(self.has_state(&state), "key not found: {}", self.state_text(&state));
    let mut result = None;
    for (_, function) in self.state_functions.iter_mut().filter(|(name, _)| name == &state) {
      if let Some(next) = function(context, &view, event, data) {
        result = Some(next);
        break;
      }
    }
    if result.is_none() {
      if let Some(function) = self.unhandled_function.as_mut() {
        let (_, data) = self.current.as_ref()?;
        result = function(context, &view, event, data);
      }
    }
    result
  }

  fn add_listener(&mut self, context: &mut ActorContext<'_>, listener: ActorRef) {
    // Pekko answers every subscribe with the current state, even a
    // repeated one; the set itself holds the listener once.
    if !self.listeners.contains(&listener) {
      self.listeners.push(listener.clone());
    }
    if !context.is_watching(&listener) {
      context.watch_with(&listener, ListenerTerminated(listener.clone()));
      self.watched_listeners.push(listener.clone());
    }
    // When the user already watches the listener, Pekko's `addListener`
    // logs a warning and does not take the watch over: the machine
    // neither unwatches it nor removes it from `watched_listeners` here,
    // so the user's `Terminated` is never intercepted. The warning is
    // the executor's unhandled-style log line in Pekko; the port has no
    // per-actor logger, so the branch is only the absence of action.
    let self_ref = context.self_ref();
    let state = self.current.as_ref().map(|(state, _)| state.clone());
    if let Some(state) = state {
      context.tell(&listener, CurrentState { fsm: self_ref, state });
    }
  }

  fn remove_listener(&mut self, context: &mut ActorContext<'_>, listener: &ActorRef) {
    self.listeners.retain(|existing| existing != listener);
    if self.watched_listeners.contains(listener) {
      self.watched_listeners.retain(|existing| existing != listener);
      context.unwatch(listener);
    }
  }

  /// Cancels the state timer and advances the machine's generation, as
  /// Pekko's `receive` does for every message it takes: a state timer
  /// armed before this message can no longer fire, because its mark
  /// carries the older generation. The reads as active flag goes with
  /// it. A machine without a handle holds no state timer, so there is
  /// nothing to cancel.
  #[cfg(feature = "test-support")]
  pub(super) fn cancel_state_timer(&mut self) {
    if let Some(handle) = &self.handle {
      handle.next_generation();
      self.state_timer = None;
      handle.set_state_timer(None, false);
    }
  }

  /// Arms the state timer with the machine's current generation, so the
  /// next received ordinary message, which advances the generation,
  /// cancels it.
  #[cfg(feature = "test-support")]
  pub(super) fn arm_state_timer(&mut self, timeout: Duration) {
    if let Some(handle) = &self.handle {
      let generation = handle.generation();
      self.state_timer = Some(generation);
      handle.set_state_timer(Some(FsmStateTimerRecord::new(generation, timeout)), true);
    }
  }

  #[cfg(feature = "test-support")]
  fn note_processed(&self, sequence: u64) {
    if let Some(handle) = &self.handle {
      handle.note_processed(sequence);
    }
  }

  /// Runs one event through the state functions and the move it answers,
  /// as the ordinary path of `receive` does.
  #[cfg(feature = "test-support")]
  fn process_event(&mut self, context: &mut ActorContext<'_>, event: &Message) {
    // A timer receipt's event runs through the same guarded path as an
    // ordinary one, so a handler's panic still reflects the timer
    // operations it made before it failed.
    let mut guard = TimerFlushGuard { fsm: &mut *self, context: &mut *context, active: true };
    let sender = guard.context.sender();
    match guard.fsm.apply_event(guard.context, event) {
      | Some(next) => {
        let change = guard.fsm.apply_next(guard.context, next, sender);
        guard.fsm.apply_unhandled_change(change);
      },
      | None => guard.fsm.apply_unhandled(guard.context, event),
    }
    guard.active = false;
  }

  /// Carries out one control message from the test that drives this
  /// machine, in mailbox order, as the design of the `TestFSMRef` port
  /// records. Timer operations and the sentinel leave the state timer
  /// alone: in Pekko they are calls on the actor's proxies, not messages
  /// through `receive`, so they neither cancel the state timer nor
  /// advance the generation.
  #[cfg(feature = "test-support")]
  fn handle_control(&mut self, context: &mut ActorContext<'_>, control: &FsmControl<S, D>) {
    let tick_duration = context.scheduler_tick_duration();
    match control {
      | FsmControl::SetState { sequence, state, data, timeout } => {
        // Setting the state is a move from inside the machine, so the
        // state timer of the state that is left is cancelled first, as
        // the promise `setState` documents; Pekko's own call path keeps
        // the old timer armed, which the port does not copy.
        self.cancel_state_timer_with_context(context);
        let target = state.clone().or_else(|| self.current.as_ref().map(|(name, _)| name.clone()));
        let data = data.as_ref().and_then(FsmDataSlot::take);
        let missing_reason = target.as_ref().map(|target| self.missing_state_reason(target));
        let mut applied = false;
        let mut had_target = false;
        if let Some(target) = target {
          had_target = true;
          let sender = context.sender();
          let mut guard = TimerFlushGuard { fsm: &mut *self, context: &mut *context, active: true };
          applied = guard.fsm.make_transition(guard.context, Some(target), data, Vec::new(), sender);
          guard.active = false;
          let flush_result = guard.fsm.flush_timer_ops_result(guard.context);
          drop(guard);
          match flush_result {
            | Ok(()) => {},
            | Err(message) => panic!("{message}"),
          }
        }
        if applied {
          // A timeout over the limit, and `Long.MaxValue` nanoseconds,
          // arm nothing on the actor's side: Pekko's `setState` throws
          // in the calling test after the transition, and
          // `SomeMaxFiniteDuration` arms nothing at all.
          if let Some(timeout) = timeout {
            if *timeout != SOME_MAX_FINITE_DURATION && check_max_delay(tick_duration, *timeout).is_ok() {
              self.arm_state_timer_with_context(context, *timeout);
            }
          }
        } else if had_target {
          // A move into a state with no state function runs
          // `terminate`, as a move from inside the machine does.
          let reason = missing_reason.unwrap_or(FsmStopReason::Normal);
          self.terminate(context, None, None, Termination::FailedTransition(reason));
        }
        self.note_processed(*sequence);
      },
      | FsmControl::StartTimer { sequence, name, kind, message, delay } => {
        // A timer a test starts stands in the same live table and the
        // same executor index as a timer a handler starts through a
        // view, so the executor is the one place that fires it, and a
        // cancel from either side reaches it.
        //
        // A delay over the limit starts nothing on the actor's side:
        // Pekko's `TestFSMRef` throws in the calling test, after the
        // old timer of the same name has been cancelled in the
        // executor, while its entry stays in the live table.
        //
        // A repeating timer of zero period is rejected the same way:
        // Pekko's scheduler throws `checkPeriod` after `startTimer`
        // cancelled the old timer, and the entry stays.
        let mode = match kind {
          | FsmTimerKind::Single => FsmTimerMode::Single,
          | FsmTimerKind::FixedDelay => FsmTimerMode::FixedDelay,
          | FsmTimerKind::FixedRate => FsmTimerMode::FixedRate,
        };
        // `TestFSMRef` goes through `startTimer`, which logs first.
        view::note_setting(&self.timer_state, name, message, *delay, mode);
        let invalid_period = matches!(kind, FsmTimerKind::FixedDelay | FsmTimerKind::FixedRate) && delay.is_zero();
        if invalid_period || check_max_delay(tick_duration, *delay).is_err() {
          {
            self.timer_state.with(|state| {
              state.named_timer_gen += 1;
              if state.timers.iter().any(|(used, _)| used == name) {
                state.pending_ops.push(FsmTimerOp::CancelExecutorOnly { name: name.clone() });
              }
            });
          }
          self.flush_timer_ops(context);
          self.note_processed(*sequence);
          return;
        }
        {
          self.timer_state.with(|state| state.start(name, message.clone(), *delay, mode, None));
        }
        self.flush_timer_ops(context);
        self.note_processed(*sequence);
      },
      | FsmControl::CancelTimer { sequence, name } => {
        // The cancel goes through the same table and the same queued
        // operation as a handler's cancel, so flushing it removes the
        // executor's deadline and the handle's record together.
        {
          self.timer_state.with(|state| state.cancel(name));
        }
        self.flush_timer_ops(context);
        self.note_processed(*sequence);
      },
      | FsmControl::Sentinel { sequence } => {
        self.note_processed(*sequence);
      },
      | FsmControl::TimerMark { name, generation } => {
        // The mark is judged against the one live table, as the
        // executor's mark is.
        let accepted = self.timer_state.with(|state| state.live(name, *generation));
        if let Some((mode, message)) = accepted {
          if mode == FsmTimerMode::Single {
            self.timer_state.with(|state| state.timers.retain(|(used, _)| used != name));
            if let Some(handle) = &self.handle {
              handle.remove_timer_record(name);
            }
          }
          // A timer receipt is an ordinary receipt for the state timer:
          // it cancels it and advances the generation, as Pekko's does.
          self.cancel_state_timer_with_context(context);
          let before = self.before_processing(context, &message, |_| format!("timer {name}"));
          self.process_event(context, &message);
          self.after_processing(context, before);
        }
      },
    }
  }

  /// Carries out one synchronous `set_state` request. The state timer
  /// that already stands is kept: no cancel runs before the move and
  /// no generation advances, and a finite timeout is armed as one
  /// more reservation beside it. An explicit timeout is used as
  /// given: exactly `i64::MAX` nanoseconds arms nothing and selects
  /// no default. When the timeout is omitted, the timeout the state
  /// the move actually entered was registered with is selected, if
  /// it has one; a state with no registered timeout arms nothing.
  /// The result goes only into this request's own reply slot, and
  /// only once the move and the timer flush have succeeded; a
  /// selected timeout over the limit arms nothing and is reported
  /// in that reply instead, and a move into a state with no state
  /// function terminates the machine and still counts as processed,
  /// with no over-limit report and no default lookup.
  ///
  /// A request that names a stop reason takes Pekko's `applyState` path
  /// instead: `terminate` records the reason and ends the timers, the
  /// actor is asked to stop, and the caller is told the stop was carried
  /// out through [`SyncSetStateReply::Stopped`]. `makeTransition`, the
  /// state timer, and the over-limit check are not reached, so the call
  /// itself returns normally and the stop surfaces only to later calls.
  #[cfg(feature = "test-support")]
  fn handle_sync_set_state(&mut self, context: &mut ActorContext<'_>, request: &SyncSetState<S, D>) {
    let tick_duration = context.scheduler_tick_duration();
    let target = request.state.clone().or_else(|| self.current.as_ref().map(|(name, _)| name.clone()));
    let Some(target) = target else {
      return;
    };
    let data = request.data.as_ref().and_then(|slot| slot.with(Option::take));
    if let Some(reason) = request.stop_reason.clone() {
      self.terminate(context, Some(target), data, Termination::Stop(reason));
      let self_ref = context.self_ref();
      context.stop(&self_ref);
      request.answer(SyncSetStateReply::Stopped);
      return;
    }
    let missing_reason = self.missing_state_reason(&target);
    let sender = context.sender();
    let mut guard = TimerFlushGuard { fsm: &mut *self, context: &mut *context, active: true };
    let applied = guard.fsm.make_transition(guard.context, Some(target), data, Vec::new(), sender);
    guard.active = false;
    let flush_result = guard.fsm.flush_timer_ops_result(guard.context);
    drop(guard);
    match flush_result {
      | Ok(()) => {},
      | Err(message) => panic!("{message}"),
    }
    if applied {
      let selected = match request.timeout {
        | Some(timeout) => Some(timeout),
        | None => self.current.as_ref().and_then(|(state, _)| {
          self.state_timeouts.iter().find(|(name, _)| name == state).and_then(|(_, timeout)| *timeout)
        }),
      };
      if request.timeout.is_none() {
        if let Some(timeout) = selected.filter(|timeout| check_max_delay(tick_duration, *timeout).is_ok()) {
          if let Err(message) = self.arm_state_timer_additional_reporting(context, timeout) {
            request.answer(SyncSetStateReply::Failed(message));
            return;
          }
        }
      }
      let over = match (request.timeout, selected) {
        | (Some(timeout), _) if timeout == SOME_MAX_FINITE_DURATION => None,
        | (_, Some(timeout)) if check_max_delay(tick_duration, timeout).is_err() => Some(timeout),
        | (Some(timeout), Some(_)) => {
          self.arm_state_timer_additional_with_context(context, timeout);
          None
        },
        | (_, Some(_)) => None,
        | _ => None,
      };
      request.answer(SyncSetStateReply::Processed(over));
    } else {
      self.terminate(context, None, None, Termination::FailedTransition(missing_reason));
      request.answer(SyncSetStateReply::Processed(None));
    }
  }
}

impl<S, D> Default for Fsm<S, D>
where
  S: Clone + PartialEq + Send + Sync + 'static,
  D: Send + 'static,
{
  fn default() -> Self {
    Self::new()
  }
}

impl<S, D> Fsm<S, D>
where
  S: Clone + PartialEq + Send + Sync + 'static,
  D: Send + 'static,
{
  /// Runs the initial transition once, on whichever entry reaches it
  /// first: `initialize_before_install`, which a restart calls before
  /// the machine is installed in the cell, or `pre_start`, which an
  /// ordinary start and a wrapper's own `pre_start` call. A machine a
  /// restart installs therefore does not run the transition a second
  /// time when its `post_restart` reaches `pre_start`, and a machine
  /// whose candidate initialization panics is dropped with the timers
  /// it reserved still standing, as a constructor failure in Pekko
  /// leaves them to fire at the stopped actor.
  pub(super) fn run_initial_transition(&mut self, context: &mut ActorContext<'_>) {
    if self.initial_transition_done {
      return;
    }
    self.initial_transition_done = true;
    if !self.start_constructed(context) && self.initialized {
      let Some(init) = self.initial_transition.take() else {
        return;
      };
      // The guard flushes the timer operations the transition queued
      // if a handler panics, so a candidate that fails here keeps the
      // timers it reserved, as a constructor failure in Pekko leaves
      // them standing to fire at the stopped actor.
      let mut guard = TimerFlushGuard { fsm: &mut *self, context: &mut *context, active: true };
      guard.fsm.run_initial_handlers(guard.context, &init.state, init.data.as_ref(), init.handler_count);
      guard.active = false;
      let flush_result = guard.fsm.flush_timer_ops_result(guard.context);
      drop(guard);
      match flush_result {
        | Ok(()) => {},
        | Err(message) => panic!("{message}"),
      }
      if let Some(duration) = init.timeout {
        self.arm_state_timer_with_context(context, duration);
      }
    }
  }
}

impl<S, D> Actor for Fsm<S, D>
where
  S: Clone + PartialEq + Send + Sync + 'static,
  D: Send + 'static,
{
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.resolve_debug_event(context);
    self.run_initial_transition(context);
    #[cfg(feature = "test-support")]
    if let Some(handle) = &self.handle {
      handle.mark_started();
    }
    Ok(())
  }

  #[allow(private_interfaces)]
  fn initialize_before_install(
    &mut self,
    context: &mut ActorContext<'_>,
    _token: BeforeInstallToken,
  ) -> Result<(), ActorError> {
    self.resolve_debug_event(context);
    self.run_initial_transition(context);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    // What the machine's own methods left outside a handler (an
    // `initialize` after the start, a timer started or cancelled) takes
    // effect before this message, whatever it is.
    self.run_deferred(context);
    if let Some(subscribe) = message.downcast_ref::<SubscribeTransitionCallBack>() {
      let listener = subscribe.0.clone();
      self.add_listener(context, listener);
      return Ok(());
    }
    if let Some(unsubscribe) = message.downcast_ref::<UnsubscribeTransitionCallBack>() {
      let listener = unsubscribe.0.clone();
      self.remove_listener(context, &listener);
      return Ok(());
    }
    if let Some(terminated) = message.downcast_ref::<ListenerTerminated>() {
      let listener = terminated.0.clone();
      self.listeners.retain(|existing| existing != &listener);
      self.watched_listeners.retain(|existing| existing != &listener);
      return Ok(());
    }
    if let Some(mark) = message.downcast_ref::<FsmTimerMark>() {
      match mark.clone() {
        | FsmTimerMark::Named { instance_id, name, generation } => {
          if instance_id != self.instance_id {
            return Ok(());
          }
          let accepted = self.timer_state.with(|state| state.live(&name, generation));
          let Some((mode, timer_message)) = accepted else {
            return Ok(());
          };
          if mode == FsmTimerMode::Single {
            self.timer_state.with(|state| state.timers.retain(|(used, _)| used != &name));
            #[cfg(feature = "test-support")]
            if let Some(handle) = &self.handle {
              handle.remove_timer_record(&name);
            }
          }
          // A timer receipt is an ordinary receipt for the state
          // timer: it cancels it and advances the generation.
          self.cancel_state_timer_with_context(context);
          self.offer_logged(context, &timer_message, false, |_| format!("timer {name}"));
        },
        | FsmTimerMark::StateTimeout { generation, .. } => {
          if self.state_generation != generation {
            return Ok(());
          }
          // The receipt itself neither cancels the state timer nor
          // advances the generation, as in Pekko: the timer still
          // reads as active until the next ordinary message.
          let event = Message::with_display(StateTimeout);
          self.offer_logged(context, &event, true, |_| String::from("state timeout"));
        },
      }
      return Ok(());
    }
    #[cfg(feature = "test-support")]
    if let Some(probe) = message.downcast_ref::<FsmSyncProbe>() {
      probe.acknowledge();
      return Ok(());
    }
    #[cfg(feature = "test-support")]
    if let Some(control) = message.downcast_ref::<FsmControl<S, D>>() {
      self.handle_control(context, control);
      return Ok(());
    }
    #[cfg(feature = "test-support")]
    if let Some(request) = message.downcast_ref::<SyncSetState<S, D>>() {
      self.handle_sync_set_state(context, request);
      return Ok(());
    }
    // Every ordinary message cancels the state timer, handled or not,
    // as Pekko's `receive` does before it runs the state function. The
    // subscribe, unsubscribe, and listener-terminated receipts above
    // are the exceptions Pekko names, and they return before this point.
    self.cancel_state_timer_with_context(context);
    self.offer_logged(context, &message, true, |context| format!("{}", context.sender()));
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    // The timer operations a handler queued before it panicked reach
    // the executor before `terminate` runs, as Pekko's `startTimer`
    // and `cancelTimer` reach the scheduler at once: a cancel queued
    // before a panic takes effect, and a start queued before a panic
    // is scheduled and then follows the stop reason. `terminate`
    // itself runs only while no stop reason is recorded, so a timer
    // left behind by a machine that recorded one fires once at the
    // stopped actor. The plain `post_stop` cleanup runs as well, so a
    // stop through either hook leaves the same state behind.
    self.run_deferred(context);
    self.flush_timer_ops(context);
    self.terminate(context, None, None, Termination::Stop(FsmStopReason::Shutdown));
    self.post_stop()
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    // The live table and the timer records are `terminate`'s work,
    // which `post_stop_with_context` has already run: a machine whose
    // stop reason is recorded keeps them, as the original does. Only
    // the snapshot is emptied here, so a restarted machine starts
    // from the fresh snapshot its new instance writes when it
    // attaches.
    #[cfg(feature = "test-support")]
    if let Some(handle) = &self.handle {
      handle.clear_snapshot();
    }
    Ok(())
  }
}
