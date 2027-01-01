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

//! The classic finite state machine actor, the state and stop values it
//! moves through, and the notices it sends to transition listeners.
//!
//! Mirrors the types of `org.apache.pekko.actor.FSM` (`FSM.scala`).

use alloc::{boxed::Box, string::String, vec::Vec};
use core::cell::RefCell;
use core::mem;
use core::time::Duration;

#[cfg(feature = "test-support")]
use crate::kernel::actor::actor_system::configuration::check_max_delay;
use crate::kernel::actor::error::UnregisteredStateError;
use crate::kernel::actor::error::WatchMessageMismatchError;
use crate::kernel::actor::fsm::fsm_state::UnhandledChange;
use crate::kernel::actor::fsm::make_transition::{StateEntry, TerminationHandler};
use crate::kernel::actor::fsm::named_timers::NamedTimers;
use crate::kernel::actor::fsm::state_timer::StateTimer;
use crate::kernel::actor::logging::LogLevel;
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::fsm::{
  FsmControl, FsmDataSlot, FsmHandle, FsmSyncProbe, FsmTimerKind, SyncSetState, SyncSetStateReply,
};
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::{actor_ref::ActorRef, supervision::ActorError};
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::message::Message;
use crate::kernel::UserValue;

use crate::kernel::actor::fsm::logging::LogRecorder;
#[cfg(feature = "test-support")]
use crate::kernel::actor::fsm::state_timer::SOME_MAX_FINITE_DURATION;
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::fsm::FsmDataCloner;
#[cfg(feature = "test-support")]
use crate::kernel::sync;
use alloc::format;
use core::any;
#[cfg(feature = "test-support")]
use core::any::Any;
use core::fmt;

mod construction;
#[cfg(all(test, feature = "test-support"))]
mod construction_mbt_test;
mod current_state;
mod fsm_state;
mod fsm_stop_reason;
mod fsm_timeout;
mod fsm_transform_helper;
mod fsm_view;
pub mod logging;
#[cfg(all(test, feature = "test-support"))]
mod logging_mbt_test;
mod make_transition;
mod named_timers;
#[cfg(all(test, feature = "test-support"))]
mod named_timers_mbt_test;
mod state_timeout;
mod state_timer;
#[cfg(all(test, feature = "test-support"))]
mod state_timer_mbt_test;
mod subscribe_transition_call_back;
#[cfg(all(test, feature = "test-support"))]
mod termination_mbt_test;
mod timer_mark;
mod timer_port;
#[cfg(all(test, feature = "test-support"))]
mod transform_mbt_test;
mod transition;
#[cfg(all(test, feature = "test-support"))]
mod transition_mbt_test;
mod unsubscribe_transition_call_back;

pub use current_state::CurrentState;
pub use fsm_state::FsmState;
pub use fsm_stop_reason::FsmStopReason;
pub use fsm_timeout::FsmTimeout;
pub use fsm_transform_helper::FsmTransformHelper;
pub use fsm_view::{FsmView, FSM_TIMER_MAX_DELAY};
pub use state_timeout::StateTimeout;
pub use subscribe_transition_call_back::SubscribeTransitionCallBack;
pub(crate) use timer_mark::{FsmTimerMark, FsmTimerMode};
pub(crate) use timer_port::TimerPort;
pub use transition::Transition;
pub use unsubscribe_transition_call_back::UnsubscribeTransitionCallBack;

#[cfg(all(test, feature = "test-support"))]
#[path = "fsm_test.rs"]
mod tests;

/// A state function: answers an event in one state, returns `None` when it does
/// not handle the event, or fails the actor with an error.
type StateFunction<S, D> =
  Box<dyn FnMut(&mut ActorContext<'_>, &FsmView<S>, &Message, &D) -> Result<Option<FsmState<S, D>>, ActorError> + Send>;

/// A state function with the state it is for. They go together, so the state
/// keeps the panic of its drop inside.
type NamedStateFunction<S, D> = (UserValue<S>, StateFunction<S, D>);

/// A transition handler: hears every reported move from one state to another,
/// with the data before and after the move.
type PlainTransitionHandler<S, D> = Box<dyn FnMut(&mut ActorContext<'_>, &S, &S, &D, &D) + Send>;

/// A transition handler that also receives the machine's view, so it can
/// start and cancel named timers while a move is reported.
type ViewTransitionHandler<S> =
  Box<dyn FnMut(&mut ActorContext<'_>, &FsmView<S>, &S, &S) -> Result<(), ActorError> + Send>;

/// One registered transition handler, kept in the order it was added.
///
/// The plain form hears the move with the data before and after it;
/// the view form also receives the machine's view. The two forms
/// share this one list, so handlers of either form run in the order
/// they were added, as the original's single `onTransition` chain
/// does.
enum TransitionHandler<S, D> {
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
/// value inside the recipe of
/// [`Props::with_context`](crate::kernel::actor::Props::with_context), which is
/// the constructor body of the original and has the actor's context, as the
/// original's constructor does. State functions and transition handlers
/// are closures that receive the actor's context, which stands for the
/// `getSelf()`, `sender()`, `stash()`, and `unstashAll()` a Pekko subclass reads
/// from itself.
///
/// The port covers starting, handling events, moving between states with
/// `goto`, `stay`, and `using`, transition notices to handlers and to
/// subscribed listeners, `when_unhandled`, and replies recorded with
/// `replying`, and the handler [`on_termination`](Self::on_termination)
/// calls when the machine stops. The machine holds its named timers and
/// its state timer itself: each one is a reservation on the system's
/// scheduler, which sends the machine a message when the time has come.
/// The machine judges the message in `receive` by the generation it
/// carries. Under the `test-support` feature a machine a test holds by a
/// handle also notes in the handle which timers run, and the test's
/// control messages start and cancel the same timers.
pub struct Fsm<S, D> {
  current: Option<(S, D)>,
  state_functions: DropOneByOne<Vec<NamedStateFunction<S, D>>>,
  state_timeouts: DropOneByOne<Vec<(S, Option<Duration>)>>,
  transition_handlers: DropOneByOne<Vec<TransitionHandler<S, D>>>,
  termination_handler: Option<TerminationHandler<S, D>>,
  unhandled_function: Option<StateFunction<S, D>>,
  listeners: Vec<ActorRef>,
  watched_listeners: Vec<ActorRef>,
  entry: StateEntry,
  /// The named timers. The handlers start and cancel them through a shared
  /// [`FsmView`], one call at a time.
  timers: RefCell<NamedTimers>,
  state_timer: StateTimer,
  stop_reason: Option<FsmStopReason>,
  state_display: Option<fn(&S) -> String>,
  data_display: Option<fn(&D) -> String>,
  debug_event: bool,
  rolling_log: Option<LogRecorder<S, D>>,
  #[cfg(feature = "test-support")]
  handle: Option<FsmHandle<S, D>>,
}

impl<S, D> Fsm<S, D>
where
  S: Clone + PartialEq + Send + Sync + 'static,
  D: Send + 'static,
{
  /// Creates a machine with no state, no state functions, and no handlers, for
  /// the actor of `context`.
  pub fn new(context: &ActorContext<'_>) -> Self {
    Self {
      current: None,
      state_functions: DropOneByOne::default(),
      state_timeouts: DropOneByOne::default(),
      transition_handlers: DropOneByOne::default(),
      termination_handler: None,
      unhandled_function: None,
      listeners: Vec::new(),
      watched_listeners: Vec::new(),
      entry: StateEntry::default(),
      timers: RefCell::new(NamedTimers::new(context.fsm_timer_port())),
      state_timer: StateTimer::default(),
      stop_reason: None,
      state_display: None,
      data_display: None,
      debug_event: false,
      rolling_log: None,
      #[cfg(feature = "test-support")]
      handle: None,
    }
  }

  /// Sets the state and data the machine starts in.
  ///
  /// Mirrors `FSM.startWith(stateName, stateData)` (`FSM.scala:487-488`). The
  /// new state carries no stop reason: a failure that
  /// [`initialize`](Self::initialize) recorded is forgotten.
  pub fn start_with(&mut self, state: S, data: D) {
    self.current = Some((state, data));
    self.entry = StateEntry::default();
    self.stop_reason = None;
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
  /// not [`initialize`](Self::initialize) is called, and it names the
  /// timers the machine has started by now. The
  /// factory a test wraps calls this once per (re)creation with the same
  /// handle, so the handle's sequence numbers run on across a restart.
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
    let state_names: Vec<S> = self.state_functions.iter().map(|(name, _)| S::clone(name)).collect();
    handle.set_state_names(state_names);
    let noted = handle.clone();
    self.timers.get_mut().report_to(Box::new(move |name, active| noted.set_timer_active(name, active)));
    self.handle = Some(handle);
    self.note_state_timer();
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
  /// A function that fails returns an error where Pekko's throws. Nothing it
  /// answered is applied, and the supervisor of the machine decides. A refused
  /// timer start is such an error, which `?` passes on.
  ///
  /// The function also receives an [`FsmView`], the read-only face of
  /// the machine, as a Pekko subclass reads `listeners` and `stateName`
  /// from itself.
  pub fn when<F>(&mut self, state: S, function: F)
  where
    F: FnMut(&mut ActorContext<'_>, &FsmView<S>, &Message, &D) -> Result<Option<FsmState<S, D>>, ActorError>
      + Send
      + 'static,
  {
    self.add_state_function(state, Box::new(function));
  }

  /// Adds a state function for `state`, with the state's own timeout.
  ///
  /// Mirrors `FSM.when(stateName, stateTimeout = ...)(stateFunction)`.
  /// A state that already has a function tries the earlier one first and
  /// falls back to the new one, as Pekko composes them with `orElse`,
  /// and the timeouts compose as `timeout.or(existing)`: a registration
  /// with a timeout replaces the state's timeout, and one without
  /// keeps it. An error the function returns fails the actor, as in
  /// [`when`](Self::when).
  ///
  /// Registering a timeout does not check it: a timeout over the
  /// scheduler's limit
  /// ([`FSM_TIMER_MAX_DELAY`] under the default tick) fails the actor when a transition enters the state
  /// and arms it, as Pekko's scheduler rejects it at that point. A
  /// registered timeout of exactly `i64::MAX` nanoseconds also tries to
  /// arm and fails the actor when the state is entered, unlike a `for_max`
  /// timeout of that length, which arms nothing.
  pub fn when_with_state_timeout<F>(&mut self, state: S, timeout: Option<Duration>, function: F)
  where
    F: FnMut(&mut ActorContext<'_>, &FsmView<S>, &Message, &D) -> Result<Option<FsmState<S, D>>, ActorError>
      + Send
      + 'static,
  {
    match self.state_timeouts.iter_mut().find(|(name, _)| name == &state) {
      | Some((_, slot)) => {
        if timeout.is_some() {
          *slot = timeout;
        }
      },
      | None => self.state_timeouts.push((state.clone(), timeout)),
    }
    self.add_state_function(state, Box::new(function));
  }

  fn add_state_function(&mut self, state: S, function: StateFunction<S, D>) {
    self.state_functions.push((UserValue::new(state), function));
  }

  /// Adds a handler that hears every reported transition together with
  /// the machine's view, so it can start and cancel named timers.
  ///
  /// Mirrors the part of `FSM.onTransition` that reads the machine
  /// itself, through the [`FsmView`] the handler receives. The view's
  /// state name is the state the machine leaves, as the original runs
  /// its transition handlers before it updates the current state.
  ///
  /// An error the handler returns, such as a refused timer start, fails the
  /// actor where an exception does (`FSM.scala:894-900`). The machine stays in
  /// the state it was leaving, and the later handlers and the listeners do not
  /// hear of the move.
  pub fn on_transition_with_view<F>(&mut self, handler: F)
  where
    F: FnMut(&mut ActorContext<'_>, &FsmView<S>, &S, &S) -> Result<(), ActorError> + Send + 'static,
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
  ///
  /// An error the function returns fails the actor, as in
  /// [`when`](Self::when).
  pub fn when_unhandled<F>(&mut self, function: F)
  where
    F: FnMut(&mut ActorContext<'_>, &FsmView<S>, &Message, &D) -> Result<Option<FsmState<S, D>>, ActorError>
      + Send
      + 'static,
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
  /// of its methods, `preRestart` and `postStop` included. It answers as
  /// [`FsmView::is_timer_active`] does:
  /// `false` once `terminate` has ended the timers, once a single timer's
  /// message has been received, and after the timer is cancelled.
  pub fn is_timer_active(&self, name: &str) -> bool {
    self.timers.borrow().is_active(name)
  }

  fn has_state(&self, state: &S) -> bool {
    self.state_functions.iter().any(|(name, _)| **name == *state)
  }

  /// Formats a state for missing-state errors and unhandled-event warnings.
  fn state_text(&self, state: &S) -> String {
    match self.state_display {
      | Some(display) => display(state),
      | None => any::type_name::<S>().into(),
    }
  }

  /// Builds the reason a move into a state with no state function
  /// records, as Pekko's `makeTransition` records
  /// `Failure("Next state %s does not exist")` through `terminate`.
  fn missing_state_reason(&self, state: &S) -> FsmStopReason {
    FsmStopReason::failure(format!("Next state {} does not exist", self.state_text(state)))
  }

  /// Applies one answered state (`applyState`, `FSM.scala:874-884`): enters it,
  /// or stops. Returns the `whenUnhandled` change the state carries; the
  /// caller applies it with
  /// [`apply_unhandled_change`](Self::apply_unhandled_change), so
  /// a caller that offers the event once more can hold the change
  /// back until the second offer has run, as a change takes effect
  /// from the next event.
  ///
  /// For a state that carries a stop reason the replies
  /// are sent to the event's sender in the order they were recorded, and
  /// `terminate` records the reason and ends the timers. `makeTransition`
  /// does not run, so no transition handler, listener, state timer, or
  /// over-limit check is reached, and the actor is then asked to stop.
  ///
  /// # Errors
  ///
  /// Returns the error of a transition handler, and the scheduler's refusal of
  /// the state timer.
  fn apply_next(
    &mut self,
    context: &mut ActorContext<'_>,
    mut next: FsmState<S, D>,
    sender: ActorRef,
  ) -> Result<Option<UnhandledChange<S, D>>, ActorError> {
    let unhandled = next.unhandled.take();
    let Some(reason) = next.stop_reason.take() else {
      self.enter(context, next, sender)?;
      return Ok(unhandled);
    };
    let self_ref = context.self_ref();
    for reply in mem::take(&mut next.replies) {
      sender.send_message(reply, self_ref.clone());
    }
    self.terminate(context, next, reason);
    context.stop(&self_ref);
    Ok(unhandled)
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
  /// data, replies, and timeout are not applied; only its
  /// `whenUnhandled` change is, because the first answer already decided
  /// the move. The timers the second handler starts and cancels stand.
  ///
  /// # Errors
  ///
  /// Returns [`UnregisteredStateError`] when the current state has no state
  /// function (`FSM.scala:864`), the error of a state function or a transition
  /// handler, and the scheduler's refusal of the state timer.
  fn offer_event(
    &mut self,
    context: &mut ActorContext<'_>,
    event: &Message,
    reoffer: bool,
  ) -> Result<bool, ActorError> {
    let Some(handling_state) = self.current.as_ref().map(|(state, _)| state.clone()) else {
      return Ok(false);
    };
    let sender = context.sender();
    let Some(next) = self.apply_event(context, event)? else {
      self.apply_unhandled(context, event)?;
      return Ok(false);
    };
    let target = next.target.clone();
    let mut final_change = self.apply_next(context, next, sender)?;
    if reoffer {
      if let Some(entered) = target {
        let now_in_entered = entered != handling_state
          && self.event_names_state(event, &entered)
          && self.current.as_ref().is_some_and(|(state, _)| state == &entered);
        if now_in_entered {
          // The first answer's `whenUnhandled` change is still held
          // back here: a change takes effect from the next event, so
          // the second offer of this event reads the fallback that
          // stood when the event arrived. A change the second answer
          // carries replaces the first answer's as the one that takes
          // effect.
          if let Some(second) = self.apply_event(context, event)? {
            if second.unhandled.is_some() {
              final_change = second.unhandled;
            }
          }
        }
      }
    }
    self.apply_unhandled_change(final_change);
    Ok(true)
  }

  /// Runs the default for an event no function handled: the warning,
  /// then a `stay` through the transition path, which re-arms the
  /// current state's own timeout.
  fn apply_unhandled(&mut self, context: &mut ActorContext<'_>, event: &Message) -> Result<(), ActorError> {
    let Some((state, _)) = self.current.as_ref() else {
      return Ok(());
    };
    let state = state.clone();
    context.log(LogLevel::Warning, || {
      format!("unhandled event {} in state {}", event.display_text(), self.state_text(&state))
    });
    let sender = context.sender();
    let change = self.apply_next(context, FsmState::stay(), sender)?;
    self.apply_unhandled_change(change);
    Ok(())
  }

  fn apply_event(
    &mut self,
    context: &mut ActorContext<'_>,
    event: &Message,
  ) -> Result<Option<FsmState<S, D>>, ActorError> {
    let Some((state, data)) = self.current.as_ref() else {
      return Ok(None);
    };
    let state = state.clone();
    if !self.has_state(&state) {
      return Err(UnregisteredStateError::new(self.state_text(&state)).into());
    }
    let view = FsmView::new(self.listeners.len(), state.clone(), &self.timers);
    let mut result = None;
    for (_, function) in self.state_functions.iter_mut().filter(|(name, _)| **name == state) {
      if let Some(next) = function(context, &view, event, data)? {
        result = Some(next);
        break;
      }
    }
    if result.is_none() {
      if let Some(function) = self.unhandled_function.as_mut() {
        result = function(context, &view, event, data)?;
      }
    }
    Ok(result)
  }

  fn add_listener(
    &mut self,
    context: &mut ActorContext<'_>,
    listener: ActorRef,
  ) -> Result<(), WatchMessageMismatchError> {
    // Pekko answers every subscribe with the current state, even a
    // repeated one; the set itself holds the listener once.
    if !self.listeners.contains(&listener) {
      self.listeners.push(listener.clone());
    }
    if !context.is_watching(&listener) {
      context.watch_with(&listener, ListenerTerminated(listener.clone()))?;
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
    Ok(())
  }

  fn remove_listener(&mut self, context: &mut ActorContext<'_>, listener: &ActorRef) {
    self.listeners.retain(|existing| existing != listener);
    if self.watched_listeners.contains(listener) {
      self.watched_listeners.retain(|existing| existing != listener);
      context.unwatch(listener);
    }
  }

  #[cfg(feature = "test-support")]
  fn note_processed(&self, sequence: u64) {
    if let Some(handle) = &self.handle {
      handle.note_processed(sequence);
    }
  }

  /// Carries out one control message from the test that drives this
  /// machine, in mailbox order, as the design of the `TestFSMRef` port
  /// records. Timer operations and the sentinel leave the state timer
  /// alone: in Pekko they are calls on the actor's proxies, not messages
  /// through `receive`, so they neither cancel the state timer nor
  /// advance the generation.
  #[cfg(feature = "test-support")]
  fn handle_control(&mut self, context: &mut ActorContext<'_>, control: &FsmControl<S, D>) -> Result<(), ActorError> {
    let tick_duration = context.scheduler_tick_duration();
    match control {
      | FsmControl::SetState { sequence, state, data, timeout } => {
        // Setting the state is a move from inside the machine, so the
        // state timer of the state that is left is cancelled first, as
        // the promise `setState` documents; Pekko's own call path keeps
        // the old timer armed, which the port does not copy.
        self.end_state_timer();
        let target = state.clone().or_else(|| self.current.as_ref().map(|(name, _)| name.clone()));
        if let Some(target) = target {
          let mut next = FsmState::goto(target);
          next.data = data.as_ref().and_then(FsmDataSlot::take);
          next.timeout = timeout.map(FsmTimeout::After);
          let sender = context.sender();
          let applied = self.make_transition(context, next, sender)?;
          // A timeout over the limit, and `Long.MaxValue` nanoseconds,
          // arm nothing on the actor's side: Pekko's `setState` throws
          // in the calling test after the transition, and
          // `SomeMaxFiniteDuration` arms nothing at all.
          if let Some(timeout) = timeout.filter(|_| applied) {
            if timeout != SOME_MAX_FINITE_DURATION && check_max_delay(tick_duration, timeout).is_ok() {
              self.arm_state_timer(context, timeout)?;
            }
          }
        }
        self.note_processed(*sequence);
      },
      | FsmControl::StartTimer { sequence, name, kind, message, delay } => {
        let mode = match kind {
          | FsmTimerKind::Single => FsmTimerMode::Single,
          | FsmTimerKind::FixedDelay => FsmTimerMode::FixedDelay,
          | FsmTimerKind::FixedRate => FsmTimerMode::FixedRate,
        };
        self.timers.get_mut().start(name, message.clone(), *delay, mode)?;
        self.note_processed(*sequence);
      },
      | FsmControl::CancelTimer { sequence, name } => {
        self.timers.get_mut().cancel(name);
        self.note_processed(*sequence);
      },
      | FsmControl::Sentinel { sequence } => {
        self.note_processed(*sequence);
      },
    }
    Ok(())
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
  /// only once the move has succeeded; a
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
  fn handle_sync_set_state(
    &mut self,
    context: &mut ActorContext<'_>,
    request: &SyncSetState<S, D>,
  ) -> Result<(), ActorError> {
    let tick_duration = context.scheduler_tick_duration();
    let target = request.state.clone().or_else(|| self.current.as_ref().map(|(name, _)| name.clone()));
    let Some(target) = target else {
      return Ok(());
    };
    let mut next = FsmState::goto(target);
    next.data = request.data.as_ref().and_then(|slot| slot.with(Option::take));
    next.timeout = request.timeout.map(FsmTimeout::After);
    if let Some(reason) = request.stop_reason.clone() {
      self.terminate(context, next, reason);
      let self_ref = context.self_ref();
      context.stop(&self_ref);
      request.answer(SyncSetStateReply::Stopped);
      return Ok(());
    }
    let sender = context.sender();
    if self.make_transition(context, next, sender)? {
      let selected = request.timeout.or_else(|| self.registered_timeout());
      if request.timeout.is_none() {
        if let Some(timeout) = selected.filter(|timeout| check_max_delay(tick_duration, *timeout).is_ok()) {
          if let Err(refusal) = self.arm_state_timer(context, timeout) {
            request.answer(SyncSetStateReply::Failed(format!("{refusal}")));
            return Ok(());
          }
        }
      }
      let over = match (request.timeout, selected) {
        | (Some(timeout), _) if timeout == SOME_MAX_FINITE_DURATION => None,
        | (_, Some(timeout)) if check_max_delay(tick_duration, timeout).is_err() => Some(timeout),
        | (Some(timeout), Some(_)) => {
          self.arm_state_timer(context, timeout)?;
          None
        },
        | (_, Some(_)) => None,
        | _ => None,
      };
      request.answer(SyncSetStateReply::Processed(over));
    } else {
      request.answer(SyncSetStateReply::Processed(None));
    }
    Ok(())
  }
}

impl<S, D> Actor for Fsm<S, D>
where
  S: Clone + PartialEq + Send + Sync + 'static,
  D: Send + 'static,
{
  #[cfg(feature = "test-support")]
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if let Some(handle) = &self.handle {
      handle.mark_started();
    }
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(subscribe) = message.downcast_ref::<SubscribeTransitionCallBack>() {
      let listener = subscribe.0.clone();
      self.add_listener(context, listener)?;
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
      match mark {
        | FsmTimerMark::Named { owner, name, generation, mode, message } => {
          if !self.timers.get_mut().accept(owner, name, *generation, *mode) {
            return Ok(());
          }
          // A timer receipt is an ordinary receipt for the state
          // timer: it cancels it and advances the generation.
          self.end_state_timer();
          self.offer_logged(context, message, false, |_| format!("timer {name}"))?;
        },
        | FsmTimerMark::StateTimeout { generation } => {
          if !self.state_timer.counts(*generation) {
            return Ok(());
          }
          // The receipt itself neither cancels the state timer nor
          // advances the generation, as in Pekko: the timer still
          // reads as active until the next ordinary message.
          let event = Message::with_display(StateTimeout);
          self.offer_logged(context, &event, true, |_| String::from("state timeout"))?;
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
      self.handle_control(context, control)?;
      return Ok(());
    }
    #[cfg(feature = "test-support")]
    if let Some(request) = message.downcast_ref::<SyncSetState<S, D>>() {
      self.handle_sync_set_state(context, request)?;
      return Ok(());
    }
    // Every ordinary message cancels the state timer, handled or not,
    // as Pekko's `receive` does before it runs the state function. The
    // subscribe, unsubscribe, and listener-terminated receipts above
    // are the exceptions Pekko names, and they return before this point.
    self.end_state_timer();
    self.offer_logged(context, &message, true, |context| format!("{}", context.sender()))
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    // `terminate` runs only while no stop reason is recorded, so a timer
    // left behind by a machine that recorded one fires once at the
    // stopped actor. The plain `post_stop` cleanup runs as well, so a
    // stop through either hook leaves the same state behind.
    context.unstash_all();
    self.terminate(context, FsmState::stay(), FsmStopReason::Shutdown);
    self.post_stop()
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    // The timers are `terminate`'s work,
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
