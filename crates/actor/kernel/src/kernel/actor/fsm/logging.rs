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

//! The `LoggingFSM` part of a finite state machine: the debug log of
//! events, transitions, and timers, and the rolling event log.

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;

use crate::kernel::actor::fsm::Fsm;
use crate::kernel::actor::fsm::FsmLogEntry;
use crate::kernel::actor::fsm::FsmLogReader;
use crate::kernel::actor::ActorContext;
use crate::kernel::message::Message;

/// Records one processed event into the rolling log of a `LoggingFSM`,
/// with the state and data it arrived in. Type-erased so that a machine
/// whose data is not `Sync` stays `Send`; only a machine that asks for
/// the log needs `D: Sync`.
use alloc::format;
use core::any;
use core::fmt;
use core::mem;
pub(super) type LogRecorder<S, D> = Box<dyn FnMut(&S, &D, &Message) + Send>;

impl<S, D> Fsm<S, D>
where
  S: Clone + PartialEq + Send + Sync + 'static,
  D: Send + 'static,
{
  /// Makes this machine a `LoggingFSM`.
  ///
  /// Mirrors mixing `LoggingFSM` into an `FSM`: the machine's
  /// `debugEvent` becomes `pekko.actor.debug.fsm`
  /// ([`DebugSettings::with_fsm`](crate::kernel::actor::actor_system::configuration::DebugSettings::with_fsm)),
  /// read when the actor starts. With it on, the machine logs at the
  /// debug level `processing Event(<event>,<data>) from <source> in state
  /// <state>` before each event it processes, `transition <from> -> <to>`
  /// after an event that changed the state name, and each timer it sets
  /// or cancels. The lines are published only while the system's log
  /// level admits the debug level, as `log.debug` is. A machine that is
  /// not made a `LoggingFSM` logs none of them, whatever the setting
  /// says, as a plain `FSM`'s `debugEvent` is `false`. The setting is read
  /// once, when the actor starts, as the original reads `debugEvent` when
  /// the instance is built: a call after the start makes no line appear
  /// until a new instance starts.
  ///
  /// State names and data are printed through the registrations
  /// [`with_state_display`](Self::with_state_display) and
  /// [`with_data_display`](Self::with_data_display), and by their type
  /// names without them.
  pub fn enable_logging_fsm(&mut self) {
    self.logging_fsm = true;
    // Until the actor starts, the timer lines of the constructor are kept,
    // and dropped then if `pekko.actor.debug.fsm` turns out to be off. A
    // machine whose actor already started keeps the `debugEvent` its start
    // read, as the original reads it once, when the instance is built.
    if !self.started {
      self.timer_state.with(|timers| timers.debug_event = true);
    }
  }

  /// Makes this machine a `LoggingFSM` whose rolling event log keeps the
  /// latest `depth` events, and returns the handle the log is read
  /// through.
  ///
  /// Mirrors overriding `LoggingFSM.logDepth`, whose default is `0`
  /// (no log). The machine records each event it processes, with the
  /// state and data it arrived in, before the state function sees it;
  /// [`FsmLogReader::get_log`] stands for `getLog`, which a state
  /// function reads, so the closures that need it keep the returned
  /// handle. Recording copies the data, and the handle shares the log
  /// with the closures that keep it, which is why this call, and only
  /// this one, needs `D: Clone + Sync`. A machine of depth zero is still
  /// a `LoggingFSM` and records nothing, without copying anything.
  pub fn with_log_depth(&mut self, depth: usize) -> FsmLogReader<S, D>
  where
    D: Clone + Sync,
  {
    self.enable_logging_fsm();
    let reader = FsmLogReader::new(depth);
    // A depth of zero replaces an earlier log with none, so nothing is
    // copied and the earlier log's handle records no more.
    self.rolling_log = if depth > 0 {
      let log = reader.clone();
      let record: LogRecorder<S, D> = Box::new(move |state: &S, data: &D, event: &Message| {
        log.record(FsmLogEntry::new(state.clone(), data.clone(), event.clone()));
      });
      Some(record)
    } else {
      None
    };
    reader
  }

  /// Registers `Display` as the way state data is printed in the
  /// `processing Event(<event>,<data>)` debug line.
  ///
  /// Mirrors the `toString` of the original's state data. Without this
  /// registration the line prints the data's type name. As with
  /// [`with_state_display`](Self::with_state_display), the registration
  /// is a separate call so that machines whose data is not `Display`
  /// keep building.
  pub fn with_data_display(&mut self)
  where
    D: fmt::Display,
  {
    self.data_display = Some(|data: &D| format!("{data}"));
  }

  /// Reads `debugEvent` for this instance: on for a `LoggingFSM` when
  /// `pekko.actor.debug.fsm` is on. The original reads it once, when the
  /// instance is built; the port reads it at the first point the actor
  /// has a context, before the initial transition.
  pub(super) fn resolve_debug_event(&mut self, context: &ActorContext<'_>) {
    self.started = true;
    let debug_event = self.logging_fsm && context.debug_settings().fsm();
    self.debug_event = debug_event;
    self.refresh_timer_lines(context);
  }

  /// Tells the timer table whether to build the timer lines: only while
  /// `debugEvent` is on and the log level admits the debug level, so a
  /// line `log.debug` would drop is not built. The lines the constructor
  /// kept before the actor started are dropped when they are not to be
  /// published.
  fn refresh_timer_lines(&self, context: &ActorContext<'_>) {
    let enabled = self.debug_event && context.is_debug_enabled();
    let dropped = self.timer_state.with(|timers| {
      timers.debug_event = enabled;
      if enabled {
        Vec::new()
      } else {
        mem::take(&mut timers.debug_lines)
      }
    });
    drop(dropped);
  }

  /// Runs one event through the state functions as `LoggingFSM`'s
  /// `processEvent` does: the logging before and after, around the
  /// plain machine's handling.
  pub(super) fn offer_logged(
    &mut self,
    context: &mut ActorContext<'_>,
    event: &Message,
    reoffer: bool,
    source: impl FnOnce(&ActorContext<'_>) -> String,
  ) {
    let before = self.before_processing(context, event, source);
    self.offer_event(context, event, reoffer);
    self.after_processing(context, before);
  }

  /// Runs the part of `LoggingFSM.processEvent` that comes before the
  /// state function: the `processing` debug line and the record in the
  /// rolling log. Returns the state name the event is processed in when
  /// `debugEvent` is on, for [`after_processing`](Self::after_processing).
  ///
  /// `source` prints where the event came from: the sender for an
  /// ordinary message, `timer <name>` for a named timer, and
  /// `state timeout` for the state timeout, as the original's
  /// `srcstr` does.
  pub(super) fn before_processing(
    &mut self,
    context: &ActorContext<'_>,
    event: &Message,
    source: impl FnOnce(&ActorContext<'_>) -> String,
  ) -> Option<S> {
    if self.debug_event {
      self.refresh_timer_lines(context);
    }
    let (state, data) = self.current.as_ref()?;
    // As `log.debug` does, the line is built only when it is published.
    let debug_event = self.debug_event && context.is_debug_enabled();
    if debug_event {
      let line = format!(
        "processing Event({},{}) from {} in state {}",
        event.display_text(),
        self.data_text(data),
        source(context),
        self.state_text(state)
      );
      context.log_debug(&line);
    }
    // The state the event arrives in is kept whenever `debugEvent` is on,
    // as the original's `oldState` is; whether the transition line is
    // published is judged when it is logged.
    let before = self.debug_event.then(|| state.clone());
    if let Some(record) = self.rolling_log.as_mut() {
      record(state, data, event);
    }
    before
  }

  /// Runs the part of `LoggingFSM.processEvent` that comes after the
  /// state function: the `transition` debug line, when the event changed
  /// the state name.
  pub(super) fn after_processing(&self, context: &ActorContext<'_>, before: Option<S>) {
    let (Some(before), Some((after, _))) = (before, self.current.as_ref()) else {
      return;
    };
    if &before != after && context.is_debug_enabled() {
      let line = format!("transition {} -> {}", self.state_text(&before), self.state_text(after));
      context.log_debug(&line);
    }
  }

  /// Formats state data for the `processing` debug line.
  fn data_text(&self, data: &D) -> String {
    match self.data_display {
      | Some(display) => display(data),
      | None => any::type_name::<D>().into(),
    }
  }
}
