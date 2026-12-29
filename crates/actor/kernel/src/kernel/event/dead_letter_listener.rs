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

//! The state machine that logs dead letters up to a limit, then suspends.

#[cfg(test)]
#[path = "dead_letter_listener_test.rs"]
mod tests;

use alloc::format;
use alloc::string::String;
use alloc::string::ToString;
use core::time::Duration;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::dead_letter::AnyDeadLetter;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::dead_letter::DeadLetterLogLimit;
use crate::kernel::actor::dead_letter::DeadLetterSettings;
use crate::kernel::actor::dead_letter::SuppressedDeadLetter;
use crate::kernel::actor::logging::Info;
use crate::kernel::actor::logging::LogMarker;
use crate::kernel::actor::logging::Mdc;
use crate::kernel::actor::logging::MdcValue;
use crate::kernel::actor::Dropped;
use crate::kernel::actor::UnhandledMessage;
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::message::Message;
use crate::kernel::timing::pretty_duration::PrettyDurationInput;
use fraktor_actor_domain::actor::dead_letter::DeadLetterShutdownPolicy;

/// The marker name Pekko publishes for a dead letter.
const DEAD_LETTER_MARKER: &str = "pekkoDeadLetter";

/// The marker property that carries the class of the reported message.
const MESSAGE_CLASS_PROPERTY: &str = "pekkoMessageClass";

/// The counting and suspension state of the dead letter listener.
///
/// Mirrors `org.apache.pekko.event.DeadLetterListener` as the state
/// machine of the system actor below `/system/deadLetterListener`: the
/// actor's mailbox feeds every event it subscribes to into
/// [`Self::on_event`] and publishes the `Info` the call returns, if any,
/// to the event stream and the event sink. Keeping the state machine
/// apart from the actor makes it testable on its own, which the property
/// tests use.
///
/// The listener counts `DeadLetter`, `Dropped`, and `UnhandledMessage`
/// events. It never counts a `SuppressedDeadLetter`, and it does not count
/// a `DeadLetter` whose own message is a suppressed dead letter event —
/// Pekko's `isWrappedSuppressed`. A direct suppressed payload inside a
/// `DeadLetter` is counted, as in Pekko.
pub struct DeadLetterListener {
  settings: DeadLetterSettings,
  dead_letters: ActorRef,
  count: u32,
  suspended_until: Option<Duration>,
  stopped: bool,
}

impl DeadLetterListener {
  /// Creates the listener state for `settings`, naming `dead_letters` as
  /// the handle that stands for "no real sender" in the log lines.
  pub fn new(settings: DeadLetterSettings, dead_letters: ActorRef) -> Self {
    Self { settings, dead_letters, count: 0, suspended_until: None, stopped: false }
  }

  /// Returns whether the listener has stopped itself: the count reached
  /// the limit while no suspend duration was set, which is where Pekko's
  /// listener stops its own actor. The actor reads this right after
  /// feeding the event that stopped the machine and calls
  /// `context.stop(self)`, as the original does.
  pub fn is_stopped(&self) -> bool {
    self.stopped
  }

  /// Feeds one event at time `now` and returns the log line to publish, if
  /// the event is logged.
  ///
  /// `is_suppressed` answers whether a payload is marked for suppression;
  /// the caller passes the routing table's predicate so this state machine
  /// stays free of the registry.
  ///
  /// `run_terminates` answers whether the coordinated shutdown that has started
  /// terminates the system, or `None` when none has started. It is asked only for
  /// an event that would be counted, and only while logging during shutdown is off,
  /// as Pekko's `suppressedDuringShutdown` does (`DeadLetterListener.scala:171-197`).
  pub fn on_event(
    &mut self,
    event: &AnyDeadLetter<'_>,
    now: Duration,
    is_suppressed: &dyn Fn(&Message) -> bool,
    run_terminates: &mut dyn FnMut() -> Option<bool>,
  ) -> Option<String> {
    if self.stopped {
      return None;
    }
    if matches!(event, AnyDeadLetter::Suppressed(_)) {
      return None;
    }
    if let AnyDeadLetter::DeadLetter(dead) = event {
      if is_wrapped_suppressed(dead, is_suppressed) {
        return None;
      }
    }
    if self.settings.limit() == DeadLetterLogLimit::Off {
      return None;
    }
    let log_during_shutdown = self.settings.log_during_shutdown();
    if !log_during_shutdown && DeadLetterShutdownPolicy::suppresses(log_during_shutdown, run_terminates()) {
      return None;
    }
    // The count saturates instead of wrapping: wrapping to 1 inside a
    // suspension would make the resume line's `count - limit - 1`
    // underflow, and a saturated count stays at or above the limit the
    // suspension began at, so the subtraction cannot underflow.
    self.count = self.count.saturating_add(1);
    if let Some(until) = self.suspended_until {
      if now > until {
        let limit = limit_value(self.settings.limit());
        let not_logged = self.count - limit - 1;
        let done = format!(", of which {not_logged} were not logged. The counter will be reset now");
        let text = self.log_line(event, &done);
        self.count = 0;
        self.suspended_until = None;
        return Some(text);
      }
      return None;
    }
    match self.settings.limit() {
      | DeadLetterLogLimit::Unlimited => Some(self.log_line(event, "")),
      | DeadLetterLogLimit::Count(limit) => {
        if self.count == limit.get() {
          match self.settings.suspend_duration() {
            | Some(duration) => {
              let done = format!(
                ", no more dead letters will be logged in next [{}]",
                PrettyDurationInput::Finite(duration).pretty()
              );
              let text = self.log_line(event, &done);
              self.suspended_until = Some(now + duration);
              Some(text)
            },
            | None => {
              let text = self.log_line(event, ", no more dead letters will be logged");
              self.stopped = true;
              Some(text)
            },
          }
        } else {
          Some(self.log_line(event, ""))
        }
      },
      | DeadLetterLogLimit::Off => None,
    }
  }

  fn log_line(&self, event: &AnyDeadLetter<'_>, done: &str) -> String {
    let (type_name, wrapped_in) = unwrapped(event.message());
    let origin = match event.sender() {
      | Some(sender) if self.is_real(sender) => format!(" from {sender}"),
      | _ => String::new(),
    };
    let body = match event {
      | AnyDeadLetter::Dropped(dropped) => {
        let destination =
          if self.is_real(event.recipient()) { format!(" to {}", event.recipient()) } else { String::new() };
        format!(
          "Message [{type_name}]{wrapped_in}{origin}{destination} was dropped. {}. [{}] dead letters encountered{done}. ",
          dropped.reason(),
          self.count
        )
      },
      | AnyDeadLetter::Unhandled(_) => {
        let destination =
          if self.is_real(event.recipient()) { format!(" to {}", event.recipient()) } else { String::new() };
        format!(
          "Message [{type_name}]{wrapped_in}{origin}{destination} was unhandled. [{}] dead letters encountered{done}. ",
          self.count
        )
      },
      | _ => {
        format!(
          "Message [{type_name}]{wrapped_in}{origin} to {} was not delivered. [{}] dead letters encountered{done}. If this is not an expected behavior then {} may have terminated unexpectedly. ",
          event.recipient(),
          self.count,
          event.recipient()
        )
      },
    };
    format!(
      "{body}This logging can be turned off or adjusted with configuration settings 'pekko.log-dead-letters' and 'pekko.log-dead-letters-during-shutdown'."
    )
  }

  fn is_real(&self, reference: &ActorRef) -> bool {
    !reference.is_no_sender() && reference != &self.dead_letters && !reference.is_dead_letters()
  }
}

/// Returns whether `dead` wraps a suppressed dead letter event.
///
/// Mirrors Pekko's `isWrappedSuppressed`: only a wrapped message counts —
/// a `DeadLetter` whose own message is a `SuppressedDeadLetter`, or whose
/// own message is a `DeadLetter` carrying a suppressed payload. A
/// `DeadLetter` that directly carries a suppressed payload is not wrapped
/// and is counted.
fn is_wrapped_suppressed(dead: &DeadLetter, is_suppressed: &dyn Fn(&Message) -> bool) -> bool {
  if dead.message().downcast_ref::<SuppressedDeadLetter>().is_some() {
    return true;
  }
  if let Some(inner) = dead.message().downcast_ref::<DeadLetter>() {
    return is_suppressed(inner.message());
  }
  false
}

/// Returns the `Info` the listener publishes for `event` with `text`.
///
/// Kept apart from the handler so a synthesized notification and a fixed
/// text observe the metadata without a running system. The log class is
/// the recipient's recorded kind, and the marker property is the leaf
/// message type, unwrapping every known dead letter wrapper rather than
/// the single layer the log text unwraps.
pub(crate) fn dead_letter_info(event: &AnyDeadLetter<'_>, text: &str) -> Info {
  let recipient = event.recipient();
  Info::new(recipient.path().to_string(), recipient.unhandled_log_class(), text)
    .with_marker(dead_letter_marker(leaf_message_class(event.message())))
}

/// Returns the marker of a dead letter log event.
///
/// Mirrors `ActorLogMarker.deadLetter(messageClass)`, which names the marker
/// `pekkoDeadLetter` and carries the message class as `pekkoMessageClass`.
fn dead_letter_marker(message_class: &str) -> LogMarker {
  let mut properties = Mdc::new();
  properties.insert(String::from(MESSAGE_CLASS_PROPERTY), MdcValue::from(message_class));
  LogMarker::with_properties(DEAD_LETTER_MARKER, properties)
}

/// Returns the name a log line names for the payload of `message`: a
/// system message is named by its kind, and every other payload by its
/// type name.
fn payload_name(message: &Message) -> &'static str {
  if let Some(system) = message.downcast_ref::<SystemMessage>() {
    return system.class_name();
  }
  message.unwrapped_type_name()
}

/// Returns the class name of the message at the bottom of every wrapped
/// dead letter event, in the port's own namespace.
///
/// Mirrors Pekko's `WrappedMessage.unwrap`, which the dead letter marker
/// property reads instead of the rendered log text: the text unwraps one
/// layer only, so a nested report would otherwise name the wrapper.
fn leaf_message_class(message: &Message) -> &'static str {
  if let Some(inner) = message.downcast_ref::<DeadLetter>() {
    return leaf_message_class(inner.message());
  }
  if let Some(inner) = message.downcast_ref::<Dropped>() {
    return leaf_message_class(inner.message());
  }
  if let Some(inner) = message.downcast_ref::<SuppressedDeadLetter>() {
    return leaf_message_class(inner.message());
  }
  if let Some(inner) = message.downcast_ref::<UnhandledMessage>() {
    return leaf_message_class(inner.message());
  }
  payload_name(message)
}

/// Returns the type name a log line names for `message`, unwrapping one
/// dead letter layer, and the "wrapped in" suffix for a wrapped message.
fn unwrapped(message: &Message) -> (&'static str, String) {
  if let Some(inner) = message.downcast_ref::<DeadLetter>() {
    return (payload_name(inner.message()), format!(" wrapped in [{}]", message.payload_type_name()));
  }
  if let Some(inner) = message.downcast_ref::<SuppressedDeadLetter>() {
    return (payload_name(inner.message()), format!(" wrapped in [{}]", message.payload_type_name()));
  }
  (payload_name(message), String::new())
}

fn limit_value(limit: DeadLetterLogLimit) -> u32 {
  match limit {
    | DeadLetterLogLimit::Count(count) => count.get(),
    | DeadLetterLogLimit::Unlimited => u32::MAX,
    | DeadLetterLogLimit::Off => 0,
  }
}
