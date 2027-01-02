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
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The event stream and log sink of [`SharedTables`], and what it publishes to them.

use alloc::{
  format,
  string::{String, ToString},
  vec,
};
use core::any::{self, Any};

use fraktor_actor_port::{
  supervision::{FailureCatcher, RunOutcome},
  PanicPayload,
};

use super::executor_value::{FailurePayload, SharedTables, ACTOR_LOG_CLASS};
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::configuration::{system_log_source, SYSTEM_LOG_CLASS},
    logging::event_origin::EventThread,
    logging::{empty_mdc, ActorLogClass, Debug, Error, EventSink, LogEvent, LogLevel, Warning},
    supervision::{CauseLink, ErrorCause, FailureCause, FailureKind},
    UnhandledMessage,
  },
  dispatch::DispatchFailureReporting,
  event::EventStream,
  execution_host::{describe_panic_payload, with_quiet_drop},
  message::Message,
  serialization::{verification::SerializationCheckFailed, SerializationError},
  sync::Arc,
  user_value::UserValue,
};

mod debug;
mod failed_drain;
mod failed_drop;
mod log_lines;
mod rejection;
mod scheduler;

/// The text of a send that failed (`actor/dungeon/Dispatch.scala:145`).
const FAILED_SEND: &str = "swallowing exception during message send";

impl SharedTables {
  /// Returns the source of what the system writes to its own log, whose class is
  /// [`SYSTEM_LOG_CLASS`] (`ActorSystem.scala:992-994`).
  pub(super) fn own_log_source(&self) -> String {
    system_log_source(self.root.root().address().system())
  }

  /// Reports `failure`, a panic that no actor answers for, as Pekko's uncaught
  /// exception handler does: the system logs it with the name of the thread
  /// (`ActorSystem.scala:875-880,992-994`), when its logging filter lets an error
  /// pass (`Logging.scala:1247`). On a host that cannot name it, the tag of the
  /// execution context stands there ([`EventThread::into_label`]). A completed run
  /// reports nothing.
  ///
  /// The log publishes without the guard of a dispatch failure report. What a filter or a log
  /// handler throws ends under `catcher`: it leaves the uncaught exception handler in Pekko, above
  /// which nobody stands. A failure that the filter hides is dropped under `catcher` too.
  pub(super) fn report_uncaught_error(&self, failure: RunOutcome, catcher: &dyn FailureCatcher) {
    let RunOutcome::Failed { message, cause_type, payload } = failure else {
      return;
    };
    let source = self.own_log_source();
    let mut is_enabled = false;
    let asked = catcher.run(&mut || is_enabled = self.logging_filter.is_error_enabled(None, &source));
    if let RunOutcome::Failed { payload: Some(thrown), .. } = asked {
      Self::drop_caught(thrown, catcher);
    }
    if !is_enabled {
      if let Some(payload) = payload {
        Self::drop_caught(payload, catcher);
      }
      return;
    }
    let make_error = || {
      let thread = EventThread::current().map(EventThread::into_label).unwrap_or_default();
      let text = format!("Uncaught error from thread [{thread}]");
      Error::with_cause_and_message(String::from(cause_type), message, source, SYSTEM_LOG_CLASS, Some(&text))
    };
    let raised = Self::publish_caught_failure(make_error, payload, catcher, |error| self.publish_failure_event(error));
    drop(raised.map(UserValue::new));
  }

  /// Reports `failure`, what a send to `receiver` threw, as the cell of the
  /// receiver does in Pekko (`actor/dungeon/Dispatch.scala:136-148`): an error
  /// with the path of the receiver, whose cause is what was caught. A completed
  /// send reports nothing.
  ///
  /// The report stands in the `catch` of the send, so what a subscriber panics with goes on
  /// to the sender (`dispatch/AbstractDispatcher.scala:91-102`, #3991).
  pub(crate) fn report_failed_send(&self, receiver: &ActorRef, failure: RunOutcome) {
    let RunOutcome::Failed { message, cause_type, payload } = failure else {
      return;
    };
    self.report_dispatch_failure(self.failed_send(receiver, String::from(cause_type), message, payload));
  }

  /// Reports a message to `receiver` that could not be written and read back,
  /// as [`report_failed_send`](Self::report_failed_send) reports a send that
  /// threw: Pekko throws the failure of the check inside the same send.
  ///
  /// What the serializer failed with is the cause below it, as the `getCause` of a
  /// `SerializationCheckFailedException` (`actor/dungeon/Dispatch.scala:34-40`), so
  /// a logger writes the reason too. Both texts are made of strings that the failure
  /// already has. No code of the message runs for them.
  pub(crate) fn report_failed_check(&self, receiver: &ActorRef, failure: SerializationCheckFailed) {
    let cause_type = String::from(any::type_name::<SerializationCheckFailed>());
    let reason = failure.cause().clone();
    let reason = CauseLink::thrown_with_type(
      FailureKind::MessageHandling,
      Some(String::from(reason.message())),
      Some(any::type_name::<SerializationError>()),
      Some(ErrorCause::from_shared_arc(Arc::new(reason))),
    );
    let error = self
      .failed_send(receiver, cause_type, Some(failure.to_string()), None)
      .with_captured_cause(ErrorCause::from_shared_arc(Arc::new(failure)))
      .with_nested_cause(Some(FailureCause::from_chain(vec![reason])));
    self.report_dispatch_failure(error);
  }

  /// Reports a raw [`PanicPayload`] caught while sending or migrating an
  /// envelope for `receiver` (such as a panicking `MessageQueue::classify`
  /// during `UnstartedQueue` migration), matching Pekko's
  /// `ActorCell.sendMessage` / `handleException`
  /// (`RepointableActorRef.scala:242-246`,
  /// `actor/dungeon/Dispatch.scala:136-148,172-179`).
  pub(crate) fn report_failed_send_payload(&self, receiver: &ActorRef, payload: PanicPayload) {
    let (cause_type, message) = describe_panic_payload(payload.as_ref());
    self.report_failed_send(receiver, RunOutcome::Failed { message, cause_type, payload: Some(payload) });
  }

  /// The error of a send to `receiver` that failed, perhaps with the caught `payload`.
  fn failed_send(
    &self,
    receiver: &ActorRef,
    cause_type: String,
    message: Option<String>,
    payload: FailurePayload,
  ) -> Error {
    let source = receiver.path().to_string();
    Error::with_caught_payload(cause_type, message, source, ACTOR_LOG_CLASS, Some(FAILED_SEND), payload)
      .with_diagnostics(empty_mdc(), self.actor_log_class(receiver))
  }

  /// Returns the event stream of the system, if one is set.
  pub(crate) fn event_stream(&self) -> Option<EventStream> {
    self.inner.with(|s| s.event_stream.clone())
  }

  /// Publishes `event` on the event stream of the system, if one is set.
  pub(crate) fn publish_event<E: Any + Send + Sync>(&self, event: E) {
    let stream = self.inner.with(|s| s.event_stream.clone());
    if let Some(stream) = stream {
      stream.publish(event);
    }
  }

  pub(crate) fn set_event_sink(&self, sink: Arc<dyn EventSink>) {
    #[cfg(feature = "test-support")]
    self.dead_letters_shared.set_event_sink(sink.clone());
    // The replaced sink is dropped after the lock is released, so a sink
    // whose drop reads the system's sink does not spin on this lock.
    let replaced = self.event_sink.with(|slot| slot.replace(sink));
    drop(replaced);
  }

  /// Publishes a warning that names `source` as its source.
  pub(crate) fn publish_warning(&self, source: &ActorRef, message: &str) {
    self.publish_straight(Warning::new(source.path().to_string(), ACTOR_LOG_CLASS, message));
  }

  /// Publishes an error without a cause that names `source` as its source.
  pub(crate) fn publish_error(&self, source: &ActorRef, message: &str) {
    self.publish_straight(Error::new(source.path().to_string(), ACTOR_LOG_CLASS, message));
  }

  /// Publishes `error` as the default dispatcher's `reportFailure` does
  /// (`AbstractDispatcher.scala:220-224`): to the event stream and to an
  /// installed sink, both under the guard of [`DispatchFailureReporting`]. A
  /// subscriber or a sink that sends to an actor can fail again on the same
  /// context, and that failure goes to the standard output
  /// (`AbstractDispatcher.scala:93-102`).
  pub(super) fn report_dispatch_failure(&self, error: Error) {
    with_quiet_drop(error, |error| {
      DispatchFailureReporting::report_with(self.effective_context_id(), error.clone(), |error| {
        let stream = self.inner.with(|s| s.event_stream.clone());
        if let Some(stream) = stream {
          stream.publish(error.clone());
        }
        let sink = self.event_sink.with(|sink| sink.clone());
        if let Some(sink) = sink {
          sink.publish(&error);
        }
      });
    });
  }

  /// Returns whether the level of the event stream admits an event of `level`.
  ///
  /// Mirrors the `DefaultLoggingFilter` that a log of an event stream asks
  /// (`event/Logging.scala:1758-1759`).
  fn stream_admits(&self, level: LogLevel) -> bool {
    self.event_stream().and_then(|stream| stream.log_level()).is_some_and(|current| current >= level)
  }

  /// Publishes a debug event that names `source` as its source, as an actor
  /// cell does.
  pub(crate) fn publish_debug(&self, source: &ActorRef, message: &str) {
    let debug = Debug::new(source.path().to_string(), ACTOR_LOG_CLASS, message)
      .with_diagnostics(empty_mdc(), self.actor_log_class(source));
    self.publish_as_cell(debug);
  }

  /// Publishes a log `event` of an actor cell or of a supervisor strategy to
  /// the system's event stream and to an installed sink.
  ///
  /// Mirrors `ActorCell.publish` (ActorCell.scala:747-750) and
  /// `SupervisorStrategy.publish` (FaultHandling.scala:424-427), which drop
  /// what the event stream throws: a subscriber called on the spot that
  /// fails fails neither the actor that logs nor the system, and the
  /// subscribers after it miss the event, as `EventBus.publish` stops at the
  /// one that threw. The sink stands for one more part of the log, so its
  /// failure goes the same way, and it gets the event whatever the stream did
  /// (#4013). Without a failure catcher the kernel cannot catch, and
  /// the failure unwinds as any actor's does. A log event Pekko publishes
  /// straight to `system.eventStream` goes through
  /// [`Self::publish_failure_event`] instead, which drops nothing.
  pub(crate) fn publish_as_cell<E: LogEvent + Clone + Send + Sync + 'static>(&self, event: E) {
    with_quiet_drop(event, |event| self.lend_as_cell(event));
  }

  fn lend_as_cell<E: LogEvent + Clone + Send + Sync + 'static>(&self, event: &E) {
    let stream = self.inner.with(|s| s.event_stream.clone());
    if let Some(stream) = stream {
      self.swallow(|| stream.publish(event.clone()));
    }
    let sink = self.event_sink.with(|sink| sink.clone());
    if let Some(sink) = sink {
      self.swallow(|| sink.publish(event));
    }
  }

  /// Runs `publish`, and drops what it throws when the system has a catcher.
  pub(super) fn swallow(&self, publish: impl Fn()) {
    let Some(catcher) = self.failure_catcher() else {
      return publish();
    };
    // The failure is dropped outside every lock, its payload under the
    // catcher, so a value whose `Drop` panics does not unwind either.
    if let RunOutcome::Failed { payload: Some(payload), .. } = catcher.run(&mut || publish()) {
      Self::drop_caught(payload, catcher);
    }
  }

  /// Returns the class of the actor `source` names, while it is active.
  pub(crate) fn actor_log_class(&self, source: &ActorRef) -> Option<ActorLogClass> {
    if !self.is_local(source) {
      return None;
    }
    source.actor_node().filter(|node| node.is_active()).map(|node| node.log_class())
  }

  /// Installs the event stream the system publishes its own events to.
  ///
  /// The scheduler may have raised its tick before the system had a stream. It
  /// warns of that now in the log of the system, if the logging filter lets a
  /// warning pass (`LightArrayRevolverScheduler.scala:63-91`,
  /// `ActorSystem.scala:992-996`).
  pub(crate) fn set_event_stream(&self, stream: EventStream) {
    self.dispatcher_task_executor.set_event_stream(stream.clone());
    self.dispatcher_execution_context.set_event_stream(stream.clone());
    let (previous, tick_duration_warning) =
      self.inner.with(|s| (s.event_stream.replace(stream), s.tick_duration_warning.take()));
    drop(previous);
    if let Some(text) = tick_duration_warning {
      let source = self.own_log_source();
      if self.logging_filter.is_warning_enabled(None, &source) {
        self.publish_straight(Warning::new(source, SYSTEM_LOG_CLASS, &text));
      }
    }
  }

  pub(crate) fn event_sink(&self) -> Option<Arc<dyn EventSink>> {
    self.event_sink.with(|sink| sink.clone())
  }

  /// Publishes one failure `event` to the system's event stream and to an
  /// installed sink, as Pekko's straight `system.eventStream.publish` does:
  /// a subscriber's failure unwinds to the caller.
  pub(crate) fn publish_failure_event(&self, event: Error) {
    self.publish_straight(event);
  }

  /// Publishes `event` to the event stream and to an installed sink. A failure
  /// of a subscriber unwinds to the caller.
  fn publish_straight<E: LogEvent + Clone + Send + Sync + 'static>(&self, event: E) {
    with_quiet_drop(event, |event| {
      let stream = self.inner.with(|s| s.event_stream.clone());
      if let Some(stream) = stream {
        stream.publish(event.clone());
      }
      let sink = self.event_sink.with(|sink| sink.clone());
      if let Some(sink) = sink {
        sink.publish(event);
      }
    });
  }

  /// Publishes the report of a message an actor did not handle. A message
  /// without a sender names the dead letters. The caller still holds the
  /// message, whose drop is code of the user.
  pub(crate) fn publish_unhandled(&self, message: &Message, sender: ActorRef, recipient: ActorRef) {
    let sender = sender.or_dead_letters(|| self.dead_letters());
    let unhandled = UnhandledMessage::new(message.clone(), sender.clone(), recipient.clone());
    let stream = self.inner.with(|s| s.event_stream.clone());
    if let Some(stream) = stream {
      stream.publish(unhandled);
    }
    let sink = self.event_sink.with(|sink| sink.clone());
    if let Some(sink) = sink {
      let source = recipient.path().to_string();
      let message_text = match message.downcast_ref::<&'static str>() {
        | Some(text) => (*text).to_string(),
        | None => match message.downcast_ref::<String>() {
          | Some(text) => text.clone(),
          | None => format!("{message:?}"),
        },
      };
      let text = format!("unhandled message from {sender}: {message_text}");
      sink.publish(&Warning::new(source, ACTOR_LOG_CLASS, &text));
    }
  }
}
