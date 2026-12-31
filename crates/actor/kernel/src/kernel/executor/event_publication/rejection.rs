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

//! What the system publishes when an executor refuses a mailbox twice.

use alloc::{
  boxed::Box,
  format,
  string::{String, ToString},
};
use core::any;

use fraktor_actor_port::{thread::NoThread, RejectedExecution};

use super::super::{
  dispatcher_execution_context::DISPATCHER_LOG_SOURCE,
  executor_value::{SharedTables, ACTOR_LOG_CLASS},
};
use super::FAILED_SEND;
use crate::kernel::{
  actor::supervision::ErrorCause,
  actor::{
    actor_ref::ActorRef,
    actor_system::configuration::{system_log_source, SYSTEM_LOG_CLASS},
    logging::{
      empty_mdc,
      event_origin::EventThread,
      std_out::{StandardOutLogger, StdOutLogger},
      Error,
    },
  },
  dispatch::pool::SecondRefusal,
  execution_host::with_quiet_drop,
};

impl SharedTables {
  /// Publishes that an executor refused a mailbox twice, as Pekko's
  /// `Dispatcher.registerForExecution` publishes
  /// `Error(e, getClass.getName, getClass, "registerForExecution was rejected twice!")`
  /// (`Dispatcher.scala:163`). `refusal` is the one of the second attempt.
  pub(in super::super) fn publish_rejected_registration(&self, refusal: SecondRefusal) {
    let source = String::from(DISPATCHER_LOG_SOURCE);
    let message = "registerForExecution was rejected twice!";
    self.report_rejection(Self::rejection(refusal, source, ACTOR_LOG_CLASS, message));
  }

  /// Publishes that an executor keeps a mailbox without a thread to run it. The mailbox
  /// stays scheduled, and its actor runs once a later task has brought a thread.
  pub(in super::super) fn publish_kept_registration(&self, refused: NoThread) {
    let source = String::from(DISPATCHER_LOG_SOURCE);
    let cause = String::from(any::type_name::<NoThread>());
    let message = "registerForExecution waits for a thread";
    let error = Error::with_cause_and_message(cause, Some(refused.to_string()), source, ACTOR_LOG_CLASS, Some(message))
      .with_captured_cause(ErrorCause::from_payload(Box::new(refused)));
    self.report_rejection(error);
  }

  /// Reports that a send to `receiver` queued its message but an executor
  /// refused the mailbox twice, as Pekko's cell does after the dispatcher's
  /// own report (`Error(e, self.path.toString, clazz(actor), message)`,
  /// `actor/dungeon/Dispatch.scala:136-149`).
  pub(crate) fn report_rejected_send(&self, receiver: &ActorRef, refusal: SecondRefusal) {
    let error = Self::rejection(refusal, receiver.path().to_string(), ACTOR_LOG_CLASS, FAILED_SEND)
      .with_diagnostics(empty_mdc(), self.actor_log_class(receiver));
    self.report_rejection(error);
  }

  /// Logs that the rejection of a run reserved at the end of another one was
  /// caught by nobody, as the uncaught exception handler of Pekko's system
  /// does on the thread of the executor
  /// (`dispatch/ForkJoinExecutorConfigurator.scala:82-96`,
  /// `ActorSystem.scala:875-880`). The system's own log publishes it, without
  /// the guard of a dispatch failure report, and only when its filter lets an
  /// error of the system through (`event/Logging.scala:1247, 2036`).
  ///
  /// Every Java thread has a name. On a host that cannot name one, such as a
  /// target without threads, the brackets have the tag `ctx-<id>` of the
  /// execution context, as they do in the lines of [`StandardOutLogger`]. They
  /// stay empty only where the host cannot tell contexts apart either.
  pub(crate) fn report_uncaught_rejection(&self, refusal: SecondRefusal) {
    with_quiet_drop(refusal, |refusal| {
      let source = system_log_source(self.root.root().address().system());
      let stream = self.inner.with(|s| s.event_stream.clone());
      if stream.is_some_and(|stream| !stream.logging_filter().is_error_enabled(None, &source)) {
        return;
      }
      let thread = EventThread::current().map(EventThread::into_label).unwrap_or_default();
      let message = format!("Uncaught error from thread [{thread}]");
      let error = Self::rejection(refusal.clone(), source, SYSTEM_LOG_CLASS, &message);
      self.publish_event(error.clone());
      let sink = self.event_sink.with(|sink| sink.clone());
      if let Some(sink) = sink {
        sink.publish(&error);
      }
    });
  }

  /// An error of `source` whose cause is the executor's `refusal`.
  fn rejection(refusal: SecondRefusal, source: String, log_class: i32, message: &str) -> Error {
    let cause = String::from(any::type_name::<RejectedExecution>());
    let (text, refusal) = refusal.into_parts();
    Error::with_cause_and_message(cause, Some(text), source, log_class, Some(message)).with_captured_cause(refusal)
  }

  /// Publishes a report of a refusal, or prints it when it is met while
  /// another one is published on the same context: a subscriber or a sink
  /// that sends to an actor is refused by the same executor, and would
  /// report again without end (`AbstractDispatcher.scala:70-102`).
  fn report_rejection(&self, error: Error) {
    with_quiet_drop(error, |error| {
      let context = self.effective_context_id();
      let publish = || self.report_dispatch_failure(error.clone());
      let published = self.manual.pool().is_some_and(|pool| pool.publish_once(context, publish));
      if !published {
        StandardOutLogger.print(error);
      }
    });
  }
}
