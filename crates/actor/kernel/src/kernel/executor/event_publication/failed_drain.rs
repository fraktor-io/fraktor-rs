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

//! What the system publishes when a run cannot take to the dead letters what a stopped actor left.

use alloc::{
  collections::VecDeque,
  format,
  string::{String, ToString},
};
use core::ops::ControlFlow;

use fraktor_actor_port::supervision::RunOutcome;

use super::super::executor_value::{SharedTables, ACTOR_LOG_CLASS};
use crate::kernel::{
  actor::{actor_ref::ActorRef, logging::Error, supervision::ErrorCause},
  dispatch::SystemMessage,
  drop_one_by_one::DropOneByOne,
};

impl SharedTables {
  /// Takes `message`, which the run of `owner` had at hand as the mailbox closed, to the dead letters.
  ///
  /// The run catches what that throws, such as the panic of a log handler at the report of a listener
  /// that cannot be told (#3991), publishes it as an error, and goes on with the next message
  /// (`Mailbox.scala:333-345`). That publication has no catch in Pekko. What it throws leaves the run,
  /// which loses the rest of the messages, and the uncaught exception handler logs it
  /// (`ActorSystem.scala:875-880`). The caller then breaks off.
  pub(in super::super) fn drain_to_dead_letters(&self, message: SystemMessage, owner: ActorRef) -> ControlFlow<()> {
    let Some(catcher) = self.failure_catcher() else {
      self.route_closed_system_message(message, owner);
      return ControlFlow::Continue(());
    };
    let source = owner.path().to_string();
    let name = message.to_string();
    let mut left = Some((message, owner));
    let routed = catcher.run(&mut || {
      if let Some((message, owner)) = left.take() {
        self.route_closed_system_message(message, owner);
      }
    });
    let RunOutcome::Failed { message: cause, cause_type, payload } = routed else {
      return ControlFlow::Continue(());
    };
    let text = format!("error while enqueuing {name} to deadLetters: {}", cause.as_deref().unwrap_or("null"));
    let mut error =
      Error::with_cause_and_message(String::from(cause_type), cause, source, ACTOR_LOG_CLASS, Some(&text));
    if let Some(payload) = payload {
      error = error.with_captured_cause(ErrorCause::from_payload(payload));
    }
    let mut error = Some(error);
    match catcher.run(&mut || error.take().into_iter().for_each(|error| self.publish_failure_event(error))) {
      | RunOutcome::Completed => ControlFlow::Continue(()),
      | uncaught => {
        self.report_uncaught_error(uncaught, catcher);
        ControlFlow::Break(())
      },
    }
  }

  /// Sends every remaining system message of a terminated actor's local
  /// replay queue to dead letters in the order they came (Pekko's
  /// `ActorCell.sendAllToDeadLetters`, `ActorCell.scala:506-513`). Pekko
  /// has no sender in scope there, so each message reaches the dead letters
  /// handle as both sender and recipient.
  ///
  /// Pekko has no catch around it (`ActorCell.scala:541-550`). What a send throws leaves the run with the
  /// rest of the queue, and the uncaught exception handler logs it (`ActorSystem.scala:875-880`).
  pub(in super::super) fn send_all_system_to_dead_letters(&self, messages: VecDeque<SystemMessage>) {
    let dead_letters = self.dead_letters();
    let mut messages = DropOneByOne(messages);
    let mut send_all = || {
      while let Some(message) = messages.pop_front() {
        self.route_closed_system_message(message, dead_letters.clone());
      }
    };
    match self.failure_catcher() {
      | Some(catcher) => self.report_uncaught_error(catcher.run(&mut send_all), catcher),
      | None => send_all(),
    }
  }
}
