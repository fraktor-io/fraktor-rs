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

//! The state of `Sink.actorRef` (`ActorRefSinkStage.scala:36-81`).

use alloc::boxed::Box;

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, message::Message};
use fraktor_stream_kernel_domain::actor_interop::TerminalSignal;

use crate::kernel::error::StreamError;

type FailureMessageFn = Box<dyn Fn(StreamError) -> Message + Send + Sync>;

/// The target, the terminal messages, and whether one was sent, of one `Sink.actorRef` stage.
pub(crate) struct PlainSinkCore {
  target: ActorRef,
  on_complete_message: Message,
  on_failure_message: FailureMessageFn,
  signal: TerminalSignal,
}

impl PlainSinkCore {
  pub(crate) fn new(target: ActorRef, on_complete_message: Message, on_failure_message: FailureMessageFn) -> Self {
    Self { target, on_complete_message, on_failure_message, signal: TerminalSignal::new() }
  }

  pub(crate) const fn target(&self) -> &ActorRef {
    &self.target
  }

  /// Sends `element` with no sender (`ref.tell(next, ActorRef.noSender)`).
  pub(crate) fn forward(&self, element: Message) {
    self.target.tell(element, self.target.no_sender());
  }

  /// Marks the completion signalled, then sends the completion message.
  pub(crate) fn signal_complete(&mut self) {
    self.signal.signal();
    self.target.tell(self.on_complete_message.clone(), self.target.no_sender());
  }

  /// Marks the completion signalled, then sends the failure message for `error`.
  pub(crate) fn signal_failure(&mut self, error: StreamError) {
    self.signal.signal();
    self.target.tell((self.on_failure_message)(error), self.target.no_sender());
  }

  /// `postStop`: sends the failure message of an abrupt termination unless a terminal message was
  /// already sent.
  pub(crate) fn post_stop(&mut self, abrupt: StreamError) {
    if self.signal.abrupt_on_post_stop() {
      self.signal.signal();
      self.target.tell((self.on_failure_message)(abrupt), self.target.no_sender());
    }
  }
}
