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

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_stream_domain::actor_interop::TerminalSignal;

use super::PlainSinkSignal;
use crate::kernel::{error::StreamError, sync::Arc};

pub(super) type SinkDelivery<T> = Arc<dyn Fn(PlainSinkSignal<T>) + Send + Sync>;

/// The watched target, the delivery to it, and whether a terminal message was sent, of one
/// `Sink.actorRef` stage.
pub(crate) struct PlainSinkCore<T> {
  target: ActorRef,
  deliver: SinkDelivery<T>,
  signal: TerminalSignal,
}

impl<T> PlainSinkCore<T> {
  pub(super) fn new(target: ActorRef, deliver: SinkDelivery<T>) -> Self {
    Self { target, deliver, signal: TerminalSignal::new() }
  }

  pub(crate) const fn target(&self) -> &ActorRef {
    &self.target
  }

  /// Sends `element` (`ActorRefSinkStage.scala:56-60`).
  pub(crate) fn forward(&self, element: T) {
    (self.deliver)(PlainSinkSignal::Element(element));
  }

  /// Marks the completion signalled, then sends the completion message.
  pub(crate) fn signal_complete(&mut self) {
    self.signal.signal();
    (self.deliver)(PlainSinkSignal::Complete);
  }

  /// Marks the completion signalled, then sends the failure message for `error`.
  pub(crate) fn signal_failure(&mut self, error: StreamError) {
    self.signal.signal();
    (self.deliver)(PlainSinkSignal::Failure(error));
  }

  /// `postStop`: sends the failure message of an abrupt termination unless a terminal message was
  /// already sent.
  pub(crate) fn post_stop(&mut self, abrupt: StreamError) {
    if self.signal.abrupt_on_post_stop() {
      self.signal_failure(abrupt);
    }
  }
}
