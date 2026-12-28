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

//! The input buffer of `Sink.actorRefWithBackpressure` (`ActorRefBackpressureSinkStage.scala:44-105`).

use super::{SinkAckStep, SinkPushStep};

/// The bounded input buffer of the backpressured actor-ref sink, sized by `InputBuffer.max`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackpressureSinkBuffer {
  max: u32,
}

impl BackpressureSinkBuffer {
  /// Validates `max` (`require(maxBuffer > 0, "Buffer size must be greater than 0")`).
  #[must_use]
  pub const fn validate(max: u32) -> Option<Self> {
    if max > 0 {
      Some(Self { max })
    } else {
      None
    }
  }

  /// Returns the buffer's capacity.
  #[must_use]
  pub const fn max(self) -> u32 {
    self.max
  }

  /// Decides after an element was buffered, leaving `len` elements, with `ack_ready` telling
  /// whether an ack waited for it.
  #[must_use]
  pub const fn on_push(self, len: u32, ack_ready: bool) -> SinkPushStep {
    let after_send = if ack_ready && len > 0 { len - 1 } else { len };
    SinkPushStep { send_head: ack_ready && len > 0, pull: after_send < self.max }
  }

  /// Decides on an ack with `len` elements buffered and `upstream_finished` telling whether
  /// upstream already completed.
  #[must_use]
  pub const fn on_ack(self, len: u32, upstream_finished: bool) -> SinkAckStep {
    if len == 0 {
      if upstream_finished {
        SinkAckStep::Finish
      } else {
        SinkAckStep::AwaitElement
      }
    } else {
      SinkAckStep::SendHead { repull: len == self.max && !upstream_finished }
    }
  }

  /// Returns `true` when upstream completion finishes the sink at once (nothing is buffered).
  #[must_use]
  pub const fn finishes_on_upstream_finish(len: u32) -> bool {
    len == 0
  }
}
