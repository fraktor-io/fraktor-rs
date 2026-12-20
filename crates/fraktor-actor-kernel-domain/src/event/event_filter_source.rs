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

//! Pure routing and counting rules for test event filter sources (`TestEventListener.scala:564-580`).

#[cfg(test)]
#[path = "event_filter_source_test.rs"]
mod tests;

/// Where an event observed by `EventSinkRegistry` originated
/// (`TestEventListener.scala:564-580`, #1399).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EventFilterSource {
  /// Delivered directly to a standalone event sink.
  Sink,
  /// Delivered through the actor system's event stream subscription.
  EventStream(i64),
}

impl EventFilterSource {
  /// Chooses the source for newly armed filters on a registry.
  pub const fn for_registry(spec_stream: Option<i64>) -> Self {
    match spec_stream {
      | Some(system_uid) => Self::EventStream(system_uid),
      | None => Self::Sink,
    }
  }

  /// Returns whether the sink handles routed dead letters directly instead of
  /// deferring to the event stream subscription.
  pub const fn handles_routed_dead_letters(spec_stream: Option<i64>) -> bool {
    spec_stream.is_none()
  }

  /// Returns whether the spec's event stream subscription owns printing an
  /// unfiltered dead-letter warning for `system_uid`.
  pub const fn owns_stream_dead_letter_output(spec_stream: Option<i64>, system_uid: i64) -> bool {
    match spec_stream {
      | Some(uid) => uid == system_uid,
      | None => false,
    }
  }

  /// Returns whether an incoming event from `self` should be checked against
  /// a filter armed for `armed`.
  ///
  /// Sink events also check event-stream filters so muted events are not
  /// printed twice; event-stream events check only filters from the same stream.
  pub const fn accepts_filter(self, armed: Self) -> bool {
    matches!(self, Self::Sink) || self.counts_for(armed)
  }

  /// Returns whether an incoming event from `self` increments the match count
  /// of a filter armed for `armed`.
  pub const fn counts_for(self, armed: Self) -> bool {
    match (self, armed) {
      | (Self::Sink, Self::Sink) => true,
      | (Self::EventStream(incoming), Self::EventStream(expected)) => incoming == expected,
      | _ => false,
    }
  }
}
