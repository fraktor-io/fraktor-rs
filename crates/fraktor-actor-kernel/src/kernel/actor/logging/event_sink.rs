// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The port that an executor publishes log events to.

#[cfg(feature = "test-support")]
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::logging::LogEvent;
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::DeadLetterKind;
use crate::kernel::sync::Arc;

/// Receives the log events an executor publishes.
///
/// Mirrors the role that `org.apache.pekko.event.EventStream` plays for the
/// failures of a faulty actor: Pekko logs an `Error` event when it stops or
/// restarts a child, and an `EventFilter` sees that event through the stream.
/// The kernel cannot reach the test kit, so it asks a port to accept the event
/// and keeps no listener of its own. A system created without a sink drops the
/// events.
use core::any::Any;
pub trait EventSink: Send + Sync {
  /// Publishes `event`.
  fn publish(&self, event: &dyn LogEvent);

  /// Whether the kernel forwards its dead letter publications to this sink.
  /// A sink subscribed to the event stream receives those publications there.
  #[doc(hidden)]
  #[cfg(feature = "test-support")]
  fn handles_routed_dead_letters(&self) -> bool {
    true
  }

  /// Receives a dead letter the system has published to its event stream,
  /// with the kind the test kit's warning names it by.
  ///
  /// Test support only, and not a public API promise: it exists under the
  /// `test-support` feature so that the test kit can mirror the
  /// `DeadLetter` case of `org.apache.pekko.testkit.TestEventListener`
  /// (`TestEventListener.scala:570-580`), the test logger that subscribes
  /// to dead letters and warns about each one. The kernel forwards its own
  /// publications to standalone sinks that accept routed dead letters.
  /// The listener skips `Terminate`. The default ignores the dead letter.
  #[doc(hidden)]
  #[cfg(feature = "test-support")]
  fn publish_dead_letter(&self, _dead_letter: &DeadLetter, _kind: DeadLetterKind) {}

  /// Returns the sink as a shared `Any`, so its owner can recover the concrete
  /// type with `Arc::downcast`.
  fn into_any(self: Arc<Self>) -> Arc<dyn Any + Send + Sync>;
}
