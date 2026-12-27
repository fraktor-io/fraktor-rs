// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The failure of a run that uses a behavior in a way Pekko refuses.

use alloc::string::String;
use core::{error::Error, fmt, panic::Location};

/// The failure of a run that uses a behavior in a way Pekko refuses.
///
/// Pekko throws an `IllegalArgumentException`, `IllegalStateException` or
/// `ClassCastException` at these places. Here the run returns the failure, so
/// supervision handles it on a host that cannot catch a panic too.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BehaviorProtocolError {
  /// `same` or `unhandled` was to handle an input (`Behavior.scala:299-302`).
  NotExecutable {
    /// The description of the behavior.
    behavior: String,
  },
  /// A deferred behavior was to handle an input before it was started
  /// (`Behavior.scala:303-304`).
  DeferredNotStarted {
    /// The description of the behavior.
    behavior: String,
  },
  /// A behavior stack was searched while a behavior in it was still deferred
  /// (`Behavior.scala:235-238`).
  DeferredInStack {
    /// The description of the behavior.
    behavior: String,
  },
  /// An unstash was to start with `unhandled` (`StashBufferImpl.scala:234-235`).
  UnhandledUnstashStart,
  /// Two different `transform_messages` are in one behavior stack
  /// (`InterceptorImpl.scala:230-234`).
  TransformMessagesConflict {
    /// Where the outer transformation was defined.
    outer: &'static Location<'static>,
    /// Where the inner transformation was defined.
    inner: &'static Location<'static>,
  },
  /// An interceptor calls itself the same as one that has another outer
  /// message type, so it cannot be left out of the stack.
  IncompatibleDuplicate {
    /// The outer message type of the interceptor.
    outer: &'static str,
    /// The message type of the behavior it intercepts.
    inner: &'static str,
  },
  /// An interceptor changes the message type, and the actor context offers no
  /// view for another message type.
  MissingErasedContext,
  /// The message is not of the type that the behavior handles.
  IncompatibleMessage {
    /// The type that the behavior handles.
    expected: &'static str,
  },
}

impl fmt::Display for BehaviorProtocolError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::NotExecutable { behavior } => write!(f, "cannot execute with [{behavior}] as behavior"),
      | Self::DeferredNotStarted { behavior } => {
        write!(f, "deferred [{behavior}] should not be passed to interpreter")
      },
      | Self::DeferredInStack { behavior } => write!(
        f,
        "Cannot verify behavior existence when there are deferred in the behavior stack, Behavior.start the stack \
         first. This is probably a bug, please create an issue. {behavior}"
      ),
      | Self::UnhandledUnstashStart => f.write_str("Cannot unstash with unhandled as starting behavior"),
      | Self::TransformMessagesConflict { outer, inner } => write!(
        f,
        "transformMessages can only be used one time in the same behavior stack. One defined in {outer}, and another \
         in {inner}"
      ),
      | Self::IncompatibleDuplicate { outer, inner } => {
        write!(f, "duplicate interceptor matched across incompatible outer/inner message types ({outer} vs {inner})")
      },
      | Self::MissingErasedContext => {
        f.write_str("ActorContext must support erased context view for heterogeneous interception")
      },
      | Self::IncompatibleMessage { expected } => {
        write!(f, "a typed behavior expecting {expected} received a message of an incompatible type")
      },
    }
  }
}

impl Error for BehaviorProtocolError {}
