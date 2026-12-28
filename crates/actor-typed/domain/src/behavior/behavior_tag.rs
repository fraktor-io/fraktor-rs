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

//! The kind of a behavior.

/// The kind of a behavior, which decides how an actor moves on to it.
///
/// Mirrors `BehaviorTags`.
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum BehaviorTag {
  /// A behavior that handles its inputs itself (`ExtensibleBehavior`).
  Extensible,
  /// A behavior wrapped in an interceptor (`InterceptorImpl`).
  Intercepted,
  /// A behavior built when it starts (`DeferredBehavior`).
  Deferred,
  /// `Behaviors.empty`.
  Empty,
  /// `Behaviors.ignore`.
  Ignore,
  /// `Behaviors.unhandled`.
  Unhandled,
  /// `Behaviors.same`.
  Same,
  /// `Behaviors.stopped`.
  Stopped,
  /// A behavior that failed (`FailedBehavior`).
  Failed,
}
