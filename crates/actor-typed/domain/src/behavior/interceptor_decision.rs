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

//! Pure routing, deduplication, and `transform_messages` stacking decisions
//! (`InterceptorImpl.scala:90-130, 210-246`).

/// Pure decision produced by `InterceptorBehavior` and
/// `TransformMessagesInterceptor`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InterceptorDecision {
  /// Route the incoming message through `around_receive`.
  Intercept,
  /// Bypass `around_receive` and deliver the message directly to the nested
  /// behavior.
  Bypass,
  /// Return the started behavior without wrapping it again.
  ReturnUnwrapped,
  /// Re-wrap the started behavior with this interceptor.
  WrapNested,
  /// Both interceptors share the same `transform_messages` matcher identity.
  SameTransform,
  /// Two distinct `transform_messages` matchers are stacked (illegal state).
  TransformConflict,
  /// The other interceptor is not a `transform_messages` interceptor.
  NotTransform,
  /// The `transform_messages` partial function matched an outer message.
  ForwardTransformed,
  /// The `transform_messages` partial function did not match (`Behaviors::unhandled`).
  Unhandled,
}

impl InterceptorDecision {
  /// Decides whether an incoming erased message is intercepted by `around_receive`
  /// or bypasses directly to the nested behavior (`InterceptorImpl.scala:90-99`).
  #[must_use]
  pub fn decide_message_routing(accepts_any: bool, type_matches: bool) -> Self {
    if accepts_any || type_matches {
      Self::Intercept
    } else {
      Self::Bypass
    }
  }

  /// Decides whether `deduplicate` returns the started behavior unwrapped or
  /// re-wraps it with this interceptor (`InterceptorImpl.scala:109-125`).
  #[must_use]
  pub fn decide_deduplicate(is_unhandled: bool, is_same: bool, is_alive: bool, duplicate_exists: bool) -> Self {
    if is_unhandled || is_same || !is_alive || duplicate_exists {
      Self::ReturnUnwrapped
    } else {
      Self::WrapNested
    }
  }

  /// Decides the result of `TransformMessagesInterceptor::is_same`
  /// (`InterceptorImpl.scala:221-232`).
  #[must_use]
  pub fn decide_transform_is_same(self_matcher_id: u64, other_is_transform: bool, other_matcher_id: u64) -> Self {
    if !other_is_transform {
      Self::NotTransform
    } else if self_matcher_id == other_matcher_id {
      Self::SameTransform
    } else {
      Self::TransformConflict
    }
  }

  /// Decides whether `TransformMessagesInterceptor::around_receive` forwards
  /// the transformed message or returns `Behaviors::unhandled`
  /// (`InterceptorImpl.scala:234-239`).
  #[must_use]
  pub fn decide_transform_match(matched: bool) -> Self {
    if matched {
      Self::ForwardTransformed
    } else {
      Self::Unhandled
    }
  }
}
