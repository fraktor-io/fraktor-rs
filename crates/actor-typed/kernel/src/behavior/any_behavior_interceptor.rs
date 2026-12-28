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

//! Type-erased reference to a behavior interceptor for stack deduplication.

use core::{
  any::{Any, TypeId},
  panic::Location,
};

/// A type-erased view of any [`BehaviorInterceptor`](crate::behavior::BehaviorInterceptor),
/// regardless of its outer and inner message types.
///
/// Mirrors the `BehaviorInterceptor[Any, Any]` argument of Pekko's
/// `BehaviorInterceptor.isSame`, allowing interceptors with different outer
/// or inner message types to be compared when deduplicating a behavior stack.
#[derive(Clone, Copy)]
pub struct AnyBehaviorInterceptor<'a> {
  any: &'a dyn Any,
  supervisor_matcher: Option<Option<TypeId>>,
  transform_messages: Option<(u64, &'static Location<'static>)>,
  poison_pill: bool,
  with_mdc: bool,
}

impl<'a> AnyBehaviorInterceptor<'a> {
  pub(crate) fn new(
    any: &'a dyn Any,
    supervisor_matcher: Option<Option<TypeId>>,
    transform_messages: Option<(u64, &'static Location<'static>)>,
    poison_pill: bool,
    with_mdc: bool,
  ) -> Self {
    Self { any, supervisor_matcher, transform_messages, poison_pill, with_mdc }
  }

  /// Returns the underlying interceptor as `&dyn Any`.
  #[must_use]
  pub fn as_any(&self) -> &'a dyn Any {
    self.any
  }

  /// Returns whether the underlying interceptor has concrete type `T`.
  #[must_use]
  pub fn is<T: Any>(&self) -> bool {
    self.any.is::<T>()
  }

  /// Downcasts the underlying interceptor to `&T` when its concrete type is `T`.
  #[must_use]
  pub fn downcast_ref<T: Any>(&self) -> Option<&'a T> {
    self.any.downcast_ref::<T>()
  }

  /// Returns the target error matcher when this interceptor is a typed supervisor.
  #[doc(hidden)]
  #[must_use]
  pub fn supervisor_matcher(&self) -> Option<Option<TypeId>> {
    self.supervisor_matcher
  }

  /// Returns the matcher identity and definition location when this interceptor
  /// is a `transform_messages` interceptor.
  #[doc(hidden)]
  #[must_use]
  pub fn transform_messages_info(&self) -> Option<(u64, &'static Location<'static>)> {
    self.transform_messages
  }

  /// Returns whether this interceptor is a
  /// [`PoisonPillInterceptor`](crate::behavior::poison_pill::PoisonPillInterceptor).
  #[doc(hidden)]
  #[must_use]
  pub const fn is_poison_pill_interceptor(&self) -> bool {
    self.poison_pill
  }

  /// Returns whether this interceptor is a `WithMdcBehaviorInterceptor`.
  #[doc(hidden)]
  #[must_use]
  pub const fn is_with_mdc_interceptor(&self) -> bool {
    self.with_mdc
  }
}
