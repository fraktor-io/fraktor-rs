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

//! The interceptor of one calling-thread dispatcher.

use alloc::string::String;
use core::fmt;

use crate::kernel::dispatch::MessageDispatcherInterceptor;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::sync::Arc;

/// What the calling-thread dispatcher `id` reports to.
///
/// It stands apart from the executor registrations of the thread pools, as this
/// dispatcher has no executor to register.
#[derive(Clone)]
pub(crate) struct CallerInterceptor {
  pub(crate) id: String,
  /// Always there. Its `Drop` may panic.
  interceptor: DropOneByOne<Option<Arc<dyn MessageDispatcherInterceptor>>>,
}

impl CallerInterceptor {
  pub(crate) fn new(id: String, interceptor: Arc<dyn MessageDispatcherInterceptor>) -> Self {
    Self { id, interceptor: DropOneByOne(Some(interceptor)) }
  }

  pub(crate) fn interceptor(&self) -> &Arc<dyn MessageDispatcherInterceptor> {
    self.interceptor.as_ref().expect("nobody takes the interceptor out")
  }
}

impl PartialEq for CallerInterceptor {
  fn eq(&self, other: &Self) -> bool {
    self.id == other.id && Arc::ptr_eq(self.interceptor(), other.interceptor())
  }
}

impl Eq for CallerInterceptor {}

impl fmt::Debug for CallerInterceptor {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("CallerInterceptor").field("id", &self.id).finish_non_exhaustive()
  }
}
