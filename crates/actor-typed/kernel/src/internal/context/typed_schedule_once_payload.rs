// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The message of a `schedule_once` before its type is erased.

use alloc::{boxed::Box, sync::Arc};
use core::any::Any;

use crate::{actor_ref::ActorRef, context::ScheduleOncePayload};

/// The message `msg` that `schedule_once` sends to `target`.
pub(crate) struct TypedScheduleOncePayload<U: 'static> {
  target: ActorRef<U>,
  msg: U,
}

impl<U: Send + Sync + 'static> TypedScheduleOncePayload<U> {
  /// Holds `msg` for `target`.
  pub(crate) const fn new(target: ActorRef<U>, msg: U) -> Self {
    Self { target, msg }
  }
}

impl<U: Send + Sync + 'static> ScheduleOncePayload for TypedScheduleOncePayload<U> {
  fn into_any(self: Box<Self>) -> Arc<dyn Any + Send + Sync> {
    Arc::new(self.msg)
  }

  fn deliver(self: Box<Self>) {
    self.target.tell(self.msg);
  }
}
