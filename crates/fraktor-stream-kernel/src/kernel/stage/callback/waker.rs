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

//! A waker that invokes an async callback (`future.onComplete(cb.invoke)`).

use alloc::task::Wake;

use super::AsyncCallback;
use crate::kernel::{stage::WakeGate, sync::Arc};

/// Wakes a stage by invoking its callback with `event`, once until the stage polls again.
///
/// It holds the callback weakly: a future that keeps its waker after the stage is gone does
/// not keep the stage alive.
pub(crate) struct CallbackWaker<T> {
  callback: AsyncCallback<T>,
  event: T,
  gate: WakeGate,
}

impl<T> CallbackWaker<T> {
  pub(crate) const fn new(callback: AsyncCallback<T>, event: T, gate: WakeGate) -> Self {
    Self { callback, event, gate }
  }
}

impl<T: Clone + Send + Sync + 'static> Wake for CallbackWaker<T> {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    if self.gate.schedule() {
      self.callback.invoke(self.event.clone());
    }
  }
}
