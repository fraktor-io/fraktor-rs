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

//! A future left running after its stage stopped (`future.onComplete(_ => close(resource))`).

use alloc::{boxed::Box, task::Wake};
use core::{
  future::Future,
  pin::Pin,
  task::{Context, Waker},
};

use portable_atomic::{AtomicBool, Ordering};

use crate::kernel::sync::{Arc, LockCell};

type Detached = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Polls a future on every wake of its own waker until it completes, with no stage to wake.
///
/// Only the wakers the future holds keep a pending task alive, and completing drops the future.
pub(crate) struct DetachedTask {
  future: LockCell<Option<Detached>>,
  woken: AtomicBool,
}

impl DetachedTask {
  /// Polls `future` once now and again on each wake until it completes.
  pub(crate) fn spawn(future: impl Future<Output = ()> + Send + 'static) {
    Arc::new(Self { future: LockCell::new(Some(Box::pin(future))), woken: AtomicBool::new(false) }).run();
  }

  fn run(self: &Arc<Self>) {
    loop {
      let Some(mut future) = self.future.with(Option::take) else {
        // Another wake is polling: it polls again once it sees this one.
        self.woken.store(true, Ordering::Release);
        return;
      };
      self.woken.store(false, Ordering::Release);
      let waker = Waker::from(self.clone());
      if future.as_mut().poll(&mut Context::from_waker(&waker)).is_ready() {
        return;
      }
      drop(self.future.with(|slot| slot.replace(future)));
      if !self.woken.swap(false, Ordering::AcqRel) {
        return;
      }
    }
  }
}

impl Wake for DetachedTask {
  fn wake(self: Arc<Self>) {
    self.run();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.run();
  }
}
