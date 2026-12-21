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

//! Shared synchronous poll and asynchronous await driver for Plugin TCK suites.

use std::{
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  task::{Wake, Waker},
};

use fraktor_persistence_kernel::drive;
use fraktor_persistence_port::{PersistencePluginId, PortFuture};

use crate::tck::TckMode;

const MAX_PENDING_WAITS: usize = 1024;

#[derive(Default)]
struct WakeLatch(AtomicUsize);

impl Wake for WakeLatch {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::Release);
  }
}

pub(crate) fn plugin_id(name: &str) -> PersistencePluginId {
  PersistencePluginId::new(name).expect("valid static plugin id")
}

pub(crate) fn drive_mode<F: PortFuture>(mode: TckMode, future: F) -> F::Output {
  let latch = Arc::new(WakeLatch::default());
  let waker = Waker::from(Arc::clone(&latch));
  let mut waits = 0usize;
  let wait = || {
    let wakes = latch.0.swap(0, Ordering::AcqRel);
    assert!(wakes > 0, "pending PortFuture returned Poll::Pending without waking its Waker");
    waits += 1;
    assert!(waits <= MAX_PENDING_WAITS, "PortFuture exceeded maximum pending poll iterations");
    Ok::<(), ()>(())
  };
  let output = if mode.uses_async_await() {
    let consumer = async {
      let value = future.await;
      assert_eq!(latch.0.load(Ordering::Acquire), 0, "completed PortFuture must not leave unconsumed wakes");
      value
    };
    drive(consumer, &waker, wait)
  } else {
    drive(future, &waker, wait)
  };
  output.expect("TckMode wait closure never fails")
}
