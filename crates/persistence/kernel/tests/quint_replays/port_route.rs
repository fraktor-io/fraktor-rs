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

//! Exercise immediate and pending calls through the synchronous driver and an awaiting consumer.

use std::{
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  task::{Wake, Waker},
};

use fraktor_persistence_kernel::drive;
use fraktor_persistence_port::PortFuture;

use crate::all_routes::Routes;

#[derive(Default)]
pub(crate) struct Signal(pub(crate) AtomicUsize);

impl Wake for Signal {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::Relaxed);
  }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct Route {
  pub(crate) registry: bool,
  pub(crate) awaiting: bool,
  pub(crate) deferred: bool,
}

impl Route {
  pub(crate) fn run<F: PortFuture>(self, op: F) -> F::Output {
    let signal = Arc::new(Signal::default());
    let waker = Waker::from(signal.clone());
    let mut waits = 0;
    let wait = || {
      assert_eq!(signal.0.swap(0, Ordering::Relaxed), 1, "pending.wakes");
      waits += 1;
      Ok::<(), ()>(())
    };
    let result = if self.awaiting {
      let consumer = async {
        let output = op.await;
        assert_eq!(signal.0.load(Ordering::Relaxed), 0, "ready.wakes");
        output
      };
      drive(consumer, &waker, wait)
    } else {
      drive(op, &waker, wait)
    };
    assert_eq!(waits, usize::from(self.deferred), "operation.waits");
    result.unwrap()
  }
}

impl Routes for Route {
  fn all() -> Vec<Self> {
    let mut routes = Vec::new();
    for registry in [false, true] {
      for awaiting in [false, true] {
        routes.extend([false, true].map(|deferred| Self { registry, awaiting, deferred }));
      }
    }
    routes
  }
}
