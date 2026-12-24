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

//! Polls a system's `drive_async` future whenever the host pumps it.

use std::{
  future::Future,
  pin::Pin,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
  },
  task::{Context, Poll, Wake, Waker},
};

use fraktor_actor_kernel::kernel::actor::{
  actor_system::{termination::TerminationFailure, ActorSystem, DriveControl},
  Terminated,
};
use fraktor_actor_port::TaskSpawner;

use crate::{Host, HostTaskSpawner, HostWakeSignal};

type Outcome = Result<Terminated, TerminationFailure>;

/// Wakes the driver by asking the host for one pump, at most once until it runs.
struct PumpRequest {
  host: Arc<dyn Host>,
  requested: AtomicBool,
}

impl Wake for PumpRequest {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    if !self.requested.swap(true, Ordering::AcqRel) {
      self.host.request_pump();
    }
  }
}

/// Owns a system driven by `ActorSystem::drive_async` on the host thread.
pub struct Driver {
  driven: Pin<Box<dyn Future<Output = Outcome> + Send>>,
  request: Arc<PumpRequest>,
}

impl Driver {
  /// Takes over `system` and asks the host for the first pump.
  pub fn start(system: ActorSystem, control: Arc<DriveControl<HostWakeSignal>>, host: Arc<dyn Host>) -> Self {
    let join = HostTaskSpawner.spawn(system.drive_async(control, HostTaskSpawner));
    let driven = Box::pin(async move {
      let Ok(Ok(outcome)) = join.await;
      outcome
    });
    let request = Arc::new(PumpRequest { host, requested: AtomicBool::new(false) });
    request.wake_by_ref();
    Self { driven, request }
  }

  /// Runs the driver until it waits: at most one turn of the system, since
  /// every turn yields to the host. Returns the system's outcome once it
  /// has terminated. After a failure of the root guardian it never does, as in
  /// Pekko.
  pub fn pump(&mut self) -> Poll<Outcome> {
    self.request.requested.store(false, Ordering::Release);
    let waker = Waker::from(Arc::clone(&self.request));
    self.driven.as_mut().poll(&mut Context::from_waker(&waker))
  }
}
