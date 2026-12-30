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

//! Weak-reference cooperative pump for a single-threaded Wasm actor system.

use core::fmt;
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
  system_driver::{DriveEnd, DriveStep, DriverAttachError, SystemDriver},
  ClassicActorSystemProvider,
};
use fraktor_actor_port::AsyncWakeSignal;

use crate::{wasm_pump_setup::WasmPumpSetup, Host, HostWakeSignal};

/// Wakes the pump by asking the host for one pump, at most once until it runs.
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

/// Cooperatively drives a Wasm-configured actor system without owning it.
///
/// Created via [`attach`](Self::attach) on any classic or typed `ActorSystem`
/// started with [`WasmRuntimeSetup`](crate::WasmRuntimeSetup). The pump holds
/// a weak-reference [`SystemDriver`], so the application retains ownership of
/// the `ActorSystem`.
pub struct WasmPump {
  // Declared before `driver` so any pending wait cancels its host timer
  // before `SystemDriver::drop` detaches and settles termination.
  wait: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
  driver: SystemDriver,
  signal: Arc<HostWakeSignal>,
  request: Arc<PumpRequest>,
}

impl WasmPump {
  /// Attaches a cooperative pump to `system` and requests the initial pump on
  /// its [`Host`].
  ///
  /// Accepts either a classic `ActorSystem` or a typed `ActorSystem<T>`
  /// through [`ClassicActorSystemProvider`].
  ///
  /// # Errors
  ///
  /// Returns [`DriverAttachError::WrongRuntime`] if `system` was not created
  /// with [`WasmRuntimeSetup`](crate::WasmRuntimeSetup), or another
  /// [`DriverAttachError`] variant if a driver is already attached or a manual
  /// turn is in progress.
  pub fn attach(system: &(impl ClassicActorSystemProvider + ?Sized)) -> Result<Self, DriverAttachError> {
    let classic = system.classic_system();
    let Some(pump_setup) = classic.setup().get::<WasmPumpSetup>() else {
      return Err(DriverAttachError::WrongRuntime("WasmRuntimeSetup"));
    };
    let driver = SystemDriver::attach(classic)?;
    let request = Arc::new(PumpRequest { host: pump_setup.host(), requested: AtomicBool::new(false) });
    request.wake_by_ref();
    Ok(Self { wait: None, driver, signal: pump_setup.signal(), request })
  }

  /// Runs at most one cooperative turn of the system, returning control to the
  /// host event loop afterwards.
  ///
  /// Returns [`Poll::Pending`] while the system remains active, having either
  /// requested another pump (when more work is ready) or armed a wait on its
  /// [`HostWakeSignal`] (when idle). Returns [`Poll::Ready`] with
  /// [`DriveEnd::Terminated`] once `when_terminated` completes, or
  /// [`DriveEnd::Released`] if the system was forcibly released without
  /// completing `when_terminated` (such as after a root guardian failure and
  /// owner drop).
  pub fn pump(&mut self) -> Poll<DriveEnd> {
    self.request.requested.store(false, Ordering::Release);
    let waker = Waker::from(Arc::clone(&self.request));
    let mut cx = Context::from_waker(&waker);
    if let Some(wait) = self.wait.as_mut() {
      if let Poll::Ready(end) = self.driver.poll_end(&mut cx) {
        self.wait = None;
        return Poll::Ready(end);
      }
      match wait.as_mut().poll(&mut cx) {
        | Poll::Ready(()) => {
          self.wait = None;
        },
        | Poll::Pending => return Poll::Pending,
      }
    }
    match self.driver.step() {
      | DriveStep::Finished(end) => Poll::Ready(end),
      | DriveStep::Ready => {
        self.request.wake_by_ref();
        Poll::Pending
      },
      | DriveStep::Idle(limit) => {
        if let Poll::Ready(end) = self.driver.poll_end(&mut cx) {
          return Poll::Ready(end);
        }
        let signal = Arc::clone(&self.signal);
        let mut wait: Pin<Box<dyn Future<Output = ()> + Send>> =
          Box::pin(async move { signal.wait_async(limit).await });
        match wait.as_mut().poll(&mut cx) {
          | Poll::Ready(()) => {
            self.request.wake_by_ref();
          },
          | Poll::Pending => {
            if let Poll::Ready(end) = self.driver.poll_end(&mut cx) {
              drop(wait);
              return Poll::Ready(end);
            }
            self.wait = Some(wait);
          },
        }
        Poll::Pending
      },
    }
  }

  /// Delivers a fired host timer `token` to the system's [`HostWakeSignal`].
  #[must_use]
  pub fn on_timer(&self, token: u32) -> bool {
    self.signal.on_timer(token)
  }

  /// Returns the system's [`HostWakeSignal`].
  #[must_use]
  pub fn wake_signal(&self) -> &Arc<HostWakeSignal> {
    &self.signal
  }
}

impl fmt::Debug for WasmPump {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("WasmPump").field("driver", &self.driver).field("waiting", &self.wait.is_some()).finish()
  }
}
