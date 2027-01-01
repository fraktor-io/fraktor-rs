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
    atomic::{AtomicU8, Ordering},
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

const STATE_IDLE: u8 = 0;
const STATE_IN_PUMP: u8 = 1;
const STATE_IN_PUMP_WOKEN: u8 = 2;
const STATE_REQUESTED: u8 = 3;
const STATE_DONE: u8 = 4;

/// Wakes the pump by asking the host for one pump, at most once until it runs.
///
/// While [`WasmPump::pump`] is executing, synchronous wakes (such as
/// `when_terminated` completing during the final turn) record
/// `STATE_IN_PUMP_WOKEN` instead of calling `Host::request_pump` prematurely;
/// once the pump returns `Poll::Ready` or is dropped, `STATE_DONE` suppresses
/// any further pump requests.
struct PumpRequest {
  host: Arc<dyn Host>,
  state: AtomicU8,
}

impl PumpRequest {
  fn new(host: Arc<dyn Host>) -> Self {
    Self { host, state: AtomicU8::new(STATE_IDLE) }
  }

  fn enter_pump(&self) {
    if self.state.load(Ordering::Acquire) != STATE_DONE {
      self.state.store(STATE_IN_PUMP, Ordering::Release);
    }
  }

  fn finish_ready(&self) {
    if self.state.swap(STATE_REQUESTED, Ordering::AcqRel) != STATE_DONE {
      self.host.request_pump();
    }
  }

  fn finish_parked(&self) {
    if self.state.compare_exchange(STATE_IN_PUMP, STATE_IDLE, Ordering::AcqRel, Ordering::Acquire).is_err()
      && self.state.load(Ordering::Acquire) == STATE_IN_PUMP_WOKEN
    {
      self.state.store(STATE_REQUESTED, Ordering::Release);
      self.host.request_pump();
    }
  }

  fn finish_done(&self) {
    self.state.store(STATE_DONE, Ordering::Release);
  }
}

impl Wake for PumpRequest {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    let mut current = self.state.load(Ordering::Acquire);
    loop {
      let next = match current {
        | STATE_IDLE => STATE_REQUESTED,
        | STATE_IN_PUMP => STATE_IN_PUMP_WOKEN,
        | _ => return,
      };
      match self.state.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire) {
        | Ok(_) => {
          if current == STATE_IDLE {
            self.host.request_pump();
          }
          return;
        },
        | Err(actual) => current = actual,
      }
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
  /// Returns [`DriverAttachError::WrongSetup`] if `system` was not created
  /// with [`WasmRuntimeSetup`](crate::WasmRuntimeSetup), or another
  /// [`DriverAttachError`] variant if a driver is already attached or a manual
  /// turn is in progress.
  pub fn attach(system: &(impl ClassicActorSystemProvider + ?Sized)) -> Result<Self, DriverAttachError> {
    let classic = system.classic_system();
    let Some(pump_setup) = classic.setup().get::<WasmPumpSetup>() else {
      return Err(DriverAttachError::WrongSetup("WasmRuntimeSetup"));
    };
    let driver = SystemDriver::attach(classic)?;
    let request = Arc::new(PumpRequest::new(pump_setup.host()));
    request.wake_by_ref();
    Ok(Self { wait: None, driver, signal: pump_setup.signal(), request })
  }

  /// Runs at most one cooperative turn of the system, returning control to the
  /// host event loop afterwards.
  ///
  /// Returns [`Poll::Pending`] while the system remains active, having either
  /// requested another pump (when more work is ready) or armed a wait on its
  /// [`HostWakeSignal`] (when idle). Returns [`Poll::Ready`] with
  /// [`DriveEnd::Terminated`] once `when_terminated` completes,
  /// [`DriveEnd::Failed`] when it fails with the panic of a log handler, or
  /// [`DriveEnd::Released`] if the system was forcibly released without
  /// completing `when_terminated` (such as after a root guardian failure and
  /// owner drop).
  pub fn pump(&mut self) -> Poll<DriveEnd> {
    self.request.enter_pump();
    let waker = Waker::from(Arc::clone(&self.request));
    let mut cx = Context::from_waker(&waker);
    if let Some(wait) = self.wait.as_mut() {
      if let Poll::Ready(end) = self.driver.poll_end(&mut cx) {
        self.wait = None;
        self.request.finish_done();
        return Poll::Ready(end);
      }
      match wait.as_mut().poll(&mut cx) {
        | Poll::Ready(()) => {
          self.wait = None;
        },
        | Poll::Pending => {
          self.request.finish_parked();
          return Poll::Pending;
        },
      }
    }
    match self.driver.step() {
      | DriveStep::Finished(end) => {
        self.request.finish_done();
        Poll::Ready(end)
      },
      | DriveStep::Ready => {
        self.request.finish_ready();
        Poll::Pending
      },
      | DriveStep::Idle(limit) => {
        // Clear any wake recorded during `step()` itself before arming fresh
        // waiters for the upcoming idle period.
        self.request.enter_pump();
        if let Poll::Ready(end) = self.driver.poll_end(&mut cx) {
          self.request.finish_done();
          return Poll::Ready(end);
        }
        let signal = Arc::clone(&self.signal);
        let mut wait: Pin<Box<dyn Future<Output = ()> + Send>> =
          Box::pin(async move { signal.wait_async(limit).await });
        match wait.as_mut().poll(&mut cx) {
          | Poll::Ready(()) => {
            self.request.finish_ready();
          },
          | Poll::Pending => {
            if let Poll::Ready(end) = self.driver.poll_end(&mut cx) {
              drop(wait);
              self.request.finish_done();
              return Poll::Ready(end);
            }
            self.wait = Some(wait);
            self.request.finish_parked();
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

impl Drop for WasmPump {
  fn drop(&mut self) {
    self.request.finish_done();
  }
}

impl fmt::Debug for WasmPump {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("WasmPump").field("driver", &self.driver).field("waiting", &self.wait.is_some()).finish()
  }
}
