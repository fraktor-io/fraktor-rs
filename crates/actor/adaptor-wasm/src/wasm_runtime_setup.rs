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

//! Runtime setup that prepares an actor system for single-threaded Wasm driving.

use core::fmt;
use core::sync::atomic::AtomicU32;
use std::sync::Arc;

use fraktor_actor_kernel::kernel::{
  actor::{
    error::ConfigurationError,
    setup::{ActorSystemSetup, Setup},
  },
  runtime_setup::{PreparedBoundary, RuntimeSource},
};

use crate::{wasm_pump_setup::WasmPumpSetup, Host, HostBoundary, HostWakeSignal};

/// Prepares an actor system to run cooperatively on a single-threaded Wasm
/// host event loop.
///
/// Pass this setup to `ActorSystem::create_with_setup`, then attach a
/// [`WasmPump`](crate::WasmPump) to drive the system without taking ownership.
/// Each created system receives a fresh [`HostWakeSignal`] and
/// [`HostBoundary`] sharing a monotonic timer-token counter, so one setup (and
/// its clones) can start several systems on the same [`Host`] without timer
/// token collisions.
///
/// Wasm always disallows blocking waits (`may_block_caller == false`) and
/// registers no default runtime because each system requires a host from the
/// application.
#[derive(Clone)]
pub struct WasmRuntimeSetup {
  host: Arc<dyn Host>,
  next_token: Arc<AtomicU32>,
}

impl WasmRuntimeSetup {
  /// Creates a runtime setup backed by `host`.
  #[must_use]
  pub fn new(host: Arc<dyn Host>) -> Self {
    Self { host, next_token: Arc::new(AtomicU32::new(0)) }
  }
}

impl RuntimeSource for WasmRuntimeSetup {
  fn prepare(&self, setup: ActorSystemSetup) -> Result<PreparedBoundary, ConfigurationError> {
    let signal = Arc::new(HostWakeSignal::with_token_counter(Arc::clone(&self.host), Arc::clone(&self.next_token)));
    let boundary = Arc::new(HostBoundary::new(Arc::clone(&self.host), Arc::clone(&signal)));
    let setup = setup.with_setup(WasmPumpSetup::new(Arc::clone(&self.host), signal));
    Ok(PreparedBoundary::new(boundary, setup))
  }
}

impl Setup for WasmRuntimeSetup {
  fn runtime_source(&self) -> Option<&dyn RuntimeSource> {
    Some(self)
  }
}

impl fmt::Debug for WasmRuntimeSetup {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("WasmRuntimeSetup").finish_non_exhaustive()
  }
}
