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

//! Internal setup entry carrying the per-system Wasm host and wake signal
//! from [`WasmRuntimeSetup`](crate::WasmRuntimeSetup) to
//! [`WasmPump::attach`](crate::WasmPump::attach).

use core::fmt;
use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::setup::Setup;

use crate::{Host, HostWakeSignal};

#[derive(Clone)]
pub(crate) struct WasmPumpSetup {
  host: Arc<dyn Host>,
  signal: Arc<HostWakeSignal>,
}

impl WasmPumpSetup {
  pub(crate) fn new(host: Arc<dyn Host>, signal: Arc<HostWakeSignal>) -> Self {
    Self { host, signal }
  }

  pub(crate) fn host(&self) -> Arc<dyn Host> {
    Arc::clone(&self.host)
  }

  pub(crate) fn signal(&self) -> Arc<HostWakeSignal> {
    Arc::clone(&self.signal)
  }
}

impl Setup for WasmPumpSetup {}

impl fmt::Debug for WasmPumpSetup {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("WasmPumpSetup").finish_non_exhaustive()
  }
}
