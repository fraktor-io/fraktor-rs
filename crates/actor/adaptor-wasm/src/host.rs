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

//! What the adapter asks of the JavaScript host.

use core::time::Duration;

/// The single-threaded host: its clock, its timers and its event loop.
pub trait Host: Send + Sync {
  /// Monotonic time since the host started; never moves backwards.
  fn now(&self) -> Duration;

  /// Arms a host timer that calls [`HostWakeSignal::on_timer`](crate::HostWakeSignal::on_timer)
  /// with `token` after `after`.
  fn set_timer(&self, token: u32, after: Duration);

  /// Cancels the timer of `token` if it has not fired.
  fn clear_timer(&self, token: u32);

  /// Asks the host to call [`WasmPump::pump`](crate::WasmPump::pump) on a later
  /// turn of its event loop, never from inside this call.
  fn request_pump(&self);
}
