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

//! The standard library's wake signals for callers that wait for a system.

use fraktor_actor_port::{WakeSignal, WakeSignalFactory};

use crate::dispatch::CondvarSignal;

#[cfg(test)]
#[path = "condvar_signal_factory_test.rs"]
mod tests;

/// A [`WakeSignalFactory`] that makes a [`CondvarSignal`] for each waiter.
///
/// Pekko has no counterpart; the port is temporary (stage 5c of #234,
/// #1224).
#[derive(Clone, Copy, Debug, Default)]
pub struct CondvarSignalFactory;

impl WakeSignalFactory for CondvarSignalFactory {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(CondvarSignal::new())
  }
}
