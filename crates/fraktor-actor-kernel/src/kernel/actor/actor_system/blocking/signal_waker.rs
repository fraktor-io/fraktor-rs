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

//! The waker a blocking wait hands to the future it polls.

use alloc::boxed::Box;
use alloc::task::Wake;

use fraktor_actor_port::WakeSignal;

use crate::kernel::sync::Arc;

/// Wakes a blocking wait by raising the signal the wait sleeps on.
///
/// The wait keeps the waker and sleeps on its signal. The signal keeps a
/// raise that comes before the wait sleeps, so a completion between the
/// wait's poll and its sleep is not lost.
pub(crate) struct SignalWaker {
  signal: Box<dyn WakeSignal>,
}

impl SignalWaker {
  /// A waker that raises `signal`.
  pub(crate) fn new(signal: Box<dyn WakeSignal>) -> Self {
    Self { signal }
  }

  /// The signal the wait sleeps on.
  pub(crate) fn signal(&self) -> &dyn WakeSignal {
    &*self.signal
  }
}

impl Wake for SignalWaker {
  fn wake(self: Arc<Self>) {
    self.signal.notify();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.signal.notify();
  }
}
