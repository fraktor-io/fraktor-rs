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

//! The promise a caller of the materializer guardian blocks on (`SystemMaterializer.scala:52,106-113`).

use alloc::boxed::Box;
use core::time::Duration;

use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_port::{execution_host, WakeSignal};

use super::StreamMaterializer;
use crate::kernel::sync::{Arc, LockCell};

type Started = Result<StreamMaterializer, ActorCreationError>;

/// The longest single sleep; a signal on a clock with a range cannot take any limit.
const LONGEST_SLEEP: Duration = Duration::from_secs(1);

/// Completed once with a started materializer, and awaited by one thread.
pub(crate) struct MaterializerPromise {
  started: LockCell<Option<Started>>,
  completed: Box<dyn WakeSignal>,
}

impl MaterializerPromise {
  /// Returns a promise, or `None` on a host that cannot block and time a caller.
  pub(crate) fn new() -> Option<Arc<Self>> {
    let host = execution_host();
    host.wait_time()?;
    Some(Arc::new(Self { started: LockCell::new(None), completed: host.new_wait_signal()? }))
  }

  /// Completes the promise and wakes the caller that awaits it.
  pub(crate) fn complete(&self, started: Started) {
    let replaced = self.started.with(|slot| slot.replace(started));
    drop(replaced);
    self.completed.notify();
  }

  /// Blocks until the promise is completed, or returns `None` after `max`.
  pub(crate) fn await_started(&self, max: Duration) -> Option<Started> {
    let host = execution_host();
    let begun = host.wait_time()?;
    loop {
      if let Some(started) = self.started.with(Option::take) {
        return Some(started);
      }
      let left = max.checked_sub(host.wait_time()?.saturating_sub(begun)).filter(|left| !left.is_zero())?;
      self.completed.wait(left.min(LONGEST_SLEEP));
    }
  }
}
