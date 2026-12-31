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

//! The promise a caller blocks on until an actor has answered (`SystemMaterializer.scala:52,106-113`,
//! `GraphStage.scala:322-324`).

use alloc::boxed::Box;
use core::time::Duration;

use fraktor_actor_port::{execution_host, WakeSignal};

use super::{StreamMaterializer, SystemMaterializerError};
use crate::kernel::sync::{Arc, LockCell};

type Started = Result<StreamMaterializer, SystemMaterializerError>;

/// The longest single sleep; a signal on a clock with a range cannot take any limit.
const LONGEST_SLEEP: Duration = Duration::from_secs(1);

/// Completed once, with a started materializer unless `T` says otherwise, and awaited by one thread.
pub(crate) struct MaterializerPromise<T = Started> {
  /// `None` until the promise is completed. The awaiting thread takes the inner value, and the outer one
  /// stays, so that the promise is not completed twice.
  started: LockCell<Option<Option<T>>>,
  completed: Box<dyn WakeSignal>,
}

impl<T> MaterializerPromise<T> {
  /// Returns a promise, or `None` on a host that cannot block and time a caller.
  pub(crate) fn new() -> Option<Arc<Self>> {
    let host = execution_host();
    host.wait_time()?;
    Some(Arc::new(Self { started: LockCell::new(None), completed: host.new_wait_signal()? }))
  }

  /// Completes the promise and wakes the caller that awaits it, or returns `false` when the promise was
  /// completed before (`Promise.tryComplete`).
  pub(crate) fn complete(&self, started: T) -> bool {
    let refused = self.started.with(|slot| {
      if slot.is_some() {
        return Some(started);
      }
      *slot = Some(Some(started));
      None
    });
    let completes = refused.is_none();
    if completes {
      self.completed.notify();
    }
    completes
  }

  /// Blocks until the promise is completed, or returns `None` after `max`.
  pub(crate) fn await_started(&self, max: Duration) -> Option<T> {
    let host = execution_host();
    let begun = host.wait_time()?;
    loop {
      if let Some(started) = self.started.with(|slot| slot.as_mut().and_then(Option::take)) {
        return Some(started);
      }
      let left = max.checked_sub(host.wait_time()?.saturating_sub(begun)).filter(|left| !left.is_zero())?;
      self.completed.wait(left.min(LONGEST_SLEEP));
    }
  }
}
