// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use alloc::vec::Vec;

use fraktor_actor_kernel_domain::extension::ExtensionCaller;
use fraktor_actor_port::sync::LockFactory;

use super::ExtensionWaiter;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory, Weak};

/// The latch for a factory reached through a weak actor system.
pub(crate) struct PendingExtension {
  context: Option<usize>,
  waiters: LockCell<Option<Vec<Weak<ExtensionWaiter>>>>,
}

impl PendingExtension {
  pub(crate) fn new(context: Option<usize>) -> Self {
    Self { context, waiters: LockCell::new(SpinLockFactory.new_lock(), "extension creation waiters", Some(Vec::new())) }
  }

  pub(crate) fn owner(&self) -> ExtensionCaller {
    ExtensionCaller::Weak(self.context)
  }

  /// Attaches one caller's signal. Publication closes the list permanently.
  pub(crate) fn subscribe(&self, signal: &Arc<ExtensionWaiter>) -> bool {
    self.waiters.with(|slot| {
      let Some(waiters) = slot else {
        return false;
      };
      waiters.retain(|waiter| waiter.strong_count() > 0);
      waiters.push(Arc::downgrade(signal));
      true
    })
  }

  pub(crate) fn notify_waiters(&self) {
    let waiters = self.waiters.with(Option::take);
    for waiter in waiters.into_iter().flatten().filter_map(|waiter| waiter.upgrade()) {
      waiter.notify();
    }
  }
}
