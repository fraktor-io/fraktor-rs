// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! One entry of the extension registry: the state of one id in one system.

use core::any::Any;
use core::mem;

use fraktor_actor_kernel_domain::extension::ExtensionCaller;

use crate::kernel::actor::extension::{ExtensionError, PendingExtension};
use crate::kernel::sync::Arc;

/// The state of one extension id in one system.
///
/// The four states mirror the life of Pekko's `ConcurrentHashMap` entry
/// and its kept failure: not yet created (no entry), being created,
/// created, and failed with the failure kept. Every in-progress creation
/// keeps a latch for its waiters. A configured re-entry failure becomes
/// the kept failure when the requesting caller is known to own the
/// reservation.
#[derive(Clone)]
pub(crate) enum ExtensionEntry {
  /// A factory is running and holds a wait queue for concurrent callers.
  Creating {
    /// The failure a re-entering request keeps instead of an in-progress error.
    reentry: Option<ExtensionError>,
    /// The latch for callers waiting on this creation.
    pending: Arc<PendingExtension>,
  },
  /// Creation succeeded; the value is shared by every later request.
  Created(Arc<dyn Any + Send + Sync>),
  /// Creation failed; the failure is kept and returned to later requests.
  Failed(ExtensionError),
}

impl ExtensionEntry {
  pub(crate) fn creating(caller: ExtensionCaller, reentry: Option<ExtensionError>) -> Self {
    Self::Creating { reentry, pending: Arc::new(PendingExtension::new(caller)) }
  }

  pub(crate) fn fail_reentry(&mut self, caller: ExtensionCaller) -> Option<Self> {
    let Self::Creating { reentry, pending } = self else {
      return None;
    };
    if !caller.reenters(pending.owner()) {
      return None;
    }
    let error = reentry.take()?;
    Some(mem::replace(self, Self::Failed(error)))
  }

  pub(crate) fn notify_waiters(self, outcome: &Self) {
    if let Self::Creating { pending, .. } = self {
      pending.notify_waiters(outcome);
    }
  }
}
