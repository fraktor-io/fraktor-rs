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

//! Unclaimed failed saves of one snapshot store incarnation.

use alloc::collections::BTreeMap;
use core::{cell::RefCell, sync::atomic::Ordering};

use fraktor_actor_kernel::kernel::sync::{Arc, LendCell, SharedU64};

use super::{failed_save::FailedSave, protocol::SaveSnapshotFailure};
use crate::extension::termination_drain::AcceptedCallGuard;

type Pending = (SaveSnapshotFailure, Arc<AcceptedCallGuard>);

// A restarted actor can receive a notification addressed to the preceding
// incarnation. Its first pending save must have a different key.
static NEXT_FAILURE: SharedU64 = SharedU64::new(0);

pub(super) struct PendingCleanupGuards {
  entries: LendCell<RefCell<BTreeMap<u64, Pending>>>,
}

impl PendingCleanupGuards {
  pub(super) const fn new() -> Self {
    Self { entries: LendCell::new(RefCell::new(BTreeMap::new())) }
  }

  /// The callback and stop serialize on the same cell. A late callback drops
  /// both arguments here and sends only a token that no store can claim.
  pub(super) fn register(&self, failure: SaveSnapshotFailure, guard: Arc<AcceptedCallGuard>) -> FailedSave {
    let id = NEXT_FAILURE.fetch_add(1, Ordering::Relaxed);
    if let Some(entries) = self.entries.lend() {
      entries.borrow_mut().insert(id, (failure, guard));
    }
    FailedSave(id)
  }

  pub(super) fn claim(&self, token: &FailedSave) -> Option<Pending> {
    self.entries.lend()?.borrow_mut().remove(&token.0)
  }

  /// Taking the map closes admission permanently. Release unclaimed guards
  /// outside the cell, since the last guard may notify the termination hook.
  pub(super) fn stop(&self) {
    drop(self.entries.take());
  }
}
