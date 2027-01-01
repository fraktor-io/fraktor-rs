// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! What waits for the store to confirm a write.

use fraktor_actor_kernel::kernel::{drop_one_by_one::DropOneByOne, message::Message, UserValue};

use crate::{internal::StoredContinuation, SnapshotAdapter};

/// The state after a write and what then runs (`Running.scala:288-296`).
///
/// Both are values of the user, and a write that never ends drops each by itself.
pub(crate) struct PendingWrite<S, M: 'static> {
  pub(super) state: UserValue<S>,
  pub(super) on_written: DropOneByOne<Option<StoredContinuation<M>>>,
}

impl<S: 'static, M: 'static> PendingWrite<S, M> {
  pub(crate) fn new(state: UserValue<S>, on_written: StoredContinuation<M>) -> Self {
    Self { state, on_written: DropOneByOne(Some(on_written)) }
  }

  /// Returns what the store gets in place of the state.
  pub(crate) fn adapted_by(&self, adapter: &dyn SnapshotAdapter<S>) -> UserValue<Message> {
    UserValue::new(adapter.adapt_to_journal(&self.state))
  }
}
