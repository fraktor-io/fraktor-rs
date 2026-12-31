// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! What waits for the store to confirm a write.

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

use crate::internal::StoredContinuation;

/// The state after a write and what then runs (`Running.scala:288-296`).
///
/// Both are values of the user, and a write that never ends drops each by itself.
pub(crate) struct PendingWrite<S, M: 'static> {
  pub(super) state: DropOneByOne<Option<S>>,
  pub(super) on_written: DropOneByOne<Option<StoredContinuation<M>>>,
}

impl<S, M: 'static> PendingWrite<S, M> {
  pub(crate) fn new(state: S, on_written: StoredContinuation<M>) -> Self {
    Self { state: DropOneByOne(Some(state)), on_written: DropOneByOne(Some(on_written)) }
  }
}
