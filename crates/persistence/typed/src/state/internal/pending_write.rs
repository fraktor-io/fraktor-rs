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

//! What waits for the store to confirm a write.

use crate::internal::StoredContinuation;

/// The state after a write and what then runs (`Running.scala:288-296`).
pub(crate) struct PendingWrite<S, M: 'static> {
  pub(super) state: S,
  pub(super) on_written: StoredContinuation<M>,
}

impl<S, M: 'static> PendingWrite<S, M> {
  pub(crate) fn new(state: S, on_written: StoredContinuation<M>) -> Self {
    Self { state, on_written }
  }
}
