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

//! Deterministic fault-injection events for [`crate::memory::InMemoryDurableStateStore`].

use fraktor_persistence_port::durable_state::DurableStateError;

/// One-shot fault injected into the next matching [`crate::memory::InMemoryDurableStateStore`] operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DurableStateFault {
  /// Fails the next `get_object` call.
  GetFail(DurableStateError),
  /// Fails the next `upsert_object` call.
  UpsertFail(DurableStateError),
  /// Fails the next `delete_object` call.
  DeleteFail(DurableStateError),
}
