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

//! The protocol of the hidden store actor.

use alloc::{boxed::Box, vec::Vec};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_persistence_kernel::replay::ReplayResult;
use fraktor_persistence_port::{
  journal::{JournalError, WriteResult},
  PersistencePluginRegistry,
};

/// A request of the aggregate, or the journal's answer together with the plugins lent to the call.
pub(crate) enum StoreMessage<E> {
  /// Writes the events as one atomic batch.
  Persist(Vec<E>),
  /// The journal answered with its highest sequence number.
  HighestRead { plugins: Box<dyn PersistencePluginRegistry>, session_id: u64, result: Result<u64, JournalError> },
  /// The journal answered with one page of events.
  PageRead { plugins: Box<dyn PersistencePluginRegistry>, session_id: u64, batch_id: u64, result: ReplayResult },
  /// The journal answered a write.
  Written { plugins: Box<dyn PersistencePluginRegistry>, session_id: u64, batch_id: u64, result: WriteResult },
  /// A journal call panicked.
  CallPanicked(ActorError),
}
