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

//! What a persistent actor hands to its journal.

use super::{AtomicWrite, NonPersistentRepr};

/// One part of a [`WriteMessages`](super::WriteMessages) request
/// (`Persistent.scala:26-36`).
#[derive(Clone)]
pub enum PersistentEnvelope {
  /// The events to store.
  Atomic(AtomicWrite),
  /// A message that is only passed back.
  NonPersistent(NonPersistentRepr),
}

impl PersistentEnvelope {
  /// Returns how many responses this part gets.
  pub(in crate::journal) fn size(&self) -> usize {
    match self {
      | Self::Atomic(write) => write.payload().len(),
      | Self::NonPersistent(_) => 1,
    }
  }
}
