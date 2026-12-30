// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The name of one replica (`ReplicaId.scala:19`).

use alloc::string::String;

/// Identifies a replica in Replicated Event Sourcing. It could be the name of a data center or a
/// logical identifier.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ReplicaId {
  id: String,
}

impl ReplicaId {
  /// Constructs the identifier of a replica from its name.
  #[must_use]
  pub fn new(id: impl Into<String>) -> Self {
    Self { id: id.into() }
  }

  /// Returns the name of the replica.
  #[must_use]
  pub fn id(&self) -> &str {
    &self.id
  }
}
