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

//! Persistent entity names.

use alloc::string::String;

use fraktor_persistence_kernel_domain::is_persistence_id;

/// A nonempty name as stored by the journal.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PersistenceId(String);

impl PersistenceId {
  /// Preserves the original spelling and rejects a blank name.
  pub fn new(name: impl Into<String>) -> Option<Self> {
    let name = name.into();
    is_persistence_id(name.as_bytes()).then_some(Self(name))
  }

  /// Borrows the journal key.
  #[must_use]
  pub fn as_str(&self) -> &str {
    &self.0
  }
}
