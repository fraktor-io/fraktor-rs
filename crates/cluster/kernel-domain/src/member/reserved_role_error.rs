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

use alloc::sync::Arc;
use core::{error::Error, fmt};

use super::Roles;

/// A role has a name that is reserved for the data center (`ClusterSettings.scala:164-166`).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ReservedRoleError(Arc<str>);

impl ReservedRoleError {
  pub(super) const fn new(role: Arc<str>) -> Self {
    Self(role)
  }

  /// The refused role.
  pub fn role(&self) -> &str {
    &self.0
  }
}

impl fmt::Display for ReservedRoleError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let prefix = Roles::DATA_CENTER_PREFIX;
    write!(f, "Roles must not start with '{prefix}' as that is reserved for the data center: '{}'", self.0)
  }
}

impl Error for ReservedRoleError {}
