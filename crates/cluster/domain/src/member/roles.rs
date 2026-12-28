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

use alloc::{collections::BTreeSet, format, sync::Arc};

use super::{reserved_role::is_reserved, DataCenter, ReservedRoleError};

/// The roles of a member. One of them always names its data center (`ClusterSettings.scala:163-169`).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Roles {
  names: Arc<BTreeSet<Arc<str>>>,
  data_center: DataCenter,
}

impl Roles {
  /// What the role of the data center starts with (`ClusterSettings.scala:37`).
  pub const DATA_CENTER_PREFIX: &'static str = "dc-";

  /// Creates the roles of a member of `data_center`, and adds the role that names it.
  ///
  /// # Errors
  ///
  /// Returns [`ReservedRoleError`] when a role starts with [`Roles::DATA_CENTER_PREFIX`].
  pub fn new<R: Into<Arc<str>>>(
    roles: impl IntoIterator<Item = R>,
    data_center: DataCenter,
  ) -> Result<Self, ReservedRoleError> {
    let mut names = BTreeSet::new();
    for role in roles {
      let role = role.into();
      if is_reserved(role.as_bytes()) {
        return Err(ReservedRoleError::new(role));
      }
      names.insert(role);
    }
    Ok(Self::with_data_center(names, data_center))
  }

  fn with_data_center(mut names: BTreeSet<Arc<str>>, data_center: DataCenter) -> Self {
    names.insert(format!("{}{data_center}", Self::DATA_CENTER_PREFIX).into());
    Self { names: Arc::new(names), data_center }
  }

  /// Whether the member has this role.
  pub fn contains(&self, role: &str) -> bool {
    self.names.contains(role)
  }

  /// The roles in the order of their names, with the one of the data center.
  pub fn iter(&self) -> impl Iterator<Item = &str> {
    self.names.iter().map(|role| &**role)
  }

  /// The data center.
  pub const fn data_center(&self) -> &DataCenter {
    &self.data_center
  }
}

impl Default for Roles {
  /// No role but the one of the default data center.
  fn default() -> Self {
    Self::with_data_center(BTreeSet::new(), DataCenter::default())
  }
}
