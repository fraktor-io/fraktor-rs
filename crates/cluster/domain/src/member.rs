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

//! A member of a cluster and what decides over it.

mod age_comparison;
mod data_center;
mod different_data_centers;
mod invalid_status_transition_error;
mod member_status;
mod merge_comparison;
mod node_key;
mod node_uid;
mod reserved_role;
mod reserved_role_error;
mod roles;
mod up_number;

use core::{
  cmp::Ordering,
  hash::{Hash, Hasher},
};

use age_comparison::AgeComparison;
pub use data_center::DataCenter;
pub use different_data_centers::DifferentDataCenters;
pub use invalid_status_transition_error::InvalidStatusTransitionError;
pub use member_status::MemberStatus;
use merge_comparison::MergeComparison;
pub use node_key::NodeKey;
pub use node_uid::NodeUid;
pub use reserved_role_error::ReservedRoleError;
pub use roles::Roles;
pub use up_number::UpNumber;

use crate::app_version::AppVersion;

/// A node of a cluster with its status and its roles (`Member.scala:33-106`).
///
/// Two members are equal, and compare as equal, when their nodes are the same. Status, roles and version do
/// not count.
#[derive(Clone, Debug)]
pub struct Member<N> {
  node: N,
  status: MemberStatus,
  up_number: Option<UpNumber>,
  roles: Roles,
  app_version: AppVersion,
}

impl<N> Member<N> {
  /// Creates a member that joins (`Member.scala:120-121`).
  pub const fn new(node: N, roles: Roles, app_version: AppVersion) -> Self {
    Self { node, status: MemberStatus::Joining, up_number: None, roles, app_version }
  }

  /// The node.
  pub const fn node(&self) -> &N {
    &self.node
  }

  /// The status.
  pub const fn status(&self) -> MemberStatus {
    self.status
  }

  /// The number that the member got when it came up, or `None` before that.
  pub const fn up_number(&self) -> Option<UpNumber> {
    self.up_number
  }

  /// The roles, with the one that names the data center.
  pub const fn roles(&self) -> &Roles {
    &self.roles
  }

  /// Whether the member has this role (`Member.scala:59`).
  pub fn has_role(&self, role: &str) -> bool {
    self.roles.contains(role)
  }

  /// The data center (`Member.scala:41-44`).
  pub const fn data_center(&self) -> &DataCenter {
    self.roles.data_center()
  }

  /// The version of the application that runs on the node.
  pub const fn app_version(&self) -> &AppVersion {
    &self.app_version
  }
}

impl<N: NodeKey> Member<N> {
  /// Whether this member has been in the cluster for longer (`Member.scala:83-92`).
  ///
  /// The lower number counts, and a member without a number is younger than every member with one. The address
  /// decides between equal numbers, without the uid. The answer is meaningful only for two members that are in
  /// the cluster now: a member that joined after another one was removed can count as older than that one.
  ///
  /// # Errors
  ///
  /// Returns [`DifferentDataCenters`] when the members are not in the same data center.
  pub fn is_older_than(&self, other: &Self) -> Result<bool, DifferentDataCenters> {
    AgeComparison {
      same_data_center: self.data_center() == other.data_center(),
      up_number: self.up_number,
      other_up_number: other.up_number,
      address: self.node.compare_address(&other.node),
    }
    .is_older()
  }

  /// The view of a member that is further along its life (`Member.scala:205-228`). The older one stays when
  /// both have the same status.
  ///
  /// # Errors
  ///
  /// Returns [`DifferentDataCenters`] when the statuses are the same and the data centers are not.
  pub fn highest_priority(first: Self, second: Self) -> Result<Self, DifferentDataCenters> {
    let comparison =
      MergeComparison { status: first.status, other_status: second.status, older: first.is_older_than(&second) };
    Ok(if comparison.keeps_first()? { first } else { second })
  }

  /// This member with another status (`Member.scala:94-101`). The present status is always accepted.
  ///
  /// # Errors
  ///
  /// Returns [`InvalidStatusTransitionError`] when [`MemberStatus::can_become`] does not allow the change.
  pub fn copy_status(&self, status: MemberStatus) -> Result<Self, InvalidStatusTransitionError> {
    let status = self.status.change_to(status)?;
    Ok(Self { status, ..self.clone() })
  }

  /// This member with the status `Up` and its number (`Member.scala:103-105`).
  ///
  /// # Errors
  ///
  /// Returns [`InvalidStatusTransitionError`] when the member cannot come up.
  pub fn copy_up(&self, up_number: UpNumber) -> Result<Self, InvalidStatusTransitionError> {
    Ok(Self { up_number: Some(up_number), ..self.copy_status(MemberStatus::Up)? })
  }
}

impl<N: PartialEq> PartialEq for Member<N> {
  fn eq(&self, other: &Self) -> bool {
    self.node == other.node
  }
}

impl<N: Eq> Eq for Member<N> {}

impl<N: Hash> Hash for Member<N> {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.node.hash(state);
  }
}

impl<N: PartialOrd> PartialOrd for Member<N> {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    self.node.partial_cmp(&other.node)
  }
}

impl<N: Ord> Ord for Member<N> {
  fn cmp(&self, other: &Self) -> Ordering {
    self.node.cmp(&other.node)
  }
}
