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

//! A node key as the cluster kernel will have it.

use core::cmp::Ordering;

use fraktor_cluster_kernel_domain::{
  app_version::AppVersion,
  member::{DataCenter, Member, MemberStatus, NodeKey, NodeUid, Roles},
};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Node {
  pub host: &'static str,
  pub port: u16,
  pub uid: NodeUid,
}

impl PartialOrd for Node {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for Node {
  fn cmp(&self, other: &Self) -> Ordering {
    NodeUid::compare_nodes(self.compare_address(other), self.uid, other.uid)
  }
}

impl NodeKey for Node {
  fn compare_address(&self, other: &Self) -> Ordering {
    self.host.encode_utf16().cmp(other.host.encode_utf16()).then(self.port.cmp(&other.port))
  }
}

pub fn node(host: &'static str, port: u16, uid: i64) -> Node {
  Node { host, port, uid: NodeUid::new(uid as u64) }
}

pub fn joining(node: Node, data_center: &str) -> Member<Node> {
  let roles = Roles::new([] as [&str; 0], DataCenter::new(data_center)).expect("no reserved role");
  Member::new(node, roles, AppVersion::default())
}

/// The shortest way to a status that keeps the member without a number.
pub fn with_status(member: &Member<Node>, status: MemberStatus) -> Member<Node> {
  let path: &[MemberStatus] = match status {
    | MemberStatus::Exiting => &[MemberStatus::Leaving, MemberStatus::Exiting],
    | MemberStatus::PreparingForShutdown => &[MemberStatus::Up, MemberStatus::PreparingForShutdown],
    | MemberStatus::ReadyForShutdown => {
      &[MemberStatus::Up, MemberStatus::PreparingForShutdown, MemberStatus::ReadyForShutdown]
    },
    | _ => &[status],
  };
  path.iter().fold(member.clone(), |member, status| member.copy_status(*status).expect("an allowed change"))
}
