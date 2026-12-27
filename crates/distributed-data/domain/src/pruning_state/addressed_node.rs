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

use core::fmt::Debug;

/// The key of one incarnation of a node, which has an address that other incarnations share.
///
/// The order of the addresses has to be the one of `Member.addressOrdering`, host and then port
/// (`Member.scala:132-138`), because every node has to choose the same owner.
pub trait AddressedNode {
  /// The address of the node.
  type Address: Ord + Clone + Debug;

  /// The address of the node, without the uid.
  fn address(&self) -> &Self::Address;
}
